//! What the worker and a shim in memory mode (`ghostd shim --memory`) say
//! to each other: an Exec that keeps no job runs without a job directory.
//!
//! The worker writes one [`Start`] frame and then the stdin bytes as a raw
//! frame (empty without stdin) to the shim's stdin, and keeps that pipe
//! open: it is the shim's lifeline. When it closes, the shim stops the
//! program's whole tree as on SIGTERM and exits. The shim answers on its
//! stdout with [`Report`] frames: [`Report::Started`] or
//! [`Report::FailedToStart`], then [`Report::Exited`] unless the end comes
//! at once, then one [`Report::Ended`] followed by two raw frames, the
//! last bytes of stdout and of stderr.
//!
//! A frame is a big-endian `u32` length and that many bytes; a [`Start`] or
//! a [`Report`] is JSON. Both ends are the same binary, so nothing here is
//! a compatibility promise.

use std::io::{self, Read, Write};

use serde::{Deserialize, Serialize};

use crate::jobfiles::{SpecFile, State};

/// The largest JSON frame either side reads.
pub const MAX_HEADER: usize = 1024 * 1024;

/// What the shim runs, and how many bytes of each stream it keeps.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Start {
    pub spec: SpecFile,
    pub output_cap: u64,
}

/// How a stream ended: the bytes it produced (the raw frame after
/// [`Report::Ended`] holds the last `output_cap` of them).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamEnd {
    pub total: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Report {
    Started {
        pid: u32,
    },
    FailedToStart {
        message: String,
    },
    /// The program ended, and [`Report::Ended`] waits for what it left:
    /// it comes within [`crate::shim::leftover_wait`] of this and the
    /// output's last drain.
    Exited,
    /// The final state: nothing is left of the Exec (daemons that started
    /// a session of their own aside), or, with `tree_gone` false, the
    /// shim could not stop what the program left within
    /// [`crate::shim::leftover_wait`] and goes on stopping it.
    Ended {
        state: State,
        code: Option<i32>,
        signal: Option<i32>,
        timed_out: bool,
        stopped: u32,
        started_at_ms: u64,
        ended_at_ms: Option<u64>,
        stdout: StreamEnd,
        stderr: StreamEnd,
        tree_gone: bool,
    },
}

/// Writes one frame.
///
/// # Errors
///
/// When the pipe is closed or the frame is over 4 GiB.
pub fn write_frame(out: &mut impl Write, bytes: &[u8]) -> io::Result<()> {
    let len = u32::try_from(bytes.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "a frame over 4 GiB"))?;
    out.write_all(&len.to_be_bytes())?;
    out.write_all(bytes)
}

/// Writes `value` as one JSON frame.
///
/// # Errors
///
/// When the pipe is closed.
pub fn write_json<T: Serialize>(out: &mut impl Write, value: &T) -> io::Result<()> {
    let bytes = serde_json::to_vec(value).map_err(io::Error::other)?;
    write_frame(out, &bytes)
}

/// Reads one frame of at most `max` bytes, blocking.
///
/// # Errors
///
/// At EOF, on a read error, or for a frame over `max`.
pub fn read_frame(input: &mut impl Read, max: usize) -> io::Result<Vec<u8>> {
    let mut len = [0u8; 4];
    input.read_exact(&mut len)?;
    let len = u32::from_be_bytes(len) as usize;
    if len > max {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("a frame of {len} bytes, at most {max} expected"),
        ));
    }
    let mut bytes = vec![0u8; len];
    input.read_exact(&mut bytes)?;
    Ok(bytes)
}

/// Reads one frame of at most `max` bytes.
///
/// # Errors
///
/// At EOF, on a read error, or for a frame over `max`.
pub async fn read_frame_async(
    input: &mut (impl tokio::io::AsyncRead + Unpin),
    max: usize,
) -> io::Result<Vec<u8>> {
    use tokio::io::AsyncReadExt as _;
    let len = input.read_u32().await? as usize;
    if len > max {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("a frame of {len} bytes, at most {max} expected"),
        ));
    }
    let mut bytes = vec![0u8; len];
    input.read_exact(&mut bytes).await?;
    Ok(bytes)
}

/// Parses a JSON frame.
///
/// # Errors
///
/// When it is not a `T`.
pub fn parse<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> io::Result<T> {
    serde_json::from_slice(bytes).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

/// The last `cap` bytes of a stream, and how many it produced.
pub struct Tail {
    cap: usize,
    total: u64,
    data: std::collections::VecDeque<u8>,
}

impl Tail {
    #[must_use]
    pub fn new(cap: usize) -> Self {
        Self {
            cap,
            total: 0,
            data: std::collections::VecDeque::new(),
        }
    }

    pub fn push(&mut self, chunk: &[u8]) {
        self.total += chunk.len() as u64;
        let chunk = &chunk[chunk.len().saturating_sub(self.cap)..];
        let over = (self.data.len() + chunk.len()).saturating_sub(self.cap);
        self.data.drain(..over);
        self.data.extend(chunk);
    }

    #[must_use]
    pub fn total(&self) -> u64 {
        self.total
    }

    #[must_use]
    pub fn bytes(&self) -> Vec<u8> {
        self.data.iter().copied().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_tail_keeps_the_last_bytes() {
        let mut tail = Tail::new(4);
        tail.push(b"ab");
        assert_eq!(tail.bytes(), b"ab");
        tail.push(b"cde");
        assert_eq!(tail.bytes(), b"bcde");
        tail.push(b"0123456789");
        assert_eq!(tail.bytes(), b"6789");
        assert_eq!(tail.total(), 15);
        let mut none = Tail::new(0);
        none.push(b"x");
        assert!(none.bytes().is_empty());
    }

    #[test]
    fn frames_round_trip_and_are_bounded() {
        let mut buf = Vec::new();
        write_json(&mut buf, &Report::Started { pid: 7 }).unwrap();
        write_frame(&mut buf, b"raw").unwrap();
        let mut input = buf.as_slice();
        let report: Report = parse(&read_frame(&mut input, MAX_HEADER).unwrap()).unwrap();
        assert_eq!(report, Report::Started { pid: 7 });
        assert_eq!(read_frame(&mut input, 3).unwrap(), b"raw");
        assert!(read_frame(&mut input, 3).is_err(), "EOF");
        let mut big = Vec::new();
        write_frame(&mut big, &[0; 10]).unwrap();
        assert!(read_frame(&mut big.as_slice(), 9).is_err());
    }
}
