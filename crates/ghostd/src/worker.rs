//! `ghostd worker`: serves the Unix socket. Started and restarted by the
//! supervisor; jobs live in their shims, so the worker can die at any time
//! without losing one.

use std::fs::{self, OpenOptions};
use std::os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use ghostd_protocol::v1::{self, Error, ErrorKind, Request, Response};
use ghostd_protocol::v2::{self, HostId};
use ghostd_protocol::{
    ClientHello, FrameDecoder, HelloAnswer, MARKER, MAX_FRAME, MAX_HELLO_FRAME, PROTOCOL_MAX,
    PROTOCOL_MIN, RelayInfo, ServerHello, decode, encode_frame, negotiate, outdated_side,
};
use nix::fcntl::{Flock, FlockArg};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};

use crate::config::Config;
use crate::files::{self, SearchSpec, Uploads};
use crate::jobs::Jobs;
use crate::logfile::log;
use crate::paths::Paths;
use crate::sessions::Sessions;
use crate::util::err;
use crate::{hostid, machine, waits};

/// Requests in flight on one connection; more are answered `Busy`.
pub const MAX_IN_FLIGHT: usize = 64;
/// Answers queued for a connection's writer; a client that does not read
/// holds up its own handlers, not the daemon's memory.
const OUTGOING_QUEUE: usize = 16;
/// How often the worker checks that its socket is still the one it bound.
const SOCKET_CHECK: Duration = Duration::from_secs(10);
/// How long a connection may take to say hello.
const HELLO_TIMEOUT: Duration = Duration::from_secs(30);
/// How often finished jobs are collected.
const GC_EVERY: Duration = Duration::from_mins(10);
/// How soon after the last collection one may run because the job
/// directories passed `max_jobs_kept`: a collection reads every one.
const GC_WAKE_GAP: Duration = Duration::from_mins(1);

/// Waits for the next collection: `every` after the `last`, or when woken,
/// at least `gap` after it.
async fn next_collection(
    wake: &tokio::sync::Notify,
    last: tokio::time::Instant,
    every: Duration,
    gap: Duration,
) {
    tokio::select! {
        () = tokio::time::sleep_until(last + every) => {}
        () = wake.notified() => tokio::time::sleep_until(last + gap).await,
    }
}

/// Whether a peer may use this daemon: only its own user.
#[must_use]
pub fn peer_allowed(peer_uid: u32, own_uid: u32) -> bool {
    peer_uid == own_uid
}

struct Shared {
    paths: Paths,
    jobs: Arc<Jobs>,
    sessions: Arc<Sessions>,
    uid: u32,
    /// Empty while `<state>/host-id` cannot be read: every request that
    /// expects a host ID is then refused.
    host_id: Arc<hostid::Slot>,
    /// Where `MachineState` looks its commands up.
    path_env: Option<std::ffi::OsString>,
}

impl Shared {
    /// This daemon's host ID, read again when it could not be read before
    /// (a file repaired or removed meanwhile).
    async fn host_id(&self) -> Result<HostId, String> {
        if let Some(id) = self.host_id.known() {
            return Ok(id);
        }
        let slot = Arc::clone(&self.host_id);
        let paths = self.paths.clone();
        tokio::task::spawn_blocking(move || {
            let id = slot.load()?;
            log(
                &paths,
                &format!("worker: host ID {id}, read after it failed"),
            );
            Ok(id)
        })
        .await
        .map_err(|e| format!("a task failed: {e}"))?
    }
}

pub fn run(paths: &Paths) -> ExitCode {
    // Die with the supervisor: a worker it no longer watches must not keep
    // serving beside the next daemon's.
    let parent = nix::unistd::getppid();
    let _ = nix::sys::prctl::set_pdeathsig(nix::sys::signal::Signal::SIGTERM);
    if nix::unistd::getppid() != parent || parent.as_raw() == 1 {
        return ExitCode::from(1);
    }
    let config = match Config::load(&paths.config) {
        Ok(config) => config,
        Err(e) => {
            log(paths, &format!("worker: configuration: {e}"));
            return ExitCode::from(1);
        }
    };
    if let Err(e) = paths.ensure() {
        log(paths, &format!("worker: directories: {e}"));
        return ExitCode::from(1);
    }
    // A host ID that cannot be read stops nothing but the requests that
    // expect one: the machine stays reachable to repair it.
    let host_id = Arc::new(hostid::Slot::new(paths.host_id()));
    if let Err(why) = host_id.load() {
        log(
            paths,
            &format!(
                "worker: host ID: {why}; serving without one: Identify and every request that \
                 expects a host ID are refused until it can be read"
            ),
        );
    }
    // One worker serves the socket: a second waits for the first to go.
    let lock_file = match OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .mode(0o600)
        .open(paths.worker_lock())
    {
        Ok(file) => file,
        Err(e) => {
            log(paths, &format!("worker: lock: {e}"));
            return ExitCode::from(1);
        }
    };
    let mut lock_file = Some(lock_file);
    let mut lock = None;
    for _ in 0..100 {
        match Flock::lock(
            lock_file.take().expect("the lock file"),
            FlockArg::LockExclusiveNonblock,
        ) {
            Ok(l) => {
                lock = Some(l);
                break;
            }
            Err((file, _)) => {
                lock_file = Some(file);
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    }
    let Some(_lock) = lock else {
        log(paths, "worker: another worker holds the socket");
        return ExitCode::from(1);
    };
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            log(paths, &format!("worker: runtime: {e}"));
            return ExitCode::from(1);
        }
    };
    let shared = Arc::new(Shared {
        paths: paths.clone(),
        jobs: Arc::new(Jobs::new(paths.jobs(), config.clone())),
        sessions: Arc::new(Sessions::new(paths.sessions(), config)),
        uid: nix::unistd::getuid().as_raw(),
        host_id,
        path_env: std::env::var_os("PATH"),
    });
    runtime.block_on(serve(shared))
}

#[allow(clippy::too_many_lines)]
async fn serve(shared: Arc<Shared>) -> ExitCode {
    let socket = shared.paths.socket();
    if let Ok(meta) = fs::symlink_metadata(&socket) {
        if meta.file_type().is_socket() {
            let _ = fs::remove_file(&socket);
        } else {
            log(
                &shared.paths,
                &format!("worker: {} is not a socket", socket.display()),
            );
            return ExitCode::from(1);
        }
    }
    let listener = match UnixListener::bind(&socket) {
        Ok(l) => l,
        Err(e) => {
            log(
                &shared.paths,
                &format!("worker: bind {}: {e}", socket.display()),
            );
            return ExitCode::from(1);
        }
    };
    let _ = fs::set_permissions(&socket, fs::Permissions::from_mode(0o600));
    let bound = fs::symlink_metadata(&socket)
        .map(|m| (m.dev(), m.ino()))
        .ok();
    let mut socket_check = tokio::time::interval(SOCKET_CHECK);
    log(
        &shared.paths,
        &format!("worker: serving {}", socket.display()),
    );
    if let Some(id) = shared.host_id.known() {
        log(&shared.paths, &format!("worker: host ID {id}"));
    }
    {
        let jobs = Arc::clone(&shared.jobs);
        let sessions = Arc::clone(&shared.sessions);
        let paths = shared.paths.clone();
        tokio::spawn(async move {
            loop {
                let last = tokio::time::Instant::now();
                let s = Arc::clone(&sessions);
                if let Ok(removed) = tokio::task::spawn_blocking(move || s.gc()).await
                    && removed > 0
                {
                    log(&paths, &format!("worker: removed {removed} ended sessions"));
                }
                let j = Arc::clone(&jobs);
                if let Ok(collected) = tokio::task::spawn_blocking(move || j.gc()).await {
                    if collected.removed > 0 {
                        log(
                            &paths,
                            &format!("worker: removed {} finished jobs", collected.removed),
                        );
                    }
                    if !collected.unreadable.is_empty() {
                        log(
                            &paths,
                            &format!(
                                "worker: left {} job directories it cannot read: {}",
                                collected.unreadable.len(),
                                collected.unreadable.join(", ")
                            ),
                        );
                    }
                }
                next_collection(&jobs.gc_wake, last, GC_EVERY, GC_WAKE_GAP).await;
            }
        });
    }
    let Ok(mut term) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    else {
        return ExitCode::from(1);
    };
    loop {
        tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => {
                    let uid = stream.peer_cred().map(|c| c.uid());
                    match uid {
                        Ok(uid) if peer_allowed(uid, shared.uid) => {
                            tokio::spawn(connection(stream, Arc::clone(&shared)));
                        }
                        Ok(uid) => {
                            log(&shared.paths, &format!("worker: refused a connection from uid {uid}"));
                        }
                        Err(e) => log(&shared.paths, &format!("worker: peer credentials: {e}")),
                    }
                }
                Err(e) => {
                    log(&shared.paths, &format!("worker: accept: {e}"));
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            },
            _ = term.recv() => break,
            _ = socket_check.tick() => {
                // The runtime directory can be removed under us (a login
                // manager clears $XDG_RUNTIME_DIR when the last session
                // ends) or the socket replaced: a daemon nobody can reach
                // stops instead of lingering beside the next one.
                let now = fs::symlink_metadata(&socket).map(|m| (m.dev(), m.ino())).ok();
                if now != bound {
                    log(&shared.paths, &format!("worker: {} is gone or replaced; stopping", socket.display()));
                    return ExitCode::SUCCESS;
                }
            }
        }
    }
    let _ = fs::remove_file(&socket);
    log(&shared.paths, "worker: stopped");
    ExitCode::SUCCESS
}

/// Reads one frame of at most the decoder's cap; `None` at EOF.
async fn read_frame(
    reader: &mut OwnedReadHalf,
    decoder: &mut FrameDecoder,
    buf: &mut [u8],
) -> Result<Option<Vec<u8>>, String> {
    loop {
        if let Some(frame) = decoder.next_frame().map_err(|e| e.to_string())? {
            return Ok(Some(frame));
        }
        let n = reader.read(buf).await.map_err(|e| e.to_string())?;
        if n == 0 {
            return Ok(None);
        }
        decoder.feed(&buf[..n]);
    }
}

async fn hello(
    reader: &mut OwnedReadHalf,
    writer: &mut OwnedWriteHalf,
    decoder: &mut FrameDecoder,
    buf: &mut [u8],
) -> Result<Option<(RelayInfo, u32)>, String> {
    let Some(body) = read_frame(reader, decoder, buf).await? else {
        return Ok(None);
    };
    let relay: RelayInfo = decode(&body).map_err(|e| format!("relay preamble: {e}"))?;
    let mut opening = MARKER.to_vec();
    opening.extend(
        encode_frame(&ServerHello {
            program_version: env!("CARGO_PKG_VERSION").to_string(),
            min: PROTOCOL_MIN,
            max: PROTOCOL_MAX,
        })
        .map_err(|e| e.to_string())?,
    );
    writer
        .write_all(&opening)
        .await
        .map_err(|e| e.to_string())?;
    let Some(body) = read_frame(reader, decoder, buf).await? else {
        return Ok(None);
    };
    let client: ClientHello = decode(&body).map_err(|e| format!("client hello: {e}"))?;
    let ours = (PROTOCOL_MIN, PROTOCOL_MAX);
    let theirs = (client.min, client.max);
    let (answer, version) = if let Some(version) = negotiate(ours, theirs) {
        (HelloAnswer::Welcome { version }, Some(version))
    } else {
        let update = if outdated_side(ours, theirs) {
            "update ghostd"
        } else {
            "update the client"
        };
        (
            HelloAnswer::Refused {
                server_min: PROTOCOL_MIN,
                server_max: PROTOCOL_MAX,
                message: format!(
                    "no common protocol version: ghostd {} speaks {}..={}, the client {} speaks {}..={}; {update}",
                    env!("CARGO_PKG_VERSION"),
                    PROTOCOL_MIN,
                    PROTOCOL_MAX,
                    client.program_version,
                    client.min,
                    client.max
                ),
            },
            None,
        )
    };
    writer
        .write_all(&encode_frame(&answer).map_err(|e| e.to_string())?)
        .await
        .map_err(|e| e.to_string())?;
    Ok(version.map(|v| (relay, v)))
}

/// An answer, in the connection's version.
enum Answer {
    V1(v1::ServerFrame),
    V2(v2::ServerFrame),
}

impl Answer {
    /// The answer's frame; one that does not fit is replaced by a
    /// `TooLarge` refusal, `None` when even that cannot be encoded.
    fn encode(self) -> Option<Vec<u8>> {
        let refusal = |e: &ghostd_protocol::FrameError| {
            format!("the answer does not fit a frame ({e}); ask for less")
        };
        match self {
            Self::V1(frame) => encode_frame(&frame).ok().or_else(|| {
                let v1::ServerFrame::Response { id, .. } = frame else {
                    return None;
                };
                let e = encode_frame(&frame).err()?;
                encode_frame(&v1::ServerFrame::Response {
                    id,
                    result: Err(err(ErrorKind::TooLarge, refusal(&e))),
                })
                .ok()
            }),
            Self::V2(frame) => encode_frame(&frame).ok().or_else(|| {
                let v2::ServerFrame::Response { id, .. } = frame else {
                    return None;
                };
                let e = encode_frame(&frame).err()?;
                encode_frame(&v2::ServerFrame::Response {
                    id,
                    result: Err(v2::Error::new(v2::ErrorKind::TooLarge, refusal(&e))),
                })
                .ok()
            }),
        }
    }

    fn error(version: u32, id: u64, error: Error) -> Self {
        if version >= v2::VERSION {
            Self::V2(v2::ServerFrame::Response {
                id,
                result: Err(error.into()),
            })
        } else {
            Self::V1(v1::ServerFrame::Response {
                id,
                result: Err(error),
            })
        }
    }

    fn protocol_error(version: u32, message: String) -> Self {
        if version >= v2::VERSION {
            Self::V2(v2::ServerFrame::ProtocolError { message })
        } else {
            Self::V1(v1::ServerFrame::ProtocolError { message })
        }
    }
}

/// What the writer task sends.
enum Outgoing {
    Frame(Answer),
    /// A protocol error: sent, then the connection is closed.
    Fatal(String),
}

/// A request, in the connection's version.
enum Incoming {
    V1(Request),
    V2(v2::Request),
}

impl Incoming {
    /// An upload's chunk, end or abort: carried out in order.
    fn is_upload_step(&self) -> bool {
        let request = match self {
            Self::V1(r) | Self::V2(v2::Request::V1(r)) => r,
            Self::V2(_) => return false,
        };
        matches!(
            request,
            Request::UploadChunk { .. } | Request::UploadEnd { .. } | Request::UploadAbort { .. }
        )
    }
}

/// Decodes a request frame of `version`: its ID, the host it expects
/// and the request.
fn decode_request(
    version: u32,
    body: &[u8],
) -> Result<(u64, Option<HostId>, Incoming), ghostd_protocol::FrameError> {
    if version >= v2::VERSION {
        let v2::ClientFrame::Request {
            id,
            expected_host,
            body,
        } = decode::<v2::ClientFrame>(body)?;
        Ok((id, expected_host, Incoming::V2(body)))
    } else {
        let v1::ClientFrame::Request { id, body } = decode::<v1::ClientFrame>(body)?;
        Ok((id, None, Incoming::V1(body)))
    }
}

async fn answer(shared: &Shared, uploads: &Arc<Uploads>, id: u64, request: Incoming) -> Answer {
    match request {
        Incoming::V1(request) => Answer::V1(v1::ServerFrame::Response {
            id,
            result: handle(shared, uploads, request).await,
        }),
        Incoming::V2(request) => Answer::V2(v2::ServerFrame::Response {
            id,
            result: handle_v2(shared, uploads, request).await,
        }),
    }
}

#[allow(clippy::too_many_lines)]
async fn connection(stream: UnixStream, shared: Arc<Shared>) {
    let (mut reader, mut writer) = stream.into_split();
    let mut decoder = FrameDecoder::with_max(MAX_HELLO_FRAME);
    let mut buf = vec![0u8; 64 * 1024];
    let greeted = tokio::time::timeout(
        HELLO_TIMEOUT,
        hello(&mut reader, &mut writer, &mut decoder, &mut buf),
    )
    .await;
    let (relay, version) = match greeted {
        Ok(Ok(Some(done))) => done,
        Ok(Ok(None)) => return,
        Ok(Err(e)) => {
            log(&shared.paths, &format!("worker: hello: {e}"));
            return;
        }
        Err(_) => {
            log(&shared.paths, "worker: hello timed out");
            return;
        }
    };
    decoder.set_max(MAX_FRAME);
    let (tx, mut rx) = mpsc::channel::<Outgoing>(OUTGOING_QUEUE);
    let writer_task = tokio::spawn(async move {
        while let Some(out) = rx.recv().await {
            let (frame, fatal) = match out {
                Outgoing::Frame(frame) => (frame, false),
                Outgoing::Fatal(message) => (Answer::protocol_error(version, message), true),
            };
            let Some(bytes) = frame.encode() else {
                continue;
            };
            if writer.write_all(&bytes).await.is_err() {
                return;
            }
            if fatal {
                let _ = writer.shutdown().await;
                return;
            }
        }
        let _ = writer.shutdown().await;
    });
    let label = relay.client_label.clone().unwrap_or_else(|| "-".into());
    let in_flight = Arc::new(Semaphore::new(MAX_IN_FLIGHT));
    let uploads = Arc::new(Uploads::default());
    // An upload's chunks, its end and its abort are carried out one at a
    // time in the order they arrive, so that a client may send the chunks
    // without waiting for each answer. Everything else runs concurrently.
    let (upload_tx, mut upload_rx) =
        mpsc::channel::<(u64, Incoming, OwnedSemaphorePermit)>(MAX_IN_FLIGHT);
    let upload_task = {
        let tx = tx.clone();
        let shared = Arc::clone(&shared);
        let uploads = Arc::clone(&uploads);
        tokio::spawn(async move {
            while let Some((id, request, permit)) = upload_rx.recv().await {
                let answer = answer(&shared, &uploads, id, request).await;
                let _ = tx.send(Outgoing::Frame(answer)).await;
                drop(permit);
            }
        })
    };
    loop {
        let body = match read_frame(&mut reader, &mut decoder, &mut buf).await {
            Ok(Some(body)) => body,
            Ok(None) => break,
            Err(e) => {
                log(&shared.paths, &format!("worker: client {label}: {e}"));
                let _ = tx.send(Outgoing::Fatal(e)).await;
                break;
            }
        };
        let (id, expected_host, request) = match decode_request(version, &body) {
            Ok(request) => request,
            Err(e) => {
                log(&shared.paths, &format!("worker: client {label}: {e}"));
                let _ = tx.send(Outgoing::Fatal(e.to_string())).await;
                break;
            }
        };
        // Before anything else: a request meant for another machine runs
        // nothing here, nor one that cannot be checked.
        if let Some(expected) = expected_host
            && let Some(message) = host_mismatch(shared.host_id().await, expected)
        {
            let mismatch = Answer::V2(v2::ServerFrame::Response {
                id,
                result: Err(v2::Error::new(v2::ErrorKind::HostMismatch, message)),
            });
            let _ = tx.send(Outgoing::Frame(mismatch)).await;
            continue;
        }
        let Ok(permit) = Arc::clone(&in_flight).try_acquire_owned() else {
            let busy = Answer::error(
                version,
                id,
                err(
                    ErrorKind::Busy,
                    format!("{MAX_IN_FLIGHT} requests are in flight on this connection"),
                ),
            );
            let _ = tx.send(Outgoing::Frame(busy)).await;
            continue;
        };
        if request.is_upload_step() {
            // The permits bound the queue: this never waits.
            let _ = upload_tx.send((id, request, permit)).await;
            continue;
        }
        let tx = tx.clone();
        let shared = Arc::clone(&shared);
        let uploads = Arc::clone(&uploads);
        tokio::spawn(async move {
            let answer = answer(&shared, &uploads, id, request).await;
            let _ = tx.send(Outgoing::Frame(answer)).await;
            drop(permit);
        });
    }
    // Answer what is in flight, then close.
    drop(upload_tx);
    let all = u32::try_from(MAX_IN_FLIGHT).unwrap_or(u32::MAX);
    let _ = in_flight.acquire_many(all).await;
    let _ = upload_task.await;
    drop(tx);
    let _ = writer_task.await;
    drop(uploads);
}

/// Why a request that expects `expected` is refused, `None` when this is
/// the host it expects.
fn host_mismatch(ours: Result<HostId, String>, expected: HostId) -> Option<String> {
    match ours {
        Ok(ours) if ours == expected => None,
        Ok(ours) => Some(format!(
            "this ghostd's host ID is {ours}, the request expected {expected}: the name or \
             address now reaches another machine, or this machine's ghostd state is new; nothing \
             was run"
        )),
        Err(why) => Some(format!(
            "this ghostd cannot read its host ID, so it cannot tell whether it is the host the \
             request expected ({expected}); nothing was run: {why}"
        )),
    }
}

async fn blocking_v2<T, F>(f: F) -> Result<T, v2::Error>
where
    F: FnOnce() -> Result<T, v2::Error> + Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| v2::Error::new(v2::ErrorKind::Internal, format!("a task failed: {e}")))?
}

/// A version 2 request: version 1's are carried out as version 1 does.
async fn handle_v2(
    shared: &Shared,
    uploads: &Arc<Uploads>,
    request: v2::Request,
) -> Result<v2::Response, v2::Error> {
    use v2::Request as R;
    use v2::Response as A;
    let sessions = Arc::clone(&shared.sessions);
    match request {
        R::V1(request) => handle(shared, uploads, request)
            .await
            .map(A::V1)
            .map_err(v2::Error::from),
        R::Identify => {
            let host_id = shared.host_id().await.map_err(|why| {
                v2::Error::new(
                    v2::ErrorKind::Io,
                    format!("this ghostd has no host ID: {why}"),
                )
            })?;
            blocking_v2(move || Ok(A::Identity(machine::identity(host_id)))).await
        }
        R::SessionStart(spec) => sessions
            .start(spec)
            .await
            .map(|session_id| A::SessionStarted { session_id }),
        R::SessionSend { session_id, input } => {
            sessions.send(&session_id, input).await.map(|()| A::DONE)
        }
        R::SessionRead {
            session_id,
            wait_ms,
            until,
            scrollback_lines,
        } => sessions
            .read(&session_id, wait_ms, until, scrollback_lines)
            .await
            .map(A::Screen),
        R::SessionResize {
            session_id,
            cols,
            rows,
        } => sessions
            .resize(&session_id, cols, rows)
            .await
            .map(|()| A::DONE),
        R::SessionSignal { session_id, signal } => {
            sessions.signal(&session_id, signal).await.map(|()| A::DONE)
        }
        R::SessionList => blocking_v2(move || Ok(A::Sessions(sessions.list()))).await,
        R::SessionClose {
            session_id,
            grace_ms,
        } => sessions.close(session_id, grace_ms).await.map(A::Session),
        R::SessionLogRead {
            session_id,
            offset,
            max_len,
        } => {
            blocking_v2(move || {
                sessions
                    .log_read(&session_id, offset, max_len)
                    .map(|slice| A::V1(Response::LogSlice(slice)))
            })
            .await
        }
        R::Wait(spec) => waits::wait(Arc::clone(&shared.jobs), sessions, spec)
            .await
            .map(|(met, elapsed_ms, detail)| A::Waited {
                met,
                elapsed_ms,
                detail,
            }),
        R::MachineState => {
            let path = shared.path_env.clone();
            blocking_v2(move || Ok(A::Machine(Box::new(machine::state(path.as_deref()))))).await
        }
    }
}

async fn blocking<F>(f: F) -> Result<Response, Error>
where
    F: FnOnce() -> Result<Response, Error> + Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| err(ErrorKind::Internal, format!("a task failed: {e}")))?
}

#[allow(clippy::too_many_lines)]
async fn handle(
    shared: &Shared,
    uploads: &Arc<Uploads>,
    request: Request,
) -> Result<Response, Error> {
    let jobs = Arc::clone(&shared.jobs);
    match request {
        Request::Ping => Ok(Response::Pong),
        Request::Exec(spec) => jobs.exec(spec).await.map(Response::Exec),
        Request::JobStart(spec) => jobs
            .job_start(spec)
            .await
            .map(|job_id| Response::JobStarted { job_id }),
        Request::JobList {
            include_finished,
            limit,
        } => blocking(move || Ok(Response::Jobs(jobs.list(include_finished, limit)))).await,
        Request::JobStatus { job_id } => {
            blocking(move || jobs.info(&job_id).map(Response::Job)).await
        }
        Request::JobWait { job_id, timeout_ms } => {
            jobs.wait(job_id, timeout_ms).await.map(Response::Job)
        }
        Request::JobLogRead {
            job_id,
            stream,
            offset,
            max_len,
        } => {
            blocking(move || {
                jobs.log_read(&job_id, stream, offset, max_len)
                    .map(Response::LogSlice)
            })
            .await
        }
        Request::JobSignal { job_id, signal } => {
            blocking(move || jobs.signal(&job_id, signal).map(|()| Response::Done)).await
        }
        Request::JobStop { job_id, grace_ms } => {
            jobs.stop(job_id, grace_ms).await.map(Response::Job)
        }
        Request::JobRemove { job_id } => {
            blocking(move || jobs.remove(&job_id).map(|()| Response::Done)).await
        }
        Request::FileStat { path, follow } => blocking(move || files::stat(&path, follow)).await,
        Request::FileRead { path, offset, len } => {
            blocking(move || files::read(&path, offset, len)).await
        }
        Request::FileWrite {
            path,
            data,
            mode,
            create_dirs,
        } => blocking(move || files::write(&path, &data, mode, create_dirs)).await,
        Request::UploadBegin {
            path,
            mode,
            create_dirs,
        } => {
            let uploads = Arc::clone(uploads);
            blocking(move || uploads.begin(&path, mode, create_dirs)).await
        }
        Request::UploadChunk {
            handle,
            offset,
            data,
        } => {
            let uploads = Arc::clone(uploads);
            blocking(move || uploads.chunk(handle, offset, &data)).await
        }
        Request::UploadEnd { handle, sha256 } => {
            let uploads = Arc::clone(uploads);
            blocking(move || uploads.end(handle, sha256)).await
        }
        Request::UploadAbort { handle } => {
            let uploads = Arc::clone(uploads);
            blocking(move || uploads.abort(handle)).await
        }
        Request::FileEdit {
            path,
            old,
            new,
            replace_all,
        } => blocking(move || files::edit(&path, &old, &new, replace_all)).await,
        Request::FileList {
            path,
            depth,
            max_entries,
        } => blocking(move || files::list(&path, depth, max_entries)).await,
        Request::FileSearch {
            pattern,
            path,
            globs,
            case_insensitive,
            hidden,
            max_matches,
        } => {
            blocking(move || {
                files::search(&SearchSpec {
                    pattern: &pattern,
                    path: &path,
                    globs: &globs,
                    case_insensitive,
                    hidden,
                    max_matches,
                })
            })
            .await
        }
        Request::FileHash { path } => blocking(move || files::hash(&path)).await,
        Request::FileRemove { path, recursive } => {
            blocking(move || files::remove(&path, recursive)).await
        }
        Request::FileRename {
            from,
            to,
            overwrite,
        } => blocking(move || files::rename(&from, &to, overwrite)).await,
        Request::FileMkdir {
            path,
            parents,
            mode,
        } => blocking(move || files::mkdir(&path, parents, mode)).await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_host_check() {
        let ours = HostId([1; 16]);
        assert_eq!(host_mismatch(Ok(ours), ours), None);
        let other = host_mismatch(Ok(ours), HostId([2; 16])).unwrap();
        assert!(other.contains(&ours.to_string()), "{other}");
        assert!(other.contains(&HostId([2; 16]).to_string()), "{other}");
        // An ID that cannot be read matches none.
        let unread = host_mismatch(Err("host-id: broken".into()), ours).unwrap();
        assert!(unread.contains("cannot read"), "{unread}");
        assert!(unread.contains("host-id: broken"), "{unread}");
        assert!(unread.contains(&ours.to_string()), "{unread}");
    }

    #[tokio::test]
    async fn a_wake_collects_soon_and_a_burst_at_most_once_a_gap() {
        use tokio::time::Instant;
        let wake = tokio::sync::Notify::new();
        let every = Duration::from_secs(30);
        let gap = Duration::from_millis(200);
        // Not woken: the regular interval (cut short here).
        let last = Instant::now();
        assert!(
            tokio::time::timeout(gap * 2, next_collection(&wake, last, every, gap))
                .await
                .is_err()
        );
        // Woken: one gap after the last collection, not the interval.
        let last = Instant::now();
        wake.notify_one();
        next_collection(&wake, last, every, gap).await;
        let waited = last.elapsed();
        assert!(waited >= gap && waited < every, "{waited:?}");
        // A burst of wakes: each collection still a gap after the last.
        let mut runs = Vec::new();
        let begun = Instant::now();
        for _ in 0..3 {
            let last = Instant::now();
            runs.push(last);
            for _ in 0..50 {
                wake.notify_one();
            }
            next_collection(&wake, last, every, gap).await;
        }
        for pair in runs.windows(2) {
            assert!(pair[1] - pair[0] >= gap);
        }
        assert!(begun.elapsed() >= gap * 3);
    }

    #[test]
    fn only_the_own_uid() {
        assert!(peer_allowed(1000, 1000));
        assert!(!peer_allowed(0, 1000));
        assert!(!peer_allowed(1001, 1000));
    }
}
