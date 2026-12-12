//! Exec: bytes in, bytes out, nothing parsed by a shell.

#![allow(clippy::too_many_lines)]

mod common;

use common::{Env, argv, exec, sh, wait_gone, wait_job};
use ghostd_protocol::v1::{
    ExecResult, ExecSpec, JobState, Outcome, Program, Request, Response, Stream,
};

/// A client-chosen job ID, so that the Exec keeps a job.
fn job_id() -> String {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    format!(
        "j{:016x}",
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    )
}

/// The entries under the jobs directory.
fn job_dirs(env: &Env) -> usize {
    std::fs::read_dir(env.state.join("jobs")).map_or(0, Iterator::count)
}

fn hostile() -> Vec<Vec<u8>> {
    vec![
        b"'".to_vec(),
        b"\"".to_vec(),
        b"$HOME".to_vec(),
        b"*".to_vec(),
        b";".to_vec(),
        b"a b".to_vec(),
        b"line\nbreak".to_vec(),
        Vec::new(),
        vec![0xff, 0xfe, b'x'],
        b"`id` $(id) \\".to_vec(),
    ]
}

/// Prints each argument followed by a NUL.
const PRINT_ARGS: &[u8] = b"for a; do printf '%s' \"$a\"; printf '\\000'; done";

fn print_args(args: &[Vec<u8>]) -> ExecSpec {
    let mut v = vec![
        b"/bin/sh".to_vec(),
        b"-c".to_vec(),
        PRINT_ARGS.to_vec(),
        b"sh".to_vec(),
    ];
    v.extend(args.iter().cloned());
    ExecSpec {
        program: Program::Argv(v),
        ..ExecSpec::default()
    }
}

fn nul_joined(args: &[Vec<u8>]) -> Vec<u8> {
    args.iter()
        .flat_map(|a| a.iter().copied().chain(std::iter::once(0)))
        .collect()
}

#[tokio::test]
async fn argv_reaches_the_program_byte_for_byte() {
    let env = Env::new();
    let c = env.connect().await;
    let r = exec(&c, print_args(&hostile())).await;
    assert_eq!(r.outcome, Outcome::Exited { code: 0 });
    assert_eq!(r.stdout.data, nul_joined(&hostile()));
    // Through the login shell too: as positional parameters.
    let mut spec = print_args(&hostile());
    spec.login = true;
    let r = exec(&c, spec).await;
    assert_eq!(r.outcome, Outcome::Exited { code: 0 }, "{r:?}");
    assert_eq!(r.stdout.data, nul_joined(&hostile()));
}

#[tokio::test]
async fn scripts() {
    let env = Env::new();
    let c = env.connect().await;
    let body = b"#!/bin/sh\necho \"it's \\\"quoted\\\"\" \"$1\" \"$#\"\n".to_vec();
    let r = exec(
        &c,
        ExecSpec {
            program: Program::Script {
                body,
                interpreter: None,
                args: vec![b"a b".to_vec()],
            },
            ..ExecSpec::default()
        },
    )
    .await;
    assert_eq!(r.outcome, Outcome::Exited { code: 0 }, "{r:?}");
    assert_eq!(r.stdout.data, b"it's \"quoted\" a b 1\n");
    // No shebang: /bin/sh. An interpreter given: it.
    let r = exec(
        &c,
        ExecSpec {
            program: Program::Script {
                body: b"echo plain \"$1\"".to_vec(),
                interpreter: None,
                args: vec![b"x".to_vec()],
            },
            ..ExecSpec::default()
        },
    )
    .await;
    assert_eq!(r.stdout.data, b"plain x\n");
    let r = exec(
        &c,
        ExecSpec {
            program: Program::Script {
                body: b"line one\nline two\n".to_vec(),
                interpreter: Some(vec![b"/bin/cat".to_vec()]),
                args: Vec::new(),
            },
            ..ExecSpec::default()
        },
    )
    .await;
    assert_eq!(r.stdout.data, b"line one\nline two\n");
}

#[tokio::test]
async fn stdin_env_and_cwd() {
    let env = Env::new();
    std::fs::create_dir(env.home.join("sub dir")).unwrap();
    let c = env.connect().await;
    let r = exec(
        &c,
        ExecSpec {
            program: argv(&[b"cat"]),
            stdin: Some(b"in\0put\xff".to_vec()),
            job_id: Some(job_id()),
            ..ExecSpec::default()
        },
    )
    .await;
    assert_eq!(r.stdout.data, b"in\0put\xff");
    assert!(env.job_dir(&r.job_id).is_dir());
    assert!(
        !env.job_dir(&r.job_id).join("stdin").exists(),
        "stdin stayed on disk"
    );
    let mut spec = sh("printf '%s|%s' \"$FOO\" \"${HOME-unset}\"");
    spec.env = vec![(b"FOO".to_vec(), b"b a r".to_vec())];
    spec.env_remove = vec![b"HOME".to_vec()];
    assert_eq!(exec(&c, spec).await.stdout.data, b"b a r|unset");
    let mut spec = ExecSpec {
        program: argv(&[b"/usr/bin/env"]),
        ..ExecSpec::default()
    };
    spec.env_clear = true;
    spec.env = vec![(b"ONLY".to_vec(), b"1".to_vec())];
    assert_eq!(exec(&c, spec).await.stdout.data, b"ONLY=1\n");
    let mut spec = argv_spec(&[b"pwd"]);
    spec.cwd = Some(b"sub dir".to_vec());
    let expected = format!("{}\n", env.home.join("sub dir").display());
    assert_eq!(exec(&c, spec).await.stdout.data, expected.as_bytes());
    let spec = argv_spec(&[b"pwd"]);
    let expected = format!("{}\n", env.home.display());
    assert_eq!(exec(&c, spec).await.stdout.data, expected.as_bytes());
}

fn argv_spec(args: &[&[u8]]) -> ExecSpec {
    ExecSpec {
        program: argv(args),
        ..ExecSpec::default()
    }
}

#[tokio::test]
async fn exit_codes_signals_and_failures() {
    let env = Env::new();
    let c = env.connect().await;
    let r = exec(&c, sh("echo out; echo err >&2; exit 7")).await;
    assert_eq!(r.outcome, Outcome::Exited { code: 7 });
    assert_eq!(r.stdout.data, b"out\n");
    assert_eq!(r.stderr.data, b"err\n");
    assert_eq!(
        exec(&c, sh("kill -9 $$")).await.outcome,
        Outcome::Signaled { signal: 9 }
    );
    let r = exec(&c, argv_spec(&[b"/nonexistent/program"])).await;
    let Outcome::FailedToStart { message } = r.outcome else {
        panic!("{r:?}")
    };
    assert!(message.contains("/nonexistent/program"), "{message}");
    // An empty argv is refused.
    let e = c
        .call(Request::Exec(ExecSpec {
            program: Program::Argv(Vec::new()),
            ..ExecSpec::default()
        }))
        .await
        .unwrap_err();
    assert!(e.to_string().contains("argv"), "{e}");
}

#[tokio::test]
async fn a_timeout_kills_the_tree() {
    let env = Env::new();
    let c = env.connect().await;
    let mut spec = sh("sleep 101 & echo $!; sleep 100");
    spec.timeout_ms = Some(300);
    let r = exec(&c, spec).await;
    assert_eq!(r.outcome, Outcome::TimedOut { killed: true }, "{r:?}");
    let pid: u32 = String::from_utf8(r.stdout.data)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    wait_gone(pid);
}

#[tokio::test]
async fn keep_on_timeout_leaves_a_job() {
    let env = Env::new();
    let c = env.connect().await;
    let mut spec = sh("echo begun; sleep 1; echo done");
    spec.timeout_ms = Some(200);
    spec.keep_on_timeout = true;
    let r = exec(&c, spec).await;
    assert_eq!(r.outcome, Outcome::TimedOut { killed: false });
    assert_eq!(r.stdout.data, b"begun\n");
    let info = wait_job(&c, &r.job_id).await;
    assert_eq!(info.state, JobState::Exited { code: 0 });
    let Response::LogSlice(slice) = c
        .call(Request::JobLogRead {
            job_id: r.job_id.clone(),
            stream: Stream::Stdout,
            offset: Some(0),
            max_len: 1000,
        })
        .await
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(slice.data, b"begun\ndone\n");
    assert!(slice.ended);
}

#[tokio::test]
async fn output_over_the_cap() {
    let env = Env::new();
    let c = env.connect().await;
    let expected: Vec<u8> = (1..=100_000)
        .flat_map(|i| format!("{i}\n").into_bytes())
        .collect();
    // In memory: the last bytes, the total and where they start.
    let mut spec = sh("seq 1 100000");
    spec.output_cap = Some(1000);
    let r = exec(&c, spec.clone()).await;
    assert_eq!(r.job_id, "");
    assert_eq!(r.stdout.total, expected.len() as u64);
    assert_eq!(r.stdout.data, expected[expected.len() - 1000..]);
    assert_eq!(r.stdout.offset, expected.len() as u64 - 1000);
    // As a job: the same, and the whole log is kept.
    spec.job_id = Some(job_id());
    let r = exec(&c, spec).await;
    assert_eq!(r.stdout.total, expected.len() as u64);
    assert_eq!(r.stdout.data, expected[expected.len() - 1000..]);
    assert_eq!(r.stdout.offset, expected.len() as u64 - 1000);
    let Response::LogSlice(slice) = c
        .call(Request::JobLogRead {
            job_id: r.job_id.clone(),
            stream: Stream::Stdout,
            offset: Some(0),
            max_len: 8 * 1024 * 1024,
        })
        .await
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(slice.data, expected);
    assert_eq!(slice.offset, 0);
}

#[tokio::test]
async fn an_exec_job_is_listed() {
    let env = Env::new();
    let c = env.connect().await;
    let mut spec = sh("true");
    spec.name = Some("named".into());
    spec.job_id = Some(job_id());
    let r = exec(&c, spec).await;
    let Response::Jobs(jobs) = c
        .call(Request::JobList {
            include_finished: true,
            limit: 0,
        })
        .await
        .unwrap()
    else {
        panic!()
    };
    assert!(
        jobs.iter()
            .any(|j| j.job_id == r.job_id && j.name.as_deref() == Some("named"))
    );
}

#[tokio::test]
async fn a_daemon_outlives_a_normal_exit_and_the_rest_is_stopped() {
    let env = Env::new();
    let c = env.connect().await;
    // `setsid` detaches the first sleep into a session of its own, as a
    // daemon (start-stop-daemon --background, pg_ctl, nginx) does; the
    // second stays in the job's session. The shell exits at once, before
    // the first may even have called setsid.
    let mut spec = sh(
        "setsid sleep 77 >/dev/null 2>&1 </dev/null & echo $!; sleep 78 >/dev/null 2>&1 & echo $!; echo started",
    );
    // Kept as a job, to read its state after the answer.
    spec.job_id = Some(job_id());
    let r = exec(&c, spec).await;
    assert_eq!(r.outcome, Outcome::Exited { code: 0 }, "{r:?}");
    let text = String::from_utf8(r.stdout.data.clone()).unwrap();
    let pids: Vec<u32> = text.lines().filter_map(|l| l.parse().ok()).collect();
    assert_eq!(pids.len(), 2, "{text}");
    let (daemon, leftover) = (pids[0], pids[1]);
    // The answer came after the shim stopped what was left in the
    // session: no process of the Exec outlives it.
    assert_eq!(r.stopped, 1, "{r:?}");
    assert!(
        !common::alive(leftover),
        "the background sleep outlived the Exec"
    );
    env.wait_for("the shim to exit", || env.processes("shim").is_empty());
    assert!(common::alive(daemon), "the detached daemon was killed");
    let info = wait_job(&c, &r.job_id).await;
    assert_eq!(info.state, JobState::Exited { code: 0 });
    assert!(info.finished);
    assert_eq!(info.processes, 0);
    common::signal(daemon, 9);
}

#[tokio::test]
async fn leftovers_that_ignore_sigterm_or_are_stopped_are_killed_before_the_answer() {
    let env = Env::with_config("stop_grace_ms = 1000\n");
    let c = env.connect().await;
    // One leftover ignores SIGTERM, one is SIGSTOPped; both need the
    // SIGKILL after the grace.
    let r = exec(
        &c,
        sh("(trap '' TERM; exec sleep 309) >/dev/null 2>&1 & echo $!; sh -c 'kill -STOP $$' & echo $!; echo hi"),
    )
    .await;
    assert_eq!(r.outcome, Outcome::Exited { code: 0 }, "{r:?}");
    let text = String::from_utf8(r.stdout.data.clone()).unwrap();
    let pids: Vec<u32> = text.lines().filter_map(|l| l.parse().ok()).collect();
    assert_eq!(pids.len(), 2, "{text}");
    assert_eq!(r.stopped, 2, "{r:?}");
    for pid in pids {
        // Reaped or not yet, none may still run.
        assert!(!common::alive(pid), "pid {pid} outlived the Exec");
    }
}

#[tokio::test]
async fn a_plain_exit_stops_nothing() {
    let env = Env::new();
    let c = env.connect().await;
    let r = exec(&c, sh("echo hi")).await;
    assert_eq!(r.outcome, Outcome::Exited { code: 0 });
    assert_eq!(r.stopped, 0);
}

#[tokio::test]
async fn a_kept_exec_keeps_what_it_starts_later() {
    let env = Env::new();
    let c = env.connect().await;
    // It is still running at the timeout, so it becomes a job; what it
    // starts in the background afterwards is the job's.
    let mut spec = sh("sleep 0.6; sleep 305 >/dev/null 2>&1 & echo started");
    spec.timeout_ms = Some(200);
    spec.keep_on_timeout = true;
    let r = exec(&c, spec).await;
    assert_eq!(r.outcome, Outcome::TimedOut { killed: false }, "{r:?}");
    env.wait_for("the background sleep", || env.processes("305").len() == 1);
    let job = r.job_id.clone();
    let mut info = common::status(&c, &job).await;
    let until = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while info.state == JobState::Running {
        assert!(std::time::Instant::now() < until);
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        info = common::status(&c, &job).await;
    }
    assert_eq!(info.state, JobState::Exited { code: 0 });
    // Past the settle, the background sleep still runs as part of the job.
    tokio::time::sleep(shim_settle() * 2).await;
    let info = common::status(&c, &job).await;
    assert!(!info.finished, "{info:?}");
    assert_eq!(info.processes, 1, "{info:?}");
    assert_eq!(env.processes("305").len(), 1);
    let Response::Job(stopped) = c
        .call(Request::JobStop {
            job_id: job,
            grace_ms: Some(300),
        })
        .await
        .unwrap()
    else {
        panic!()
    };
    assert!(stopped.finished);
    assert!(env.processes("305").is_empty());
}

/// The shim's settle (500 ms) after an Exec's program ends.
fn shim_settle() -> std::time::Duration {
    std::time::Duration::from_millis(500)
}

/// Runs `spec` in memory (no `job_id`) and as a job, and checks that the
/// memory run kept nothing on disk. Returns (memory, job).
async fn both_ways(
    env: &Env,
    c: &ghostd_client::Connection,
    spec: &ExecSpec,
) -> (ExecResult, ExecResult) {
    let before = job_dirs(env);
    let memory = exec(c, spec.clone()).await;
    assert_eq!(memory.job_id, "", "{memory:?}");
    assert_eq!(job_dirs(env), before, "a memory exec left a job directory");
    let mut kept = spec.clone();
    kept.job_id = Some(job_id());
    let job = exec(c, kept).await;
    (memory, job)
}

fn same(memory: &ExecResult, job: &ExecResult) {
    assert_eq!(memory.outcome, job.outcome);
    assert_eq!(memory.stdout, job.stdout);
    assert_eq!(memory.stderr, job.stderr);
    assert_eq!(memory.stopped, job.stopped);
}

#[tokio::test]
async fn an_exec_without_a_job_id_runs_in_memory_as_a_job_would() {
    let env = Env::new();
    std::fs::create_dir(env.home.join("sub dir")).unwrap();
    let c = env.connect().await;
    // Exit codes and output.
    let (m, j) = both_ways(&env, &c, &sh("echo out; echo err >&2; exit 7")).await;
    assert_eq!(m.outcome, Outcome::Exited { code: 7 });
    assert_eq!(
        (m.stdout.data.as_slice(), m.stderr.data.as_slice()),
        (&b"out\n"[..], &b"err\n"[..])
    );
    same(&m, &j);
    assert!(!j.job_id.is_empty());
    assert!(env.job_dir(&j.job_id).is_dir());
    // A signal.
    let (m, j) = both_ways(&env, &c, &sh("kill -9 $$")).await;
    assert_eq!(m.outcome, Outcome::Signaled { signal: 9 });
    same(&m, &j);
    // A timeout kills the tree.
    let mut spec = sh("echo begun; sleep 101 & echo $!; sleep 100");
    spec.timeout_ms = Some(300);
    let (m, j) = both_ways(&env, &c, &spec).await;
    assert_eq!(m.outcome, Outcome::TimedOut { killed: true }, "{m:?}");
    assert_eq!(m.outcome, j.outcome);
    for r in [&m, &j] {
        let text = String::from_utf8(r.stdout.data.clone()).unwrap();
        assert!(text.starts_with("begun\n"), "{text}");
        wait_gone(text.lines().nth(1).unwrap().parse().unwrap());
        assert!(r.duration_ms >= 300 && r.duration_ms < 5_000, "{r:?}");
    }
    // A program that leaves a background child: stopped before the answer.
    let (m, j) = both_ways(&env, &c, &sh("sleep 78 >/dev/null 2>&1 & echo $!")).await;
    for r in [&m, &j] {
        assert_eq!(r.outcome, Outcome::Exited { code: 0 });
        assert_eq!(r.stopped, 1, "{r:?}");
        let pid: u32 = String::from_utf8(r.stdout.data.clone())
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(
            !common::alive(pid),
            "the background sleep outlived the Exec"
        );
    }
    // The duration is the program's.
    let (m, j) = both_ways(&env, &c, &sh("sleep 0.3")).await;
    same(&m, &j);
    assert!(m.duration_ms >= 300 && m.duration_ms < 5_000, "{m:?}");
    // Stdin, also to a program that never reads it.
    let mut spec = ExecSpec {
        program: argv(&[b"cat"]),
        stdin: Some(b"in\0put\xff".to_vec()),
        ..ExecSpec::default()
    };
    let (m, j) = both_ways(&env, &c, &spec).await;
    assert_eq!(m.stdout.data, b"in\0put\xff");
    same(&m, &j);
    spec.program = argv(&[b"true"]);
    spec.stdin = Some(vec![b'x'; 4 * 1024 * 1024]);
    let (m, j) = both_ways(&env, &c, &spec).await;
    assert_eq!(m.outcome, Outcome::Exited { code: 0 });
    same(&m, &j);
    spec.stdin = Some(Vec::new());
    spec.program = argv(&[b"cat"]);
    let (m, j) = both_ways(&env, &c, &spec).await;
    assert_eq!(m.outcome, Outcome::Exited { code: 0 });
    same(&m, &j);
    // The environment and the working directory.
    let mut spec = sh("printf '%s|%s|%s' \"$FOO\" \"${HOME-unset}\" \"$(pwd)\"");
    spec.env = vec![(b"FOO".to_vec(), b"b a r".to_vec())];
    spec.env_remove = vec![b"HOME".to_vec()];
    spec.cwd = Some(
        env.home
            .join("sub dir")
            .into_os_string()
            .into_encoded_bytes(),
    );
    let (m, j) = both_ways(&env, &c, &spec).await;
    let expected = format!("b a r|unset|{}", env.home.join("sub dir").display());
    assert_eq!(m.stdout.data, expected.as_bytes());
    same(&m, &j);
    let mut spec = argv_spec(&[b"/usr/bin/env"]);
    spec.env_clear = true;
    spec.env = vec![(b"ONLY".to_vec(), b"1".to_vec())];
    let (m, j) = both_ways(&env, &c, &spec).await;
    assert_eq!(m.stdout.data, b"ONLY=1\n");
    same(&m, &j);
    // A program that cannot start.
    let (m, j) = both_ways(&env, &c, &argv_spec(&[b"/nonexistent/program"])).await;
    assert!(
        matches!(&m.outcome, Outcome::FailedToStart { message } if message.contains("/nonexistent/program")),
        "{m:?}"
    );
    same(&m, &j);
    assert_eq!(j.job_id, "");
    assert_eq!(job_dirs(&env), 10, "one per kept run that started");
}

#[tokio::test]
async fn a_script_or_keep_on_timeout_keeps_a_job() {
    let env = Env::new();
    let c = env.connect().await;
    let r = exec(
        &c,
        ExecSpec {
            program: Program::Script {
                body: b"echo hi".to_vec(),
                interpreter: None,
                args: Vec::new(),
            },
            ..ExecSpec::default()
        },
    )
    .await;
    assert_eq!(r.stdout.data, b"hi\n");
    assert!(!r.job_id.is_empty());
    assert!(env.job_dir(&r.job_id).is_dir());
    let mut spec = sh("echo kept");
    spec.keep_on_timeout = true;
    let r = exec(&c, spec).await;
    assert_eq!(r.outcome, Outcome::Exited { code: 0 });
    assert!(!r.job_id.is_empty());
    assert!(env.job_dir(&r.job_id).is_dir());
}

#[tokio::test(flavor = "multi_thread")]
async fn the_workers_death_stops_a_memory_exec() {
    let env = Env::new();
    let c = env.connect().await;
    let spec = sh("echo $$ > main.pid; sleep 300 & echo $! > child.pid; wait");
    let call = tokio::spawn(async move {
        let _ = c.call(Request::Exec(spec)).await;
    });
    let read = |name: &str| -> Option<u32> {
        std::fs::read_to_string(env.home.join(name))
            .ok()?
            .trim()
            .parse()
            .ok()
    };
    env.wait_for("the program's pids", || {
        read("main.pid").is_some() && read("child.pid").is_some()
    });
    let (main, child) = (read("main.pid").unwrap(), read("child.pid").unwrap());
    assert!(common::alive(main) && common::alive(child));
    for worker in env.processes("worker") {
        common::signal(worker, 9);
    }
    // The shim's lifeline closed: it stops the whole tree.
    wait_gone(main);
    wait_gone(child);
    env.wait_for("the shim to exit", || env.processes("shim").is_empty());
    let _ = call.await;
    assert_eq!(job_dirs(&env), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn memory_execs_count_toward_max_running_jobs() {
    let env = Env::with_config("stop_grace_ms = 300\nmax_running_jobs = 1\n");
    let c = env.connect().await;
    let first = {
        let c = env.connect().await;
        tokio::spawn(async move { exec(&c, sh("sleep 1")).await })
    };
    env.wait_for("the memory exec", || env.processes("shim").len() == 1);
    let e = c.call(Request::Exec(sh("true"))).await.unwrap_err();
    assert!(
        matches!(&e, ghostd_client::ClientError::Remote(r) if r.kind == ghostd_protocol::v2::ErrorKind::Busy),
        "{e}"
    );
    let e = c.call(Request::JobStart(sh("true"))).await.unwrap_err();
    assert!(
        matches!(&e, ghostd_client::ClientError::Remote(r) if r.kind == ghostd_protocol::v2::ErrorKind::Busy),
        "{e}"
    );
    let r = first.await.unwrap();
    assert_eq!(r.outcome, Outcome::Exited { code: 0 });
    // Its place is free again.
    assert_eq!(
        exec(&c, sh("true")).await.outcome,
        Outcome::Exited { code: 0 }
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn past_the_memory_budget_an_exec_runs_as_a_job() {
    let env = Env::new();
    let c = env.connect().await;
    // Each holds 2 × 8 MiB of the 64 MiB.
    let big = |script: &str| {
        let mut spec = sh(script);
        spec.output_cap = Some(8 * 1024 * 1024);
        spec
    };
    let mut running = Vec::new();
    for _ in 0..4 {
        let c = env.connect().await;
        let spec = big("sleep 2");
        running.push(tokio::spawn(async move { exec(&c, spec).await }));
    }
    env.wait_for("four memory execs", || env.processes("shim").len() == 4);
    let r = exec(&c, big("echo over")).await;
    assert_eq!(r.stdout.data, b"over\n");
    assert!(!r.job_id.is_empty(), "{r:?}");
    assert!(env.job_dir(&r.job_id).is_dir());
    for task in running {
        let r = task.await.unwrap();
        assert_eq!(r.outcome, Outcome::Exited { code: 0 });
        assert_eq!(r.job_id, "");
    }
    // The budget is free again.
    assert_eq!(exec(&c, big("true")).await.job_id, "");
}
