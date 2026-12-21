# Changelog

## Unreleased

- `ghostd_client::remote_command(client)`: the command to run over SSH to
  reach an installed `ghostd stdio` under a client label, with the fixed list
  of install paths to try, and the `NOT_INSTALLED` answer and status.

## 2.0.0

The wire protocol is unchanged (versions 1 and 2); what an `Exec` without a
`job_id` keeps is not, hence the major version.

- An `Exec` without `job_id` or `keep_on_timeout`, whose `program` is an
  `Argv`, keeps no job: it runs under a shim in memory mode and writes
  nothing to disk. Its `ExecResult.job_id` is empty, and `JobList`,
  `JobStatus` and `JobLogRead` do not know it. A client that wants the
  full log or a listed job chooses a `job_id`. Until 1.x such an `Exec`
  kept a job with a server-chosen ID for `exec_retention_hours`.
- A worker that ends while such an `Exec` runs (an update, a crash,
  `ghostd stop`) stops the program's whole tree, rather than leaving it to
  finish unanswered.
- These execs count toward `max_running_jobs` with the jobs, and share
  64 MiB for their output (twice `output_cap`, and the stdin, each); one
  that does not fit, and a `Script`, runs as a job as before.
- Job directories past `max_jobs_kept` are collected within a minute, not
  at the next 10-minute round.
