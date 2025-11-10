QueueCTL (Python)
=================

A simple local job queue with a CLI, persistent storage via SQLite, workers with retries and exponential backoff, a dead-letter queue (DLQ), and basic configuration.

Features
--------
- Enqueue shell commands as jobs with optional scheduling (`run_at`).
- Job states: `pending`, `processing`, `completed`, `failed`, `dead`.
- Worker(s) that execute jobs, with retries up to `max_retries`.
- Exponential backoff between retries: `delay_seconds = backoff_base ** attempts`.
- Dead-letter queue for jobs that exceeded retries.
- List jobs filtered by state.
- DLQ listing and retry.
- Config: `max_retries`, `backoff_base`.
- Start multiple workers with `--count`.

Install
-------
No external dependencies required. Uses Python 3.10+ and SQLite (standard library).

Usage
-----
Activate venv if you created one:

```bash
source .venv/bin/activate
```

Run the CLI:

```bash
python queuectl.py --help
```

Examples
--------
- Enqueue:
```bash
python queuectl.py enqueue '{"id":"job1","command":"echo Hello","max_retries":3}'
python queuectl.py enqueue '{"id":"job2","command":"sleep 2","run_at":"2025-11-30T10:00:00Z"}'
```

- Start 3 workers in background:
```bash
python queuectl.py worker start --count 3
```

- Stop workers:
```bash
python queuectl.py worker stop
```

- Status:
```bash
python queuectl.py status
```

- List jobs:
```bash
python queuectl.py list --state pending
```

- DLQ list and retry:
```bash
python queuectl.py dlq list
python queuectl.py dlq retry job1
```

- Config:
```bash
python queuectl.py config set max-retries 5
python queuectl.py config set backoff-base 2
python queuectl.py config get
```

Job JSON
--------
Minimal required:
```json
{
  "id": "unique-job-id",
  "command": "echo 'Hello World'"
}
```

Optional fields:
- `max_retries` (int) overrides global config for this job.
- `run_at` (ISO8601 UTC) schedule time; if in the future, job won’t run until then.

Notes
-----
- Worker uses `subprocess` to run shell commands (`/bin/sh -c`).
- Exponential backoff uses integer seconds with `next_run_at` stored in DB.
- A single PID file manages all workers; `--count` starts N processes.
- Logs are printed to stdout/stderr of the worker processes. See `.queuectl/worker.log` for combined logs.


