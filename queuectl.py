#!/usr/bin/env python3
import argparse
import contextlib
import datetime as dt
import json
import os
import signal
import sqlite3
import subprocess
import sys
import time
from multiprocessing import Process
from pathlib import Path
from typing import Any, Dict, Optional, Tuple, List


APP_DIR = Path(os.getenv("QUEUECTL_HOME", Path.cwd() / ".queuectl")).resolve()
DB_PATH = APP_DIR / "queue.db"
PID_PATH = APP_DIR / "worker.pid"
LOG_PATH = APP_DIR / "worker.log"


def ensure_app_dir() -> None:
    APP_DIR.mkdir(parents=True, exist_ok=True)


def get_conn() -> sqlite3.Connection:
    ensure_app_dir()
    conn = sqlite3.connect(str(DB_PATH))
    conn.row_factory = sqlite3.Row
    with conn:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
    return conn


def init_db(conn: sqlite3.Connection) -> None:
    with conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY,
                command TEXT NOT NULL,
                state TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                max_retries INTEGER,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                run_at TEXT,
                next_run_at TEXT,
                last_error TEXT
            );
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS config (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            """
        )
        # defaults
        conn.execute(
            "INSERT OR IGNORE INTO config(key, value) VALUES('max_retries', '3')"
        )
        conn.execute(
            "INSERT OR IGNORE INTO config(key, value) VALUES('backoff_base', '2')"
        )


def utcnow() -> str:
    return dt.datetime.utcnow().replace(microsecond=0).isoformat() + "Z"


def parse_iso8601(s: Optional[str]) -> Optional[dt.datetime]:
    if not s:
        return None
    # basic parse for YYYY-MM-DDTHH:MM:SSZ
    try:
        if s.endswith("Z"):
            s = s[:-1]
        return dt.datetime.fromisoformat(s)
    except Exception:
        return None


def get_config(conn: sqlite3.Connection) -> Dict[str, str]:
    cur = conn.execute("SELECT key, value FROM config;")
    return {row["key"]: row["value"] for row in cur.fetchall()}


def set_config(conn: sqlite3.Connection, key: str, value: str) -> None:
    with conn:
        conn.execute(
            "INSERT INTO config(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value;",
            (key, value),
        )


def job_exists(conn: sqlite3.Connection, job_id: str) -> bool:
    cur = conn.execute("SELECT 1 FROM jobs WHERE id = ?;", (job_id,))
    return cur.fetchone() is not None


def enqueue_job(conn: sqlite3.Connection, payload: Dict[str, Any]) -> None:
    required = ["id", "command"]
    for field in required:
        if field not in payload or not str(payload[field]).strip():
            raise ValueError(f"Missing required field: {field}")

    job_id = str(payload["id"]).strip()
    if job_exists(conn, job_id):
        raise ValueError(f"Job with id '{job_id}' already exists")

    command = str(payload["command"]).strip()
    max_retries = payload.get("max_retries")
    run_at = payload.get("run_at")
    created = utcnow()
    next_run_at = None

    # Normalize run_at
    if run_at:
        parsed = parse_iso8601(run_at)
        if not parsed:
            raise ValueError("Invalid run_at format. Use ISO8601 UTC, e.g. 2025-11-04T10:30:00Z")
        # store as Z
        run_at = parsed.replace(microsecond=0).isoformat() + "Z"
        next_run_at = run_at

    with conn:
        conn.execute(
            """
            INSERT INTO jobs(id, command, state, attempts, max_retries, created_at, updated_at, run_at, next_run_at)
            VALUES (?, ?, 'pending', 0, ?, ?, ?, ?, ?);
            """,
            (job_id, command, max_retries, created, created, run_at, next_run_at),
        )


def list_jobs(conn: sqlite3.Connection, state: Optional[str]) -> List[sqlite3.Row]:
    if state:
        cur = conn.execute("SELECT * FROM jobs WHERE state = ? ORDER BY created_at;", (state,))
    else:
        cur = conn.execute("SELECT * FROM jobs ORDER BY created_at;")
    return cur.fetchall()


def print_jobs(rows: List[sqlite3.Row]) -> None:
    if not rows:
        print("No jobs.")
        return
    for r in rows:
        print(
            json.dumps(
                {
                    "id": r["id"],
                    "command": r["command"],
                    "state": r["state"],
                    "attempts": r["attempts"],
                    "max_retries": r["max_retries"],
                    "created_at": r["created_at"],
                    "updated_at": r["updated_at"],
                    "run_at": r["run_at"],
                    "next_run_at": r["next_run_at"],
                    "last_error": r["last_error"],
                },
                ensure_ascii=False,
            )
        )


def acquire_next_job(conn: sqlite3.Connection) -> Optional[sqlite3.Row]:
    now = utcnow()
    # Choose a pending job eligible to run now (not scheduled for the future)
    # Order by created_at FIFO
    with conn:
        cur = conn.execute(
            """
            SELECT * FROM jobs
            WHERE state = 'pending'
              AND (next_run_at IS NULL OR next_run_at <= ?)
            ORDER BY created_at
            LIMIT 1
            ;
            """,
            (now,),
        )
        job = cur.fetchone()
        if not job:
            return None
        # Mark as processing
        conn.execute(
            "UPDATE jobs SET state = 'processing', updated_at = ? WHERE id = ?;",
            (utcnow(), job["id"]),
        )
        # refetch updated row
        cur = conn.execute("SELECT * FROM jobs WHERE id = ?;", (job["id"],))
        return cur.fetchone()


def run_command(command: str) -> Tuple[int, str, str]:
    # Execute via shell to support simple commands
    proc = subprocess.Popen(
        command,
        shell=True,
        executable="/bin/sh",
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    out, err = proc.communicate()
    return proc.returncode, out or "", err or ""


def handle_retry(conn: sqlite3.Connection, job: sqlite3.Row) -> None:
    cfg = get_config(conn)
    default_max_retries = int(cfg.get("max_retries", "3"))
    backoff_base = int(cfg.get("backoff_base", "2"))

    attempts = int(job["attempts"]) + 1
    max_retries = int(job["max_retries"]) if job["max_retries"] is not None else default_max_retries

    if attempts > max_retries:
        with conn:
            conn.execute(
                "UPDATE jobs SET state = 'dead', attempts = ?, updated_at = ? WHERE id = ?;",
                (attempts, utcnow(), job["id"]),
            )
        return

    delay_seconds = backoff_base ** attempts
    next_time = dt.datetime.utcnow() + dt.timedelta(seconds=delay_seconds)
    next_run_at = next_time.replace(microsecond=0).isoformat() + "Z"
    with conn:
        conn.execute(
            """
            UPDATE jobs
            SET state = 'pending',
                attempts = ?,
                next_run_at = ?,
                updated_at = ?
            WHERE id = ?;
            """,
            (attempts, next_run_at, utcnow(), job["id"]),
        )


def complete_job(conn: sqlite3.Connection, job_id: str) -> None:
    with conn:
        conn.execute(
            "UPDATE jobs SET state = 'completed', updated_at = ? WHERE id = ?;",
            (utcnow(), job_id),
        )


def fail_job(conn: sqlite3.Connection, job_id: str, error: str) -> None:
    with conn:
        conn.execute(
            "UPDATE jobs SET state = 'failed', last_error = ?, updated_at = ? WHERE id = ?;",
            (error[:1000], utcnow(), job_id),
        )


def worker_loop(log_to_file: bool = True) -> None:
    ensure_app_dir()
    if log_to_file:
        sys.stdout = open(LOG_PATH, "a", buffering=1)
        sys.stderr = sys.stdout
    print(f"[{utcnow()}] Worker started (pid={os.getpid()})")
    conn = get_conn()
    init_db(conn)

    stop = False

    def _sigterm(_signum, _frame):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGTERM, _sigterm)
    signal.signal(signal.SIGINT, _sigterm)

    try:
        while not stop:
            job = acquire_next_job(conn)
            if not job:
                time.sleep(0.5)
                continue
            print(f"[{utcnow()}] Processing job {job['id']}: {job['command']}")
            code, out, err = run_command(job["command"])
            if code == 0:
                if out:
                    print(f"[{utcnow()}] Job {job['id']} output:\n{out.strip()}")
                complete_job(conn, job["id"])
                print(f"[{utcnow()}] Job {job['id']} completed")
            else:
                error_msg = f"exit={code} stderr={err.strip()}"
                print(f"[{utcnow()}] Job {job['id']} failed: {error_msg}")
                fail_job(conn, job["id"], error_msg)
                handle_retry(conn, job)
    finally:
        print(f"[{utcnow()}] Worker exiting (pid={os.getpid()})")
        with contextlib.suppress(Exception):
            conn.close()


def start_workers(count: int) -> None:
    if PID_PATH.exists():
        print("Workers already running (pid file exists).")
        return
    procs: List[Process] = []
    for _ in range(max(1, count)):
        # Use non-daemon processes so they continue running after the parent exits
        p = Process(target=worker_loop, kwargs={"log_to_file": True}, daemon=False)
        p.start()
        procs.append(p)
    with open(PID_PATH, "w") as f:
        f.write(",".join(str(p.pid) for p in procs))
    print(f"Started {len(procs)} worker(s). PIDs: {','.join(str(p.pid) for p in procs)}")


def stop_workers() -> None:
    if not PID_PATH.exists():
        print("No running workers.")
        return
    pids_text = PID_PATH.read_text().strip()
    if not pids_text:
        PID_PATH.unlink(missing_ok=True)
        print("No running workers.")
        return
    pids = [int(x) for x in pids_text.split(",") if x.strip().isdigit()]
    for pid in pids:
        with contextlib.suppress(ProcessLookupError):
            os.kill(pid, signal.SIGTERM)
    PID_PATH.unlink(missing_ok=True)
    print("Workers stopped.")


def cmd_enqueue(args: argparse.Namespace) -> None:
    conn = get_conn()
    init_db(conn)
    payload = json.loads(args.job_json)
    enqueue_job(conn, payload)
    print(f"Enqueued job '{payload['id']}'")


def cmd_list(args: argparse.Namespace) -> None:
    conn = get_conn()
    init_db(conn)
    rows = list_jobs(conn, state=args.state)
    print_jobs(rows)


def cmd_dlq_list(_args: argparse.Namespace) -> None:
    conn = get_conn()
    init_db(conn)
    rows = list_jobs(conn, state="dead")
    print_jobs(rows)


def cmd_dlq_retry(args: argparse.Namespace) -> None:
    conn = get_conn()
    init_db(conn)
    job_id = args.job_id
    with conn:
        cur = conn.execute("SELECT * FROM jobs WHERE id = ?;", (job_id,))
        row = cur.fetchone()
        if not row:
            print(f"No such job: {job_id}")
            return
        if row["state"] != "dead":
            print(f"Job {job_id} is not in DLQ (state={row['state']})")
            return
        conn.execute(
            """
            UPDATE jobs SET state='pending', attempts=0, next_run_at=NULL, last_error=NULL, updated_at=?
            WHERE id = ?;
            """,
            (utcnow(), job_id),
        )
    print(f"Retried DLQ job '{job_id}'")


def cmd_worker_start(args: argparse.Namespace) -> None:
    start_workers(args.count)


def cmd_worker_stop(_args: argparse.Namespace) -> None:
    stop_workers()


def cmd_status(_args: argparse.Namespace) -> None:
    conn = get_conn()
    init_db(conn)
    cur = conn.execute(
        """
        SELECT state, COUNT(*) AS cnt FROM jobs GROUP BY state;
        """
    )
    counts = {row["state"]: row["cnt"] for row in cur.fetchall()}
    total = sum(counts.values())
    status = {
        "total": total,
        "pending": counts.get("pending", 0),
        "processing": counts.get("processing", 0),
        "completed": counts.get("completed", 0),
        "failed": counts.get("failed", 0),
        "dead": counts.get("dead", 0),
        "workers_running": PID_PATH.exists(),
    }
    print(json.dumps(status, ensure_ascii=False))


def cmd_config_set(args: argparse.Namespace) -> None:
    conn = get_conn()
    init_db(conn)
    key = args.key.replace("_", "-")
    value = str(args.value)
    if key not in {"max-retries", "backoff-base"}:
        print("Allowed keys: max-retries, backoff-base")
        return
    normalized_key = key.replace("-", "_")
    set_config(conn, normalized_key, value)
    print(f"Config set {normalized_key}={value}")


def cmd_config_get(_args: argparse.Namespace) -> None:
    conn = get_conn()
    init_db(conn)
    cfg = get_config(conn)
    # Print as simple json
    print(json.dumps(cfg, ensure_ascii=False))


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="queuectl", description="Local job queue CLI")
    sub = p.add_subparsers(dest="command", required=True)

    # enqueue
    sp = sub.add_parser("enqueue", help="Enqueue a new job from JSON")
    sp.add_argument("job_json", help="Job JSON: {\"id\":\"job1\",\"command\":\"echo hi\",\"max_retries\":3,\"run_at\":\"...Z\"}")
    sp.set_defaults(func=cmd_enqueue)

    # list
    sp = sub.add_parser("list", help="List jobs")
    sp.add_argument("--state", choices=["pending", "processing", "completed", "failed", "dead"], help="Filter by state")
    sp.set_defaults(func=cmd_list)

    # worker
    sp = sub.add_parser("worker", help="Manage workers")
    subw = sp.add_subparsers(dest="worker_cmd", required=True)
    sp_start = subw.add_parser("start", help="Start background workers")
    sp_start.add_argument("--count", type=int, default=1, help="Number of workers to start")
    sp_start.set_defaults(func=cmd_worker_start)
    sp_stop = subw.add_parser("stop", help="Stop workers")
    sp_stop.set_defaults(func=cmd_worker_stop)

    # status
    sp = sub.add_parser("status", help="Show queue status")
    sp.set_defaults(func=cmd_status)

    # dlq
    sp = sub.add_parser("dlq", help="Dead-letter queue operations")
    subq = sp.add_subparsers(dest="dlq_cmd", required=True)
    sp_dlist = subq.add_parser("list", help="List dead-letter jobs")
    sp_dlist.set_defaults(func=cmd_dlq_list)
    sp_dretry = subq.add_parser("retry", help="Retry a dead-letter job")
    sp_dretry.add_argument("job_id", help="Job id to retry")
    sp_dretry.set_defaults(func=cmd_dlq_retry)

    # config
    sp = sub.add_parser("config", help="Configuration")
    subc = sp.add_subparsers(dest="cfg_cmd", required=True)
    sp_set = subc.add_parser("set", help="Set configuration key")
    sp_set.add_argument("key", help="Key (max-retries | backoff-base)")
    sp_set.add_argument("value", help="Value")
    sp_set.set_defaults(func=cmd_config_set)
    sp_get = subc.add_parser("get", help="Get configuration")
    sp_get.set_defaults(func=cmd_config_get)

    return p


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        args.func(args)
        return 0
    except KeyboardInterrupt:
        return 130
    except BrokenPipeError:
        # allow piping to tools like head
        return 0
    except Exception as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())


