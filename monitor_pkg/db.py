"""SQLite persistence layer with transactional idempotent upserts."""

from __future__ import annotations

import json
import sqlite3
import time
from pathlib import Path
from typing import Any, Dict, Iterable, Optional

from .constants import SCHEMA_VERSION

DDL = """
CREATE TABLE IF NOT EXISTS schema_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS hosts (
    host_alias TEXT PRIMARY KEY,
    platform TEXT,
    first_seen_ts REAL NOT NULL,
    last_seen_ts REAL NOT NULL,
    pre_window_job_log_count INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS input_signatures (
    signature_key TEXT PRIMARY KEY,
    key_kind TEXT NOT NULL,
    app_name TEXT NOT NULL,
    version_num TEXT NOT NULL,
    campaign TEXT NOT NULL,
    canonical_json TEXT NOT NULL,
    args_json TEXT NOT NULL,
    inputs_json TEXT NOT NULL,
    lua_logical_name TEXT,
    lua_sha256 TEXT,
    lua_profile TEXT,
    effective_seed TEXT,
    seed_override_applied INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS tasks (
    host_alias TEXT NOT NULL,
    task_name TEXT NOT NULL,
    project_key TEXT NOT NULL,
    wu_name TEXT NOT NULL,
    app_name TEXT,
    version_num TEXT,
    plan_class TEXT,
    platform TEXT,
    campaign TEXT NOT NULL,
    exec_file_name TEXT,
    exec_sha256 TEXT,
    build_tag TEXT,
    command_line_raw TEXT,
    args_json TEXT,
    original_seed TEXT,
    effective_seed TEXT,
    seed_override_applied INTEGER NOT NULL DEFAULT 0,
    lua_logical_name TEXT,
    lua_physical_name TEXT,
    lua_sha256 TEXT,
    lua_profile TEXT,
    input_files_json TEXT,
    classification_status TEXT NOT NULL,
    classification_reason TEXT,
    exact_key TEXT,
    effective_key TEXT,
    rsc_fpops_est REAL,
    received_time REAL,
    report_deadline REAL,
    first_seen_ts REAL NOT NULL,
    last_seen_ts REAL NOT NULL,
    seen_count INTEGER NOT NULL DEFAULT 1,
    first_start_ts REAL,
    first_start_source TEXT,
    first_start_seq INTEGER,
    start_window_lo REAL,
    start_window_hi REAL,
    last_result_state INTEGER,
    last_active_state INTEGER,
    last_fraction_done REAL,
    finish_ts REAL,
    finish_source TEXT,
    finish_seq INTEGER,
    exit_status INTEGER,
    outcome TEXT NOT NULL DEFAULT 'in_progress',
    cpu_time_sec REAL,
    elapsed_time_sec REAL,
    slot_num INTEGER,
    PRIMARY KEY (host_alias, task_name)
);

CREATE INDEX IF NOT EXISTS idx_tasks_wu ON tasks(project_key, wu_name);
CREATE INDEX IF NOT EXISTS idx_tasks_host_wu ON tasks(host_alias, wu_name);
CREATE INDEX IF NOT EXISTS idx_tasks_exact ON tasks(exact_key);
CREATE INDEX IF NOT EXISTS idx_tasks_effective ON tasks(effective_key);

CREATE TABLE IF NOT EXISTS job_log_entries (
    host_alias TEXT NOT NULL,
    task_name TEXT NOT NULL,
    finish_ts REAL NOT NULL,
    ue REAL,
    cpu_time_sec REAL,
    fpops_est REAL,
    elapsed_time_sec REAL,
    exit_status INTEGER,
    recorded_at_ts REAL NOT NULL,
    PRIMARY KEY (host_alias, task_name, finish_ts)
);

CREATE INDEX IF NOT EXISTS idx_job_log_host_task ON job_log_entries(host_alias, task_name);
CREATE INDEX IF NOT EXISTS idx_job_log_host_ts ON job_log_entries(host_alias, finish_ts);

CREATE TABLE IF NOT EXISTS event_log_entries (
    host_alias TEXT NOT NULL,
    event_uid TEXT NOT NULL,
    event_ts REAL NOT NULL,
    within_sec_idx INTEGER NOT NULL DEFAULT 0,
    event_type TEXT NOT NULL,
    task_name TEXT,
    task_count INTEGER,
    PRIMARY KEY (host_alias, event_uid)
);

CREATE INDEX IF NOT EXISTS idx_event_log_host_task ON event_log_entries(host_alias, task_name);
CREATE INDEX IF NOT EXISTS idx_event_log_host_ts ON event_log_entries(host_alias, event_ts);

CREATE TABLE IF NOT EXISTS watch_sessions (
    session_id TEXT PRIMARY KEY,
    host_alias TEXT NOT NULL,
    mode TEXT NOT NULL,
    started_ts REAL NOT NULL,
    ended_ts REAL NOT NULL,
    poll_interval_sec REAL,
    polls_total INTEGER NOT NULL DEFAULT 0,
    xml_reads INTEGER NOT NULL DEFAULT 0,
    xml_skipped_unchanged INTEGER NOT NULL DEFAULT 0,
    xml_retries INTEGER NOT NULL DEFAULT 0,
    xml_errors INTEGER NOT NULL DEFAULT 0,
    tasks_seen_total INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_sessions_host ON watch_sessions(host_alias, started_ts);

CREATE TABLE IF NOT EXISTS imports_log (
    import_id TEXT PRIMARY KEY,
    imported_at_ts REAL NOT NULL,
    source_path TEXT NOT NULL,
    source_hosts_json TEXT NOT NULL,
    tasks_merged INTEGER NOT NULL DEFAULT 0,
    job_logs_merged INTEGER NOT NULL DEFAULT 0,
    events_merged INTEGER NOT NULL DEFAULT 0,
    sessions_merged INTEGER NOT NULL DEFAULT 0
);
"""

_OUTCOME_RANK = {
    "unknown": 0,
    "queued": 1,
    "in_progress": 2,
    "running": 3,
    "aborted": 4,
    "error": 5,
    "success": 6,
}

_START_SOURCE_RANK = {
    None: 0,
    "client_state_active_inferred": 1,
    "stdoutdae_restart": 2,
    "client_state_transition": 3,
    "stdoutdae_start": 4,
}

_FINISH_SOURCE_RANK = {
    None: 0,
    "client_state": 1,
    "stdoutdae": 2,
    "job_log": 3,
}


def open_db(db_path: Path) -> sqlite3.Connection:
    """Open or initialize the monitor SQLite database."""
    db_path = Path(db_path)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=30.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA foreign_keys=ON;")
    with conn:
        conn.executescript(DDL)
        conn.execute(
            "INSERT OR IGNORE INTO schema_meta(key, value) VALUES (?, ?)",
            ("schema_version", SCHEMA_VERSION),
        )
        conn.execute(
            "INSERT OR IGNORE INTO schema_meta(key, value) VALUES (?, ?)",
            ("created_at_ts", f"{time.time():.3f}"),
        )
    return conn


def upsert_host(
    conn: sqlite3.Connection,
    host_alias: str,
    platform_name: Optional[str],
    seen_ts: float,
    first_seen_ts: Optional[float] = None,
    pre_window_job_log_count: Optional[int] = None,
) -> None:
    fs = seen_ts if first_seen_ts is None else first_seen_ts
    pw = 0 if pre_window_job_log_count is None else pre_window_job_log_count
    conn.execute(
        """
        INSERT INTO hosts(host_alias, platform, first_seen_ts, last_seen_ts, pre_window_job_log_count)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(host_alias) DO UPDATE SET
            platform = COALESCE(excluded.platform, hosts.platform),
            first_seen_ts = MIN(hosts.first_seen_ts, excluded.first_seen_ts),
            last_seen_ts = MAX(hosts.last_seen_ts, excluded.last_seen_ts),
            pre_window_job_log_count = MAX(hosts.pre_window_job_log_count, excluded.pre_window_job_log_count)
        """,
        (host_alias, platform_name, fs, seen_ts, pw),
    )


def upsert_signature(
    conn: sqlite3.Connection,
    signature_key: str,
    key_kind: str,
    app_name: str,
    version_num: str,
    campaign: str,
    canonical_json: str,
    args_json: str,
    inputs_json: str,
    lua_logical_name: Optional[str],
    lua_sha256: Optional[str],
    lua_profile: Optional[str],
    effective_seed: Optional[str],
    seed_override_applied: bool,
) -> None:
    conn.execute(
        """
        INSERT OR IGNORE INTO input_signatures(
            signature_key, key_kind, app_name, version_num, campaign,
            canonical_json, args_json, inputs_json,
            lua_logical_name, lua_sha256, lua_profile,
            effective_seed, seed_override_applied
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            signature_key,
            key_kind,
            app_name,
            version_num,
            campaign,
            canonical_json,
            args_json,
            inputs_json,
            lua_logical_name,
            lua_sha256,
            lua_profile,
            effective_seed,
            1 if seed_override_applied else 0,
        ),
    )


def _pick_better_outcome(old: Optional[str], new: Optional[str]) -> str:
    o = old or "unknown"
    n = new or "unknown"
    if _OUTCOME_RANK.get(n, 0) >= _OUTCOME_RANK.get(o, 0):
        return n
    return o


def _max_opt(a: Optional[float], b: Optional[float]) -> Optional[float]:
    if a is None:
        return b
    if b is None:
        return a
    return max(a, b)


def _min_opt(a: Optional[float], b: Optional[float]) -> Optional[float]:
    if a is None:
        return b
    if b is None:
        return a
    return min(a, b)


def upsert_task_observation(
    conn: sqlite3.Connection,
    record: Dict[str, Any],
    increment_seen: bool = True,
) -> None:
    """Insert or merge a single (host_alias, task_name) observation."""
    host_alias = record["host_alias"]
    task_name = record["task_name"]
    existing = conn.execute(
        "SELECT * FROM tasks WHERE host_alias = ? AND task_name = ?",
        (host_alias, task_name),
    ).fetchone()

    if existing is None:
        cols = [
            "host_alias", "task_name", "project_key", "wu_name",
            "app_name", "version_num", "plan_class", "platform", "campaign",
            "exec_file_name", "exec_sha256", "build_tag",
            "command_line_raw", "args_json", "original_seed", "effective_seed",
            "seed_override_applied", "lua_logical_name", "lua_physical_name",
            "lua_sha256", "lua_profile", "input_files_json",
            "classification_status", "classification_reason",
            "exact_key", "effective_key", "rsc_fpops_est",
            "received_time", "report_deadline",
            "first_seen_ts", "last_seen_ts", "seen_count",
            "first_start_ts", "first_start_source", "first_start_seq",
            "start_window_lo", "start_window_hi",
            "last_result_state", "last_active_state", "last_fraction_done",
            "finish_ts", "finish_source", "finish_seq",
            "exit_status", "outcome", "cpu_time_sec", "elapsed_time_sec",
            "slot_num",
        ]
        vals = [record.get(c) for c in cols]
        placeholders = ",".join("?" for _ in cols)
        conn.execute(
            f"INSERT INTO tasks({','.join(cols)}) VALUES ({placeholders})",
            vals,
        )
        return

    # Merge preserving classification if previously or newly classified
    old_classified = existing["classification_status"] == "classified"
    new_classified = record.get("classification_status") == "classified"
    use_new_class = new_classified or (not old_classified and record.get("classification_status"))

    def pick_class(field: str) -> Any:
        if use_new_class:
            val = record.get(field)
            return val if val is not None else existing[field]
        return existing[field]

    # Merge start timing: prefer higher-rank source; among equal rank, earliest timestamp
    old_ss = existing["first_start_source"]
    new_ss = record.get("first_start_source")
    old_sr = _START_SOURCE_RANK.get(old_ss, 0)
    new_sr = _START_SOURCE_RANK.get(new_ss, 0)
    if new_sr > old_sr:
        first_start_ts = record.get("first_start_ts")
        first_start_source = new_ss
        first_start_seq = record.get("first_start_seq")
        start_window_lo = record.get("start_window_lo")
        start_window_hi = record.get("start_window_hi")
    elif new_sr == old_sr and new_sr > 0:
        old_ts = existing["first_start_ts"]
        new_ts = record.get("first_start_ts")
        if new_ts is not None and (old_ts is None or new_ts < old_ts):
            first_start_ts = new_ts
            first_start_source = new_ss
            first_start_seq = record.get("first_start_seq")
            start_window_lo = record.get("start_window_lo")
            start_window_hi = record.get("start_window_hi")
        else:
            first_start_ts = existing["first_start_ts"]
            first_start_source = existing["first_start_source"]
            first_start_seq = existing["first_start_seq"]
            start_window_lo = existing["start_window_lo"]
            start_window_hi = existing["start_window_hi"]
    else:
        first_start_ts = existing["first_start_ts"]
        first_start_source = existing["first_start_source"]
        first_start_seq = existing["first_start_seq"]
        start_window_lo = existing["start_window_lo"]
        start_window_hi = existing["start_window_hi"]

    # Detect direct queued -> active transition across consecutive live polls
    if (
        first_start_source is None
        and existing["outcome"] == "queued"
        and record.get("outcome") == "running"
        and existing["last_seen_ts"] is not None
        and record.get("last_seen_ts") is not None
        and record["last_seen_ts"] >= existing["last_seen_ts"]
    ):
        first_start_ts = record["last_seen_ts"]
        first_start_source = "client_state_transition"
        first_start_seq = None
        start_window_lo = existing["last_seen_ts"]
        start_window_hi = record["last_seen_ts"]

    # Merge finish timing: prefer higher-rank finish source (job_log > stdoutdae > client_state)
    old_fs = existing["finish_source"]
    new_fs = record.get("finish_source")
    old_fr = _FINISH_SOURCE_RANK.get(old_fs, 0)
    new_fr = _FINISH_SOURCE_RANK.get(new_fs, 0)
    if new_fr > old_fr:
        finish_ts = record.get("finish_ts")
        finish_source = new_fs
        finish_seq = record.get("finish_seq") if record.get("finish_seq") is not None else existing["finish_seq"]
    elif new_fr == old_fr and new_fr > 0:
        finish_ts = _min_opt(existing["finish_ts"], record.get("finish_ts"))
        finish_source = old_fs
        finish_seq = existing["finish_seq"] if existing["finish_seq"] is not None else record.get("finish_seq")
    else:
        finish_ts = existing["finish_ts"]
        finish_source = old_fs
        finish_seq = existing["finish_seq"] if existing["finish_seq"] is not None else record.get("finish_seq")

    # Preserve stdoutdae finish_seq when timestamps match
    if (
        finish_seq is None
        and record.get("finish_seq") is not None
        and finish_ts is not None
        and record.get("finish_ts") is not None
        and abs(finish_ts - record["finish_ts"]) <= 1.5
    ):
        finish_seq = record["finish_seq"]

    outcome = _pick_better_outcome(existing["outcome"], record.get("outcome"))
    # Prefer exit_status from terminal state
    old_es = existing["exit_status"]
    new_es = record.get("exit_status")
    if outcome in ("success", "error", "aborted"):
        if outcome == "success":
            exit_status = 0
        elif new_es is not None and new_es != 0:
            exit_status = new_es
        elif old_es is not None and old_es != 0:
            exit_status = old_es
        else:
            exit_status = new_es if new_es is not None else old_es
    else:
        exit_status = old_es if old_es is not None else new_es

    if increment_seen:
        seen_count = (existing["seen_count"] or 0) + 1
    else:
        seen_count = max(existing["seen_count"] or 1, record.get("seen_count") or 1)

    conn.execute(
        """
        UPDATE tasks SET
            project_key = COALESCE(?, project_key),
            wu_name = COALESCE(?, wu_name),
            app_name = COALESCE(?, app_name),
            version_num = COALESCE(?, version_num),
            plan_class = COALESCE(?, plan_class),
            platform = COALESCE(?, platform),
            campaign = ?,
            exec_file_name = COALESCE(?, exec_file_name),
            exec_sha256 = COALESCE(?, exec_sha256),
            build_tag = COALESCE(?, build_tag),
            command_line_raw = COALESCE(?, command_line_raw),
            args_json = ?,
            original_seed = ?,
            effective_seed = ?,
            seed_override_applied = ?,
            lua_logical_name = ?,
            lua_physical_name = ?,
            lua_sha256 = ?,
            lua_profile = ?,
            input_files_json = ?,
            classification_status = ?,
            classification_reason = ?,
            exact_key = ?,
            effective_key = ?,
            rsc_fpops_est = COALESCE(?, rsc_fpops_est),
            received_time = ?,
            report_deadline = COALESCE(?, report_deadline),
            first_seen_ts = ?,
            last_seen_ts = ?,
            seen_count = ?,
            first_start_ts = ?,
            first_start_source = ?,
            first_start_seq = ?,
            start_window_lo = ?,
            start_window_hi = ?,
            last_result_state = COALESCE(?, last_result_state),
            last_active_state = COALESCE(?, last_active_state),
            last_fraction_done = ?,
            finish_ts = ?,
            finish_source = ?,
            finish_seq = ?,
            exit_status = ?,
            outcome = ?,
            cpu_time_sec = ?,
            elapsed_time_sec = ?,
            slot_num = COALESCE(?, slot_num)
        WHERE host_alias = ? AND task_name = ?
        """,
        (
            record.get("project_key"),
            record.get("wu_name"),
            record.get("app_name"),
            record.get("version_num"),
            record.get("plan_class"),
            record.get("platform"),
            pick_class("campaign"),
            record.get("exec_file_name"),
            record.get("exec_sha256"),
            record.get("build_tag"),
            record.get("command_line_raw"),
            pick_class("args_json"),
            pick_class("original_seed"),
            pick_class("effective_seed"),
            pick_class("seed_override_applied"),
            pick_class("lua_logical_name"),
            pick_class("lua_physical_name"),
            pick_class("lua_sha256"),
            pick_class("lua_profile"),
            pick_class("input_files_json"),
            pick_class("classification_status"),
            pick_class("classification_reason"),
            pick_class("exact_key"),
            pick_class("effective_key"),
            record.get("rsc_fpops_est"),
            _min_opt(existing["received_time"], record.get("received_time")),
            record.get("report_deadline"),
            _min_opt(existing["first_seen_ts"], record.get("first_seen_ts")),
            _max_opt(existing["last_seen_ts"], record.get("last_seen_ts")),
            seen_count,
            first_start_ts,
            first_start_source,
            first_start_seq,
            start_window_lo,
            start_window_hi,
            record.get("last_result_state"),
            record.get("last_active_state"),
            _max_opt(existing["last_fraction_done"], record.get("last_fraction_done")),
            finish_ts,
            finish_source,
            finish_seq,
            exit_status,
            outcome,
            _max_opt(existing["cpu_time_sec"], record.get("cpu_time_sec")),
            _max_opt(existing["elapsed_time_sec"], record.get("elapsed_time_sec")),
            record.get("slot_num"),
            host_alias,
            task_name,
        ),
    )


def insert_job_log_entries(
    conn: sqlite3.Connection,
    host_alias: str,
    entries: Iterable[Dict[str, Any]],
    recorded_at_ts: float,
) -> int:
    """Insert job_log rows idempotently and reconcile matching tasks."""
    inserted = 0
    for entry in entries:
        cur = conn.execute(
            """
            INSERT OR IGNORE INTO job_log_entries(
                host_alias, task_name, finish_ts, ue, cpu_time_sec,
                fpops_est, elapsed_time_sec, exit_status, recorded_at_ts
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                host_alias,
                entry["task_name"],
                entry["finish_ts"],
                entry.get("ue"),
                entry.get("cpu_time_sec"),
                entry.get("fpops_est"),
                entry.get("elapsed_time_sec"),
                entry.get("exit_status"),
                recorded_at_ts,
            ),
        )
        if cur.rowcount > 0:
            inserted += 1

        # Reconcile into tasks table if this task was observed in client_state.xml
        es = entry.get("exit_status")
        outcome = "success" if es == 0 else ("error" if es is not None else "unknown")
        conn.execute(
            """
            UPDATE tasks SET
                finish_ts = CASE
                    WHEN finish_source = 'job_log' AND finish_ts IS NOT NULL
                        THEN MIN(finish_ts, ?)
                    ELSE ?
                END,
                finish_source = 'job_log',
                exit_status = ?,
                outcome = CASE
                    WHEN outcome = 'success' THEN 'success'
                    ELSE ?
                END,
                cpu_time_sec = CASE
                    WHEN cpu_time_sec IS NULL THEN ?
                    WHEN ? IS NULL THEN cpu_time_sec
                    ELSE MAX(cpu_time_sec, ?)
                END,
                elapsed_time_sec = CASE
                    WHEN elapsed_time_sec IS NULL THEN ?
                    WHEN ? IS NULL THEN elapsed_time_sec
                    ELSE MAX(elapsed_time_sec, ?)
                END
            WHERE host_alias = ? AND task_name = ?
            """,
            (
                entry["finish_ts"],
                entry["finish_ts"],
                es,
                outcome,
                entry.get("cpu_time_sec"),
                entry.get("cpu_time_sec"),
                entry.get("cpu_time_sec"),
                entry.get("elapsed_time_sec"),
                entry.get("elapsed_time_sec"),
                entry.get("elapsed_time_sec"),
                host_alias,
                entry["task_name"],
            ),
        )
    return inserted


def insert_event_log_entries(
    conn: sqlite3.Connection,
    host_alias: str,
    events: Iterable[Dict[str, Any]],
) -> int:
    """Insert stdoutdae events idempotently and reconcile start/finish timing into tasks."""
    inserted = 0
    for ev in events:
        cur = conn.execute(
            """
            INSERT OR IGNORE INTO event_log_entries(
                host_alias, event_uid, event_ts, within_sec_idx,
                event_type, task_name, task_count
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                host_alias,
                ev["event_uid"],
                ev["event_ts"],
                ev.get("within_sec_idx", 0),
                ev["event_type"],
                ev.get("task_name"),
                ev.get("task_count"),
            ),
        )
        if cur.rowcount > 0:
            inserted += 1

        tname = ev.get("task_name")
        if not tname:
            continue

        etype = ev["event_type"]
        ets = ev["event_ts"]
        eseq = ev.get("within_sec_idx", 0)

        if etype == "start":
            row = conn.execute(
                "SELECT first_start_ts, first_start_source, first_start_seq FROM tasks WHERE host_alias=? AND task_name=?",
                (host_alias, tname),
            ).fetchone()
            if row is not None:
                cur_rank = _START_SOURCE_RANK.get(row["first_start_source"], 0)
                if (
                    cur_rank < _START_SOURCE_RANK["stdoutdae_start"]
                    or row["first_start_ts"] is None
                    or ets < row["first_start_ts"]
                    or (ets == row["first_start_ts"] and (row["first_start_seq"] is None or eseq < row["first_start_seq"]))
                ):
                    conn.execute(
                        """
                        UPDATE tasks SET
                            first_start_ts = ?,
                            first_start_source = 'stdoutdae_start',
                            first_start_seq = ?,
                            start_window_lo = NULL,
                            start_window_hi = NULL
                        WHERE host_alias = ? AND task_name = ?
                        """,
                        (ets, eseq, host_alias, tname),
                    )
        elif etype == "finish":
            row = conn.execute(
                "SELECT finish_ts, finish_source, finish_seq FROM tasks WHERE host_alias=? AND task_name=?",
                (host_alias, tname),
            ).fetchone()
            if row is not None:
                if row["finish_source"] == "job_log":
                    # Attach within_sec_idx if timestamps align (within 1.5s)
                    if row["finish_ts"] is not None and abs(row["finish_ts"] - ets) <= 1.5:
                        conn.execute(
                            "UPDATE tasks SET finish_seq = ? WHERE host_alias = ? AND task_name = ?",
                            (eseq, host_alias, tname),
                        )
                elif row["finish_ts"] is None or ets < row["finish_ts"]:
                    conn.execute(
                        """
                        UPDATE tasks SET
                            finish_ts = ?,
                            finish_source = 'stdoutdae',
                            finish_seq = ?
                        WHERE host_alias = ? AND task_name = ?
                        """,
                        (ets, eseq, host_alias, tname),
                    )
        elif etype == "abort":
            conn.execute(
                """
                UPDATE tasks SET
                    outcome = CASE WHEN outcome IN ('success', 'error') THEN outcome ELSE 'aborted' END,
                    finish_ts = COALESCE(finish_ts, ?),
                    finish_source = COALESCE(finish_source, 'stdoutdae')
                WHERE host_alias = ? AND task_name = ?
                """,
                (ets, host_alias, tname),
            )
    return inserted


def upsert_watch_session(conn: sqlite3.Connection, session: Dict[str, Any]) -> None:
    conn.execute(
        """
        INSERT INTO watch_sessions(
            session_id, host_alias, mode, started_ts, ended_ts, poll_interval_sec,
            polls_total, xml_reads, xml_skipped_unchanged, xml_retries, xml_errors,
            tasks_seen_total
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(session_id) DO UPDATE SET
            ended_ts = MAX(watch_sessions.ended_ts, excluded.ended_ts),
            polls_total = MAX(watch_sessions.polls_total, excluded.polls_total),
            xml_reads = MAX(watch_sessions.xml_reads, excluded.xml_reads),
            xml_skipped_unchanged = MAX(watch_sessions.xml_skipped_unchanged, excluded.xml_skipped_unchanged),
            xml_retries = MAX(watch_sessions.xml_retries, excluded.xml_retries),
            xml_errors = MAX(watch_sessions.xml_errors, excluded.xml_errors),
            tasks_seen_total = MAX(watch_sessions.tasks_seen_total, excluded.tasks_seen_total)
        """,
        (
            session["session_id"],
            session["host_alias"],
            session["mode"],
            session["started_ts"],
            session["ended_ts"],
            session.get("poll_interval_sec"),
            session.get("polls_total", 0),
            session.get("xml_reads", 0),
            session.get("xml_skipped_unchanged", 0),
            session.get("xml_retries", 0),
            session.get("xml_errors", 0),
            session.get("tasks_seen_total", 0),
        ),
    )


def reconcile_task_logs(conn: sqlite3.Connection, host_alias: str) -> None:
    """Re-apply stored job_log and event_log facts to tasks for a host.

    Ensures that if a task was first seen in client_state.xml AFTER an earlier
    stdoutdae 'Starting task' line was already ingested (or vice versa), both
    start and finish timestamps and outcomes are properly linked.
    """
    # Link earliest 'start' event to tasks
    start_rows = conn.execute(
        """
        SELECT e.task_name, e.event_ts, e.within_sec_idx
        FROM event_log_entries e
        INNER JOIN tasks t ON t.host_alias = e.host_alias AND t.task_name = e.task_name
        WHERE e.host_alias = ? AND e.event_type = 'start'
        ORDER BY e.event_ts ASC, e.within_sec_idx ASC
        """,
        (host_alias,),
    ).fetchall()
    seen_starts = set()
    for r in start_rows:
        tname = r["task_name"]
        if tname in seen_starts:
            continue
        seen_starts.add(tname)
        conn.execute(
            """
            UPDATE tasks SET
                first_start_ts = ?,
                first_start_source = 'stdoutdae_start',
                first_start_seq = ?,
                start_window_lo = NULL,
                start_window_hi = NULL
            WHERE host_alias = ? AND task_name = ?
              AND (
                  first_start_source IS NULL
                  OR first_start_source != 'stdoutdae_start'
                  OR first_start_ts IS NULL
                  OR ? < first_start_ts
                  OR (? = first_start_ts AND (first_start_seq IS NULL OR ? < first_start_seq))
              )
            """,
            (r["event_ts"], r["within_sec_idx"], host_alias, tname, r["event_ts"], r["event_ts"], r["within_sec_idx"]),
        )

    # Link job_log entries to tasks
    jl_rows = conn.execute(
        """
        SELECT j.task_name, j.finish_ts, j.cpu_time_sec, j.elapsed_time_sec, j.exit_status
        FROM job_log_entries j
        INNER JOIN tasks t ON t.host_alias = j.host_alias AND t.task_name = j.task_name
        WHERE j.host_alias = ?
        ORDER BY j.finish_ts ASC
        """,
        (host_alias,),
    ).fetchall()
    for r in jl_rows:
        es = r["exit_status"]
        outcome = "success" if es == 0 else ("error" if es is not None else "unknown")
        conn.execute(
            """
            UPDATE tasks SET
                finish_ts = CASE
                    WHEN finish_source = 'job_log' AND finish_ts IS NOT NULL
                        THEN MIN(finish_ts, ?)
                    ELSE ?
                END,
                finish_source = 'job_log',
                exit_status = ?,
                outcome = CASE WHEN outcome = 'success' THEN 'success' ELSE ? END,
                cpu_time_sec = CASE
                    WHEN cpu_time_sec IS NULL THEN ?
                    WHEN ? IS NULL THEN cpu_time_sec
                    ELSE MAX(cpu_time_sec, ?)
                END,
                elapsed_time_sec = CASE
                    WHEN elapsed_time_sec IS NULL THEN ?
                    WHEN ? IS NULL THEN elapsed_time_sec
                    ELSE MAX(elapsed_time_sec, ?)
                END
            WHERE host_alias = ? AND task_name = ?
            """,
            (
                r["finish_ts"], r["finish_ts"], es, outcome,
                r["cpu_time_sec"], r["cpu_time_sec"], r["cpu_time_sec"],
                r["elapsed_time_sec"], r["elapsed_time_sec"], r["elapsed_time_sec"],
                host_alias, r["task_name"],
            ),
        )

    # Link stdoutdae finish_seq to tasks (for exact same-second ordering)
    fin_rows = conn.execute(
        """
        SELECT e.task_name, e.event_ts, e.within_sec_idx
        FROM event_log_entries e
        INNER JOIN tasks t ON t.host_alias = e.host_alias AND t.task_name = e.task_name
        WHERE e.host_alias = ? AND e.event_type = 'finish'
        ORDER BY e.event_ts ASC, e.within_sec_idx ASC
        """,
        (host_alias,),
    ).fetchall()
    for r in fin_rows:
        tname = r["task_name"]
        row = conn.execute(
            "SELECT finish_ts, finish_source, finish_seq FROM tasks WHERE host_alias=? AND task_name=?",
            (host_alias, tname),
        ).fetchone()
        if row is None:
            continue
        if row["finish_source"] == "job_log":
            if row["finish_ts"] is not None and abs(row["finish_ts"] - r["event_ts"]) <= 1.5 and row["finish_seq"] is None:
                conn.execute(
                    "UPDATE tasks SET finish_seq = ? WHERE host_alias = ? AND task_name = ?",
                    (r["within_sec_idx"], host_alias, tname),
                )
        elif row["finish_ts"] is None or r["event_ts"] < row["finish_ts"]:
            conn.execute(
                """
                UPDATE tasks SET
                    finish_ts = ?,
                    finish_source = 'stdoutdae',
                    finish_seq = ?
                WHERE host_alias = ? AND task_name = ?
                """,
                (r["event_ts"], r["within_sec_idx"], host_alias, tname),
            )
