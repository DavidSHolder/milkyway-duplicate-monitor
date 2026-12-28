"""Multi-machine SQLite database importer with idempotent deduplication."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path
from typing import List, Optional

from .db import (
    open_db,
    reconcile_task_logs,
    upsert_host,
    upsert_signature,
    upsert_task_observation,
    upsert_watch_session,
)


@dataclass
class ImportResult:
    source_path: str
    source_hosts: List[str]
    tasks_merged: int
    signatures_merged: int
    job_logs_merged: int
    events_merged: int
    sessions_merged: int


def _open_readonly(path: Path) -> sqlite3.Connection:
    resolved = path.resolve()
    try:
        uri = f"{resolved.as_uri()}?mode=ro"
        conn = sqlite3.connect(uri, uri=True, timeout=30.0)
    except sqlite3.Error:
        conn = sqlite3.connect(str(resolved), timeout=30.0)
    conn.row_factory = sqlite3.Row
    return conn


def import_database(
    target_db_path: Path,
    source_db_path: Path,
    host_alias_override: Optional[str] = None,
) -> ImportResult:
    """Merge a separately collected SQLite database into target_db_path idempotently.

    Running this repeatedly on the same source database is safe and produces
    identical deduplicated rows and counts.
    """
    src_path = Path(source_db_path)
    tgt_path = Path(target_db_path)
    if not src_path.is_file():
        raise FileNotFoundError(f"Source database not found: {src_path}")
    if src_path.resolve() == tgt_path.resolve():
        raise ValueError("Source and target databases must be different files")

    src = _open_readonly(src_path)
    tgt = open_db(tgt_path)
    try:
        # Validate source schema
        tables = {
            r[0]
            for r in src.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        required = {"hosts", "tasks", "input_signatures", "job_log_entries", "event_log_entries", "watch_sessions"}
        missing = required - tables
        if missing:
            raise ValueError(f"Source DB {src_path} is missing expected tables: {sorted(missing)}")

        src_hosts_rows = src.execute("SELECT * FROM hosts").fetchall()
        if host_alias_override and len(src_hosts_rows) > 1:
            raise ValueError(
                "--host-override can only be used when importing a single-host database"
            )

        def map_host(h: str) -> str:
            return host_alias_override.strip() if host_alias_override else h

        source_hosts: List[str] = []
        tasks_merged = 0
        sigs_merged = 0
        jl_merged = 0
        ev_merged = 0
        sess_merged = 0

        with tgt:
            for row in src_hosts_rows:
                h_alias = map_host(row["host_alias"])
                source_hosts.append(h_alias)
                upsert_host(
                    tgt,
                    host_alias=h_alias,
                    platform_name=row["platform"],
                    seen_ts=row["last_seen_ts"],
                    first_seen_ts=row["first_seen_ts"],
                    pre_window_job_log_count=row["pre_window_job_log_count"] if "pre_window_job_log_count" in row.keys() else 0,
                )

            for row in src.execute("SELECT * FROM input_signatures").fetchall():
                upsert_signature(
                    tgt,
                    signature_key=row["signature_key"],
                    key_kind=row["key_kind"],
                    app_name=row["app_name"],
                    version_num=row["version_num"],
                    campaign=row["campaign"],
                    canonical_json=row["canonical_json"],
                    args_json=row["args_json"],
                    inputs_json=row["inputs_json"],
                    lua_logical_name=row["lua_logical_name"],
                    lua_sha256=row["lua_sha256"],
                    lua_profile=row["lua_profile"],
                    effective_seed=row["effective_seed"],
                    seed_override_applied=bool(row["seed_override_applied"]),
                )
                sigs_merged += 1

            for row in src.execute("SELECT * FROM tasks").fetchall():
                rec = dict(row)
                rec["host_alias"] = map_host(rec["host_alias"])
                if rec["host_alias"] not in source_hosts:
                    source_hosts.append(rec["host_alias"])
                upsert_task_observation(tgt, rec, increment_seen=False)
                tasks_merged += 1

            for row in src.execute("SELECT * FROM job_log_entries").fetchall():
                h_alias = map_host(row["host_alias"])
                cur = tgt.execute(
                    """
                    INSERT OR IGNORE INTO job_log_entries(
                        host_alias, task_name, finish_ts, ue, cpu_time_sec,
                        fpops_est, elapsed_time_sec, exit_status, recorded_at_ts
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        h_alias,
                        row["task_name"],
                        row["finish_ts"],
                        row["ue"],
                        row["cpu_time_sec"],
                        row["fpops_est"],
                        row["elapsed_time_sec"],
                        row["exit_status"],
                        row["recorded_at_ts"],
                    ),
                )
                if cur.rowcount > 0:
                    jl_merged += 1

            for row in src.execute("SELECT * FROM event_log_entries").fetchall():
                h_alias = map_host(row["host_alias"])
                euid = row["event_uid"]
                if host_alias_override:
                    euid = hashlib.sha256(f"{h_alias}|{euid}".encode("utf-8")).hexdigest()[:32]
                cur = tgt.execute(
                    """
                    INSERT OR IGNORE INTO event_log_entries(
                        host_alias, event_uid, event_ts, within_sec_idx,
                        event_type, task_name, task_count
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        h_alias,
                        euid,
                        row["event_ts"],
                        row["within_sec_idx"],
                        row["event_type"],
                        row["task_name"],
                        row["task_count"],
                    ),
                )
                if cur.rowcount > 0:
                    ev_merged += 1

            for row in src.execute("SELECT * FROM watch_sessions").fetchall():
                sdict = dict(row)
                sdict["host_alias"] = map_host(sdict["host_alias"])
                if host_alias_override:
                    sdict["session_id"] = hashlib.sha256(
                        f"{sdict['host_alias']}|{sdict['session_id']}".encode("utf-8")
                    ).hexdigest()[:24]
                upsert_watch_session(tgt, sdict)
                sess_merged += 1

            for h_alias in sorted(set(source_hosts)):
                reconcile_task_logs(tgt, h_alias)

            now_ts = time.time()
            import_id = hashlib.sha256(
                f"{src_path.resolve()}|{now_ts:.6f}|{tasks_merged}".encode("utf-8")
            ).hexdigest()[:24]
            tgt.execute(
                """
                INSERT INTO imports_log(
                    import_id, imported_at_ts, source_path, source_hosts_json,
                    tasks_merged, job_logs_merged, events_merged, sessions_merged
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    import_id,
                    now_ts,
                    str(src_path),
                    json.dumps(sorted(set(source_hosts))),
                    tasks_merged,
                    jl_merged,
                    ev_merged,
                    sess_merged,
                ),
            )

        return ImportResult(
            source_path=str(src_path),
            source_hosts=sorted(set(source_hosts)),
            tasks_merged=tasks_merged,
            signatures_merged=sigs_merged,
            job_logs_merged=jl_merged,
            events_merged=ev_merged,
            sessions_merged=sess_merged,
        )
    finally:
        src.close()
        tgt.close()
