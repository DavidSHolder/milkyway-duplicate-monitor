"""Passive collector supporting one-shot snapshot and foreground watch mode."""

from __future__ import annotations

import hashlib
import json
import os
import platform
import signal
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Optional, Tuple

from .boinc_reader import (
    FileHashCache,
    IncrementalTextTailer,
    get_job_log_path,
    get_stdoutdae_paths,
    parse_job_log_line,
    parse_stdoutdae_lines,
    read_client_state,
)
from .constants import DEFAULT_POLL_INTERVAL_SEC, DEFAULT_XML_RETRIES
from .db import (
    insert_event_log_entries,
    insert_job_log_entries,
    open_db,
    reconcile_task_logs,
    upsert_host,
    upsert_signature,
    upsert_task_observation,
    upsert_watch_session,
)


@dataclass
class PollSummary:
    poll_ts: float
    xml_status: str  # "ok", "unchanged", "missing", "error"
    tasks_seen: int
    classified_seen: int
    unclassified_seen: int
    job_log_added: int
    events_added: int
    xml_retries: int
    error_message: Optional[str] = None


def _make_session_id(host_alias: str, started_ts: float) -> str:
    raw = f"{host_alias}|{started_ts:.6f}|{os.getpid()}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]


class PassiveCollector:
    """Read-only BOINC MilkyWay@home N-Body collector backed by SQLite."""

    def __init__(
        self,
        boinc_dir: Path,
        db_path: Path,
        host_alias: str,
        xml_retries: int = DEFAULT_XML_RETRIES,
        peek_slot_stderr: bool = True,
        include_stdoutdae_old: bool = True,
        history_lookback_hours: float = 72.0,
    ) -> None:
        self.boinc_dir = Path(boinc_dir)
        self.db_path = Path(db_path)
        self.host_alias = host_alias.strip()
        if not self.host_alias:
            raise ValueError("host_alias must be non-empty")
        self.xml_retries = xml_retries
        self.peek_slot_stderr = peek_slot_stderr
        self.include_stdoutdae_old = include_stdoutdae_old
        self.history_lookback_hours = history_lookback_hours

        self.hash_cache = FileHashCache()
        self._last_xml_sig: Optional[Tuple[int, int]] = None
        self._job_log_tailer = IncrementalTextTailer(get_job_log_path(self.boinc_dir))
        old_path, cur_path = get_stdoutdae_paths(self.boinc_dir)
        self._stdout_old_path = old_path
        self._stdout_tailer = IncrementalTextTailer(cur_path)
        self._stdout_old_read = False
        self._stdout_sec_counters: dict = {}
        self._pre_window_job_log_skipped: int = 0

    def poll_once(
        self,
        conn,
        now_ts: Optional[float] = None,
        force_xml: bool = False,
    ) -> PollSummary:
        """Perform one strictly read-only poll and commit changes in one transaction."""
        ts = time.time() if now_ts is None else now_ts

        # 1. Read client_state.xml (skipped if mtime/size unchanged unless force_xml)
        cs_res = read_client_state(
            boinc_dir=self.boinc_dir,
            hash_cache=self.hash_cache,
            last_file_sig=None if force_xml else self._last_xml_sig,
            max_retries=self.xml_retries,
            peek_slot_stderr=self.peek_slot_stderr,
        )
        if cs_res.status in ("ok", "unchanged") and cs_res.file_sig is not None:
            self._last_xml_sig = cs_res.file_sig

        # Determine lookback cutoff so months of ancient pre-monitor logs don't bloat SQLite
        row_host = conn.execute(
            "SELECT first_seen_ts FROM hosts WHERE host_alias = ?",
            (self.host_alias,),
        ).fetchone()
        anchor_ts = min(ts, row_host["first_seen_ts"]) if row_host is not None else ts
        if self.history_lookback_hours >= 0:
            cutoff_ts: Optional[float] = anchor_ts - (self.history_lookback_hours * 3600.0)
        else:
            cutoff_ts = None

        observed_task_names = {t.task_name for t in cs_res.tasks} if cs_res.status == "ok" else set()
        if cutoff_ts is not None:
            for r in conn.execute(
                "SELECT task_name FROM tasks WHERE host_alias = ?", (self.host_alias,)
            ).fetchall():
                observed_task_names.add(r["task_name"])

        # 2. Read new job_log lines
        jl_lines = self._job_log_tailer.read_new_lines()
        jl_entries = []
        for line in jl_lines:
            parsed = parse_job_log_line(line)
            if parsed is not None:
                if (
                    cutoff_ts is not None
                    and parsed["finish_ts"] < cutoff_ts
                    and parsed["task_name"] not in observed_task_names
                ):
                    self._pre_window_job_log_skipped += 1
                    continue
                jl_entries.append(parsed)

        # 3. Read stdoutdae.old (once) + new stdoutdae.txt lines
        ev_entries = []
        if self.include_stdoutdae_old and not self._stdout_old_read:
            self._stdout_old_read = True
            if self._stdout_old_path.is_file():
                try:
                    with open(self._stdout_old_path, "r", encoding="utf-8", errors="replace") as f:
                        old_lines = f.read().splitlines()
                    ev_entries.extend(
                        parse_stdoutdae_lines(old_lines, self.host_alias, sec_counters=self._stdout_sec_counters)
                    )
                except OSError:
                    pass
        sd_lines = self._stdout_tailer.read_new_lines()
        if sd_lines:
            ev_entries.extend(
                parse_stdoutdae_lines(sd_lines, self.host_alias, sec_counters=self._stdout_sec_counters)
            )
        if cutoff_ts is not None and ev_entries:
            ev_entries = [
                e for e in ev_entries
                if e["event_ts"] >= cutoff_ts
                or (e.get("task_name") and e["task_name"] in observed_task_names)
            ]

        classified_seen = 0
        unclassified_seen = 0

        # 4. Commit transactionally
        with conn:
            upsert_host(
                conn,
                self.host_alias,
                platform.system(),
                ts,
                pre_window_job_log_count=self._pre_window_job_log_skipped,
            )

            if cs_res.status == "ok":
                for task in cs_res.tasks:
                    ident = task.identity
                    if ident.classification_status == "classified":
                        classified_seen += 1
                        assert ident.exact_key is not None and ident.exact_canonical_json is not None
                        assert ident.effective_key is not None and ident.effective_canonical_json is not None
                        inputs_json = json.dumps(
                            [[k, v] for k, v in ident.inputs_canonical],
                            separators=(",", ":"),
                            ensure_ascii=True,
                        )
                        upsert_signature(
                            conn=conn,
                            signature_key=ident.exact_key,
                            key_kind="exact",
                            app_name=task.app_name or "",
                            version_num=str(task.version_num or ""),
                            campaign=ident.campaign,
                            canonical_json=ident.exact_canonical_json,
                            args_json=json.dumps(list(ident.args), ensure_ascii=True),
                            inputs_json=inputs_json,
                            lua_logical_name=ident.lua_logical_name,
                            lua_sha256=ident.lua_sha256,
                            lua_profile=ident.lua_profile,
                            effective_seed=ident.original_seed,
                            seed_override_applied=False,
                        )
                        upsert_signature(
                            conn=conn,
                            signature_key=ident.effective_key,
                            key_kind="effective",
                            app_name=task.app_name or "",
                            version_num=str(task.version_num or ""),
                            campaign=ident.campaign,
                            canonical_json=ident.effective_canonical_json,
                            args_json=json.dumps(list(ident.effective_args), ensure_ascii=True),
                            inputs_json=inputs_json,
                            lua_logical_name=ident.lua_logical_name,
                            lua_sha256=ident.lua_sha256,
                            lua_profile=ident.lua_profile,
                            effective_seed=ident.effective_seed,
                            seed_override_applied=ident.seed_override_applied,
                        )
                    else:
                        unclassified_seen += 1

                    # Determine finish metadata if client_state already reports terminal state
                    fin_ts = ts if task.outcome in ("success", "error", "aborted") else None
                    fin_src = "client_state" if fin_ts is not None else None

                    rec = {
                        "host_alias": self.host_alias,
                        "task_name": task.task_name,
                        "project_key": task.project_key,
                        "wu_name": task.wu_name,
                        "app_name": task.app_name,
                        "version_num": task.version_num,
                        "plan_class": task.plan_class,
                        "platform": task.platform,
                        "campaign": ident.campaign,
                        "exec_file_name": task.exec_file_name,
                        "exec_sha256": task.exec_sha256,
                        "build_tag": task.build_tag,
                        "command_line_raw": task.command_line_raw,
                        "args_json": json.dumps(list(ident.args), ensure_ascii=True),
                        "original_seed": ident.original_seed,
                        "effective_seed": ident.effective_seed,
                        "seed_override_applied": 1 if ident.seed_override_applied else 0,
                        "lua_logical_name": ident.lua_logical_name,
                        "lua_physical_name": ident.lua_physical_name,
                        "lua_sha256": ident.lua_sha256,
                        "lua_profile": ident.lua_profile,
                        "input_files_json": json.dumps(
                            [r.to_dict() for r in task.input_files], ensure_ascii=True
                        ),
                        "classification_status": ident.classification_status,
                        "classification_reason": ident.classification_reason,
                        "exact_key": ident.exact_key,
                        "effective_key": ident.effective_key,
                        "rsc_fpops_est": task.rsc_fpops_est,
                        "received_time": task.received_time,
                        "report_deadline": task.report_deadline,
                        "first_seen_ts": ts,
                        "last_seen_ts": ts,
                        "seen_count": 1,
                        "first_start_ts": None,
                        "first_start_source": None,
                        "first_start_seq": None,
                        "start_window_lo": None,
                        "start_window_hi": None,
                        "last_result_state": task.result_state,
                        "last_active_state": task.active_state,
                        "last_fraction_done": task.fraction_done,
                        "finish_ts": fin_ts,
                        "finish_source": fin_src,
                        "finish_seq": None,
                        "exit_status": task.exit_status,
                        "outcome": task.outcome,
                        "cpu_time_sec": task.cpu_time_sec,
                        "elapsed_time_sec": task.elapsed_time_sec,
                        "slot_num": task.slot_num,
                    }
                    upsert_task_observation(conn, rec, increment_seen=True)

            jl_added = insert_job_log_entries(conn, self.host_alias, jl_entries, ts)
            ev_added = insert_event_log_entries(conn, self.host_alias, ev_entries)

            if cs_res.status == "ok" or jl_added > 0 or ev_added > 0:
                reconcile_task_logs(conn, self.host_alias)

        return PollSummary(
            poll_ts=ts,
            xml_status=cs_res.status,
            tasks_seen=len(cs_res.tasks),
            classified_seen=classified_seen,
            unclassified_seen=unclassified_seen,
            job_log_added=jl_added,
            events_added=ev_added,
            xml_retries=cs_res.retries_used,
            error_message=cs_res.error_message,
        )

    def run_snapshot(self, now_ts: Optional[float] = None) -> PollSummary:
        """Run a single passive snapshot and record a snapshot session."""
        started = time.time() if now_ts is None else now_ts
        session_id = _make_session_id(self.host_alias, started)
        conn = open_db(self.db_path)
        try:
            summary = self.poll_once(conn, now_ts=started, force_xml=True)
            ended = time.time() if now_ts is None else now_ts
            with conn:
                upsert_watch_session(
                    conn,
                    {
                        "session_id": session_id,
                        "host_alias": self.host_alias,
                        "mode": "snapshot",
                        "started_ts": started,
                        "ended_ts": max(started, ended),
                        "poll_interval_sec": None,
                        "polls_total": 1,
                        "xml_reads": 1 if summary.xml_status == "ok" else 0,
                        "xml_skipped_unchanged": 0,
                        "xml_retries": summary.xml_retries,
                        "xml_errors": 1 if summary.xml_status in ("error", "missing") else 0,
                        "tasks_seen_total": summary.tasks_seen,
                    },
                )
            return summary
        finally:
            conn.close()

    def run_watch(
        self,
        interval_sec: float = DEFAULT_POLL_INTERVAL_SEC,
        max_polls: Optional[int] = None,
        duration_sec: Optional[float] = None,
        on_poll: Optional[Callable[[int, PollSummary], None]] = None,
        quiet: bool = False,
        stop_event=None,
    ) -> dict:
        """Run explicit foreground watch mode until interrupted (Ctrl+C) or limit reached."""
        if interval_sec < 1.0:
            raise ValueError("interval_sec must be >= 1.0 to stay lightweight")

        started = time.time()
        session_id = _make_session_id(self.host_alias, started)
        stop_requested = False

        def _handle_stop(signum, frame):  # pragma: no cover - signal path
            nonlocal stop_requested
            stop_requested = True

        prev_sigint = signal.getsignal(signal.SIGINT)
        prev_sigterm = signal.getsignal(signal.SIGTERM) if hasattr(signal, "SIGTERM") else None
        try:
            signal.signal(signal.SIGINT, _handle_stop)
            if hasattr(signal, "SIGTERM"):
                signal.signal(signal.SIGTERM, _handle_stop)
        except ValueError:
            # Non-main thread (e.g., unit test) cannot install signals
            prev_sigint = None
            prev_sigterm = None

        stats = {
            "session_id": session_id,
            "host_alias": self.host_alias,
            "mode": "watch",
            "started_ts": started,
            "ended_ts": started,
            "poll_interval_sec": interval_sec,
            "polls_total": 0,
            "xml_reads": 0,
            "xml_skipped_unchanged": 0,
            "xml_retries": 0,
            "xml_errors": 0,
            "tasks_seen_total": 0,
        }

        conn = open_db(self.db_path)
        try:
            poll_num = 0
            while not stop_requested and not (stop_event and stop_event.is_set()):
                poll_num += 1
                summary = self.poll_once(conn, force_xml=(poll_num == 1))
                now = time.time()
                stats["polls_total"] = poll_num
                stats["ended_ts"] = now
                stats["xml_retries"] += summary.xml_retries
                if summary.xml_status == "ok":
                    stats["xml_reads"] += 1
                    stats["tasks_seen_total"] += summary.tasks_seen
                elif summary.xml_status == "unchanged":
                    stats["xml_skipped_unchanged"] += 1
                else:
                    stats["xml_errors"] += 1

                with conn:
                    upsert_watch_session(conn, stats)

                if on_poll is not None:
                    on_poll(poll_num, summary)
                elif not quiet:
                    stamp = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(summary.poll_ts))
                    if summary.xml_status == "ok":
                        print(
                            f"[{stamp}] poll #{poll_num}: xml=READ "
                            f"tasks={summary.tasks_seen} (classified={summary.classified_seen}, "
                            f"unclassified={summary.unclassified_seen}) "
                            f"+joblog={summary.job_log_added} +events={summary.events_added}",
                            flush=True,
                        )
                    elif summary.xml_status == "unchanged":
                        if summary.job_log_added or summary.events_added or poll_num % 6 == 0:
                            print(
                                f"[{stamp}] poll #{poll_num}: xml=unchanged "
                                f"+joblog={summary.job_log_added} +events={summary.events_added}",
                                flush=True,
                            )
                    else:
                        print(
                            f"[{stamp}] poll #{poll_num}: xml={summary.xml_status} "
                            f"retries={summary.xml_retries} err={summary.error_message}",
                            file=sys.stderr,
                            flush=True,
                        )

                if max_polls is not None and poll_num >= max_polls:
                    break
                if duration_sec is not None and (time.time() - started) >= duration_sec:
                    break

                # Sleep in short slices so Ctrl+C stops promptly
                sleep_until = time.time() + interval_sec
                while not stop_requested and not (stop_event and stop_event.is_set()) and time.time() < sleep_until:
                    if duration_sec is not None and (time.time() - started) >= duration_sec:
                        stop_requested = True
                        break
                    time.sleep(min(0.25, max(0.0, sleep_until - time.time())))
        finally:
            stats["ended_ts"] = time.time()
            with conn:
                upsert_watch_session(conn, stats)
            conn.close()
            if prev_sigint is not None:
                signal.signal(signal.SIGINT, prev_sigint)
            if prev_sigterm is not None and hasattr(signal, "SIGTERM"):
                signal.signal(signal.SIGTERM, prev_sigterm)

        return stats
