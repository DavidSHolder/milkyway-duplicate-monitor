"""Strictly read-only BOINC data reader (client_state.xml, job_log, stdoutdae, inputs)."""

from __future__ import annotations

import datetime
import hashlib
import os
import platform
import re
import time
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from .constants import (
    DEFAULT_XML_RETRIES,
    MILKYWAY_JOB_LOG_NAME,
    MILKYWAY_MASTER_URL_SUBSTR,
    MILKYWAY_NBODY_APP_PREFIX,
    MILKYWAY_PROJECT_DIR_NAME,
    PROCESS_EXECUTING,
    PROCESS_SUSPENDED,
    RESULT_ABORTED,
    RESULT_COMPUTE_ERROR,
    RESULT_FILES_DOWNLOADED,
    RESULT_FILES_DOWNLOADING,
    RESULT_FILES_UPLOADED,
    RESULT_FILES_UPLOADING,
    RESULT_NEW,
    RESULT_UPLOAD_FAILED,
)
from .identity import (
    IdentityResult,
    InputFileRecord,
    compute_identities,
    normalize_project_key,
)

_MONTH_MAP = {
    "jan": 1, "feb": 2, "mar": 3, "apr": 4,
    "may": 5, "jun": 6, "jul": 7, "aug": 8,
    "sep": 9, "oct": 10, "nov": 11, "dec": 12,
}

_STDOUTDAE_LINE_RE = re.compile(
    r"^(\d{2})-([A-Za-z]{3})-(\d{4})\s+(\d{2}):(\d{2}):(\d{2})\s+\[([^\]]+)\]\s+(.*)$"
)
_RE_STARTING = re.compile(r"^Starting task\s+(\S+)")
_RE_RESTARTING = re.compile(r"^Restarting task\s+(\S+)")
_RE_FINISHED = re.compile(r"^Computation for task\s+(\S+)\s+finished\b")
_RE_ABORTING = re.compile(r"^Aborting task\s+(\S+)")
_RE_TASK_EXITED = re.compile(r"^Task\s+(\S+)\s+exited with\b")
_RE_SCHED_GOT = re.compile(r"^Scheduler request completed:\s+got\s+(\d+)\s+new tasks?\b")
_RE_NBODY_BUILD = re.compile(r"^\[nbody_build\]\s+(.+)$")


def detect_default_boinc_dir() -> Path:
    """Return the platform-appropriate default BOINC data directory."""
    sys_name = platform.system().lower()
    if sys_name == "windows":
        return Path(r"C:\ProgramData\BOINC")
    for candidate in (
        Path("/var/lib/boinc-client"),
        Path("/var/lib/boinc"),
        Path.home() / "BOINC",
        Path("/Library/Application Support/BOINC Data"),
    ):
        if candidate.exists():
            return candidate
    return Path("/var/lib/boinc-client")


def find_milkyway_project_dir(boinc_dir: Path) -> Path:
    """Locate the MilkyWay@home project directory strictly under boinc_dir/projects."""
    projects_dir = boinc_dir / "projects"
    direct = projects_dir / MILKYWAY_PROJECT_DIR_NAME
    if direct.is_dir():
        return direct
    if projects_dir.is_dir():
        target_low = MILKYWAY_PROJECT_DIR_NAME.lower()
        for entry in projects_dir.iterdir():
            if entry.is_dir() and entry.name.lower() == target_low:
                return entry
    return direct


def safe_resolve_inside(base_dir: Path, rel_name: str) -> Optional[Path]:
    """Resolve rel_name strictly inside base_dir; return None if unsafe/escaping."""
    if not rel_name or "\x00" in rel_name:
        return None
    # Reject absolute paths, drive letters, and path separators
    if os.path.isabs(rel_name) or "/" in rel_name or "\\" in rel_name or ":" in rel_name:
        return None
    if rel_name in (".", ".."):
        return None
    try:
        base_resolved = base_dir.resolve()
        candidate = (base_resolved / rel_name).resolve()
        common = os.path.commonpath([str(base_resolved), str(candidate)])
        if os.path.normcase(common) != os.path.normcase(str(base_resolved)):
            return None
        if os.path.normcase(str(candidate)) == os.path.normcase(str(base_resolved)):
            return None
        return candidate
    except (OSError, ValueError):
        return None


class FileHashCache:
    """In-memory SHA-256 cache keyed by (resolved_path, mtime_ns, size)."""

    def __init__(self) -> None:
        self._cache: Dict[str, Tuple[int, int, str]] = {}

    def hash_file(self, path: Path) -> Tuple[Optional[str], Optional[int], str]:
        """Hash a file read-only. Returns (sha256, size_bytes, status)."""
        try:
            st = path.stat()
        except FileNotFoundError:
            return None, None, "missing"
        except OSError:
            return None, None, "read_error"

        if not path.is_file():
            return None, None, "missing"

        key = str(path)
        cached = self._cache.get(key)
        if cached is not None and cached[0] == st.st_mtime_ns and cached[1] == st.st_size:
            return cached[2], st.st_size, "ok"

        h = hashlib.sha256()
        try:
            with open(path, "rb") as f:
                while True:
                    chunk = f.read(131072)
                    if not chunk:
                        break
                    h.update(chunk)
        except FileNotFoundError:
            return None, None, "missing"
        except OSError:
            return None, None, "read_error"

        digest = h.hexdigest()
        self._cache[key] = (st.st_mtime_ns, st.st_size, digest)
        return digest, st.st_size, "ok"


@dataclass
class ParsedTaskSnapshot:
    """Sanitized MilkyWay N-Body task observation extracted from client_state.xml."""

    project_key: str
    task_name: str
    wu_name: str
    app_name: Optional[str]
    version_num: Optional[str]
    plan_class: Optional[str]
    platform: Optional[str]
    exec_file_name: Optional[str]
    exec_sha256: Optional[str]
    build_tag: Optional[str]
    command_line_raw: str
    input_files: List[InputFileRecord]
    identity: IdentityResult
    rsc_fpops_est: Optional[float]
    received_time: Optional[float]
    report_deadline: Optional[float]
    result_state: Optional[int]
    active_state: Optional[int]
    fraction_done: Optional[float]
    exit_status: Optional[int]
    outcome: str
    cpu_time_sec: Optional[float]
    elapsed_time_sec: Optional[float]
    slot_num: Optional[int]


@dataclass
class ClientStateReadResult:
    """Result of one client_state.xml poll attempt."""

    status: str  # "ok", "unchanged", "missing", "error"
    tasks: List[ParsedTaskSnapshot] = field(default_factory=list)
    retries_used: int = 0
    error_message: Optional[str] = None
    file_sig: Optional[Tuple[int, int]] = None


def _opt_float(text: Optional[str]) -> Optional[float]:
    if text is None:
        return None
    s = text.strip()
    if not s:
        return None
    try:
        return float(s)
    except ValueError:
        return None


def _opt_int(text: Optional[str]) -> Optional[int]:
    if text is None:
        return None
    s = text.strip()
    if not s:
        return None
    try:
        return int(s)
    except ValueError:
        return None


def _read_slot_build_tag(boinc_dir: Path, slot_num: Optional[int]) -> Optional[str]:
    """Read-only peek at the first 2 KB of slots/<slot>/stderr.txt for [nbody_build]."""
    if slot_num is None or slot_num < 0:
        return None
    stderr_path = boinc_dir / "slots" / str(slot_num) / "stderr.txt"
    try:
        with open(stderr_path, "r", encoding="utf-8", errors="replace") as f:
            head = f.read(2048)
    except OSError:
        return None
    for line in head.splitlines():
        m = _RE_NBODY_BUILD.match(line.strip())
        if m:
            return m.group(1).strip()
    return None


def _infer_outcome(
    result_state: Optional[int],
    active_state: Optional[int],
    exit_status: Optional[int],
) -> str:
    if result_state in (RESULT_FILES_UPLOADING, RESULT_FILES_UPLOADED):
        if exit_status is None or exit_status == 0:
            return "success"
        return "error"
    if result_state == RESULT_COMPUTE_ERROR:
        return "error"
    if result_state == RESULT_ABORTED:
        return "aborted"
    if result_state == RESULT_UPLOAD_FAILED:
        return "error"
    if active_state is not None:
        if active_state in (PROCESS_EXECUTING, PROCESS_SUSPENDED):
            return "running"
        return "in_progress"
    if result_state in (RESULT_NEW, RESULT_FILES_DOWNLOADING, RESULT_FILES_DOWNLOADED):
        return "queued"
    return "in_progress"


def read_client_state(
    boinc_dir: Path,
    hash_cache: FileHashCache,
    last_file_sig: Optional[Tuple[int, int]] = None,
    max_retries: int = DEFAULT_XML_RETRIES,
    retry_delays: Tuple[float, ...] = (0.1, 0.25, 0.5, 1.0),
    peek_slot_stderr: bool = True,
) -> ClientStateReadResult:
    """Read and parse client_state.xml only if changed, with transient-read retries."""
    cs_path = boinc_dir / "client_state.xml"
    try:
        st = cs_path.stat()
    except FileNotFoundError:
        return ClientStateReadResult(status="missing", error_message=f"Not found: {cs_path}")
    except OSError as exc:
        return ClientStateReadResult(status="error", error_message=str(exc))

    file_sig = (st.st_mtime_ns, st.st_size)
    if last_file_sig is not None and file_sig == last_file_sig:
        return ClientStateReadResult(status="unchanged", file_sig=file_sig)

    root: Optional[ET.Element] = None
    last_err: Optional[str] = None
    retries_used = 0

    for attempt in range(max_retries + 1):
        try:
            with open(cs_path, "rb") as f:
                raw = f.read()
            if not raw.strip():
                raise ET.ParseError("Empty client_state.xml")
            root = ET.fromstring(raw)
            # Re-stat after read so file_sig matches the bytes we actually parsed
            st2 = cs_path.stat()
            file_sig = (st2.st_mtime_ns, st2.st_size)
            break
        except (OSError, ET.ParseError) as exc:
            last_err = f"{type(exc).__name__}: {exc}"
            if attempt < max_retries:
                retries_used += 1
                delay = retry_delays[min(attempt, len(retry_delays) - 1)]
                time.sleep(delay)
            else:
                return ClientStateReadResult(
                    status="error",
                    retries_used=retries_used,
                    error_message=last_err,
                    file_sig=None,
                )

    assert root is not None
    project_dir = find_milkyway_project_dir(boinc_dir)

    # Active tasks map (filtered to MilkyWay project_master_url)
    active_by_result: Dict[str, ET.Element] = {}
    ats = root.find("active_task_set")
    if ats is not None:
        for at in ats.findall("active_task"):
            pmu = (at.findtext("project_master_url") or "").lower()
            if MILKYWAY_MASTER_URL_SUBSTR in pmu:
                rname = (at.findtext("result_name") or "").strip()
                if rname:
                    active_by_result[rname] = at

    # Scope elements by preceding <project> in document order (BOINC client_state.xml layout)
    cur_proj_key: Optional[str] = None
    in_milkyway = False
    app_versions: Dict[Tuple[str, str, str], Tuple[Optional[str], Optional[str]]] = {}
    app_versions_fallback: Dict[Tuple[str, str], Tuple[Optional[str], Optional[str]]] = {}
    workunits: Dict[str, Tuple[str, ET.Element]] = {}
    results: List[Tuple[str, ET.Element]] = []

    for child in root:
        tag = child.tag
        if tag == "project":
            mu = (child.findtext("master_url") or "").strip()
            in_milkyway = MILKYWAY_MASTER_URL_SUBSTR in mu.lower()
            cur_proj_key = normalize_project_key(mu) if in_milkyway else None
            continue
        if not in_milkyway or cur_proj_key is None:
            continue

        if tag == "app_version":
            aname = (child.findtext("app_name") or "").strip()
            vnum = (child.findtext("version_num") or "").strip()
            pclass = (child.findtext("plan_class") or "").strip()
            exec_name: Optional[str] = None
            for fr in child.findall("file_ref"):
                if fr.find("main_program") is not None:
                    exec_name = (fr.findtext("file_name") or "").strip() or None
                    break
            exec_sha: Optional[str] = None
            if exec_name:
                epath = safe_resolve_inside(project_dir, exec_name)
                if epath is not None:
                    exec_sha, _, _ = hash_cache.hash_file(epath)
            app_versions[(aname, vnum, pclass)] = (exec_name, exec_sha)
            app_versions_fallback.setdefault((aname, vnum), (exec_name, exec_sha))
        elif tag == "workunit":
            wname = (child.findtext("name") or "").strip()
            if wname:
                workunits[wname] = (cur_proj_key, child)
        elif tag == "result":
            results.append((cur_proj_key, child))

    parsed_tasks: List[ParsedTaskSnapshot] = []
    # Cache workunit identity computation within this snapshot (in case multiple results share a WU)
    wu_identity_cache: Dict[str, Tuple[List[InputFileRecord], IdentityResult, str, Optional[str], Optional[str], Optional[float]]] = {}

    for proj_key, res_el in results:
        task_name = (res_el.findtext("name") or "").strip()
        wu_name = (res_el.findtext("wu_name") or "").strip()
        if not task_name or not wu_name:
            continue

        wu_entry = workunits.get(wu_name)
        if wu_entry is None:
            # Result without matching workunit entry in client_state; skip if non-nbody
            if "nbody" not in wu_name.lower():
                continue
            app_name: Optional[str] = None
            version_num = (res_el.findtext("version_num") or "").strip() or None
            cmd_raw = ""
            input_records: List[InputFileRecord] = []
            identity = compute_identities(proj_key, app_name, version_num, wu_name, cmd_raw, input_records)
            rsc_fpops_est = None
        else:
            wu_proj_key, wu_el = wu_entry
            app_name = (wu_el.findtext("app_name") or "").strip() or None
            if app_name and not app_name.lower().startswith(MILKYWAY_NBODY_APP_PREFIX):
                # Strictly restrict to MilkyWay N-Body apps
                continue

            if wu_name in wu_identity_cache:
                input_records, identity, cmd_raw, app_name, version_num, rsc_fpops_est = wu_identity_cache[wu_name]
            else:
                version_num = (
                    (wu_el.findtext("version_num") or "").strip()
                    or (res_el.findtext("version_num") or "").strip()
                    or None
                )
                cmd_raw = (wu_el.findtext("command_line") or "").strip()
                rsc_fpops_est = _opt_float(wu_el.findtext("rsc_fpops_est"))

                input_records = []
                for fr in wu_el.findall("file_ref"):
                    fname = (fr.findtext("file_name") or "").strip()
                    oname = (fr.findtext("open_name") or "").strip() or fname
                    if not fname:
                        input_records.append(
                            InputFileRecord(open_name=oname, file_name="", sha256=None, status="missing")
                        )
                        continue
                    resolved = safe_resolve_inside(project_dir, fname)
                    if resolved is None:
                        input_records.append(
                            InputFileRecord(open_name=oname, file_name=fname, sha256=None, status="unsafe_path")
                        )
                        continue
                    sha, sz, fstatus = hash_cache.hash_file(resolved)
                    input_records.append(
                        InputFileRecord(
                            open_name=oname,
                            file_name=fname,
                            sha256=sha,
                            status=fstatus,
                            size_bytes=sz,
                        )
                    )

                identity = compute_identities(
                    project_key=wu_proj_key,
                    app_name=app_name,
                    version_num=version_num,
                    wu_name=wu_name,
                    command_line=cmd_raw,
                    input_files=input_records,
                )
                wu_identity_cache[wu_name] = (
                    input_records,
                    identity,
                    cmd_raw,
                    app_name,
                    version_num,
                    rsc_fpops_est,
                )

        plan_class = (res_el.findtext("plan_class") or "").strip() or None
        plat = (res_el.findtext("platform") or "").strip() or None
        result_state = _opt_int(res_el.findtext("state"))
        exit_status = _opt_int(res_el.findtext("exit_status"))
        received_time = _opt_float(res_el.findtext("received_time"))
        report_deadline = _opt_float(res_el.findtext("report_deadline"))

        final_cpu = _opt_float(res_el.findtext("final_cpu_time"))
        final_elapsed = _opt_float(res_el.findtext("final_elapsed_time"))

        active_el = active_by_result.get(task_name)
        active_state: Optional[int] = None
        fraction_done: Optional[float] = None
        slot_num: Optional[int] = None
        cpu_time = final_cpu if (final_cpu is not None and final_cpu > 0) else None
        elapsed_time = final_elapsed if (final_elapsed is not None and final_elapsed > 0) else None

        if active_el is not None:
            active_state = _opt_int(active_el.findtext("active_task_state"))
            fraction_done = _opt_float(active_el.findtext("checkpoint_fraction_done"))
            slot_num = _opt_int(active_el.findtext("slot"))
            cur_cpu = _opt_float(active_el.findtext("current_cpu_time"))
            chk_elapsed = _opt_float(active_el.findtext("checkpoint_elapsed_time"))
            if cur_cpu is not None and (cpu_time is None or cur_cpu > cpu_time):
                cpu_time = cur_cpu
            if chk_elapsed is not None and (elapsed_time is None or chk_elapsed > elapsed_time):
                elapsed_time = chk_elapsed

        exec_name, exec_sha = app_versions.get(
            (app_name or "", version_num or "", plan_class or ""),
            app_versions_fallback.get((app_name or "", version_num or ""), (None, None)),
        )
        build_tag = _read_slot_build_tag(boinc_dir, slot_num) if (peek_slot_stderr and slot_num is not None) else None

        outcome = _infer_outcome(result_state, active_state, exit_status)
        if outcome not in ("success", "error", "aborted"):
            # Do not treat BOINC's default <exit_status>0</exit_status> on queued/running tasks as terminal
            exit_status = None

        parsed_tasks.append(
            ParsedTaskSnapshot(
                project_key=proj_key,
                task_name=task_name,
                wu_name=wu_name,
                app_name=app_name,
                version_num=version_num,
                plan_class=plan_class,
                platform=plat,
                exec_file_name=exec_name,
                exec_sha256=exec_sha,
                build_tag=build_tag,
                command_line_raw=cmd_raw,
                input_files=input_records,
                identity=identity,
                rsc_fpops_est=rsc_fpops_est,
                received_time=received_time,
                report_deadline=report_deadline,
                result_state=result_state,
                active_state=active_state,
                fraction_done=fraction_done,
                exit_status=exit_status,
                outcome=outcome,
                cpu_time_sec=cpu_time,
                elapsed_time_sec=elapsed_time,
                slot_num=slot_num,
            )
        )

    return ClientStateReadResult(
        status="ok",
        tasks=parsed_tasks,
        retries_used=retries_used,
        file_sig=file_sig,
    )


def parse_job_log_line(line: str) -> Optional[Dict[str, Any]]:
    """Parse one line of BOINC job_log_milkyway.cs.rpi.edu_milkyway.txt."""
    parts = line.strip().split()
    if len(parts) < 3:
        return None
    try:
        finish_ts = float(parts[0])
    except ValueError:
        return None

    kv: Dict[str, str] = {}
    i = 1
    while i + 1 < len(parts):
        kv[parts[i]] = parts[i + 1]
        i += 2

    task_name = kv.get("nm")
    if not task_name:
        return None
    # Restrict strictly to MilkyWay N-Body entries
    if "nbody" not in task_name.lower():
        return None

    return {
        "task_name": task_name,
        "finish_ts": finish_ts,
        "ue": _opt_float(kv.get("ue")),
        "cpu_time_sec": _opt_float(kv.get("ct")),
        "fpops_est": _opt_float(kv.get("fe")),
        "elapsed_time_sec": _opt_float(kv.get("et")),
        "exit_status": _opt_int(kv.get("es")),
    }


def parse_stdoutdae_timestamp(day: str, mon: str, year: str, hh: str, mm: str, ss: str) -> Optional[float]:
    """Parse BOINC stdoutdae local timestamp into Unix epoch seconds (locale-independent)."""
    m_num = _MONTH_MAP.get(mon.lower())
    if m_num is None:
        return None
    try:
        dt = datetime.datetime(
            int(year), m_num, int(day), int(hh), int(mm), int(ss)
        )
        return dt.timestamp()
    except (ValueError, OSError):
        return None


def parse_stdoutdae_lines(
    lines: List[str],
    host_alias: str,
    sec_counters: Optional[Dict[str, int]] = None,
) -> List[Dict[str, Any]]:
    """Parse MilkyWay@home task lifecycle events from BOINC stdoutdae lines.

    If sec_counters is provided, within-second ordering indices persist across
    incremental reads of the same file.
    """
    events: List[Dict[str, Any]] = []
    if sec_counters is None:
        sec_counters = {}

    for line in lines:
        m = _STDOUTDAE_LINE_RE.match(line.strip())
        if not m:
            continue
        day, mon, year, hh, mm, ss, proj_label, msg = m.groups()
        if "milkyway@home" not in proj_label.lower():
            continue

        ts_key = f"{day}-{mon}-{year} {hh}:{mm}:{ss}"
        ets = parse_stdoutdae_timestamp(day, mon, year, hh, mm, ss)
        if ets is None:
            continue

        event_type: Optional[str] = None
        task_name: Optional[str] = None
        task_count: Optional[int] = None

        m2 = _RE_STARTING.match(msg)
        if m2:
            event_type = "start"
            task_name = m2.group(1)
        else:
            m2 = _RE_RESTARTING.match(msg)
            if m2:
                event_type = "restart"
                task_name = m2.group(1)
            else:
                m2 = _RE_FINISHED.match(msg)
                if m2:
                    event_type = "finish"
                    task_name = m2.group(1)
                else:
                    m2 = _RE_ABORTING.match(msg)
                    if m2:
                        event_type = "abort"
                        task_name = m2.group(1)
                    else:
                        m2 = _RE_TASK_EXITED.match(msg)
                        if m2 and "exited with zero status" not in msg.lower():
                            event_type = "error"
                            task_name = m2.group(1)
                        else:
                            m2 = _RE_SCHED_GOT.match(msg)
                            if m2:
                                event_type = "sched_got_tasks"
                                task_count = int(m2.group(1))

        if event_type is None:
            continue
        if task_name is not None and "nbody" not in task_name.lower():
            continue

        idx = sec_counters.get(ts_key, 0)
        sec_counters[ts_key] = idx + 1
        if len(sec_counters) > 64:
            # Keep memory O(1) over multi-week watch sessions
            for old_k in list(sec_counters.keys())[:-8]:
                del sec_counters[old_k]

        uid_src = f"{host_alias}|{ts_key}|{idx}|{event_type}|{task_name or ''}|{task_count or ''}"
        event_uid = hashlib.sha256(uid_src.encode("utf-8")).hexdigest()[:32]
        events.append(
            {
                "event_uid": event_uid,
                "event_ts": ets,
                "within_sec_idx": idx,
                "event_type": event_type,
                "task_name": task_name,
                "task_count": task_count,
            }
        )

    return events


class IncrementalTextTailer:
    """Read-only incremental tailer for append-only BOINC log files.

    Tracks byte offset so watch mode only reads newly appended complete lines.
    Automatically resets to offset 0 if a log rotates or shrinks.
    """

    def __init__(self, path: Path) -> None:
        self.path = path
        self.offset: int = 0
        self.last_sig: Optional[Tuple[int, int]] = None

    def read_new_lines(self) -> List[str]:
        try:
            st = self.path.stat()
        except OSError:
            return []

        sig = (st.st_mtime_ns, st.st_size)
        if self.last_sig is not None and sig == self.last_sig:
            return []

        if st.st_size < self.offset:
            # File rotated or truncated
            self.offset = 0

        try:
            with open(self.path, "rb") as f:
                f.seek(self.offset)
                data = f.read()
        except OSError:
            return []

        if not data:
            self.last_sig = sig
            return []

        # Only consume up to the last complete newline so partial lines are never misparsed
        last_nl = data.rfind(b"\n")
        if last_nl == -1:
            return []

        complete = data[: last_nl + 1]
        self.offset += len(complete)
        self.last_sig = sig
        return complete.decode("utf-8", errors="replace").splitlines()


def get_job_log_path(boinc_dir: Path) -> Path:
    return boinc_dir / MILKYWAY_JOB_LOG_NAME


def get_stdoutdae_paths(boinc_dir: Path) -> Tuple[Path, Path]:
    return (boinc_dir / "stdoutdae.old", boinc_dir / "stdoutdae.txt")
