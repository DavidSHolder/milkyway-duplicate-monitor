"""Single-PC summary. Only fixed labels and numbers go into the shareable text."""
import sqlite3
from collections import Counter, defaultdict, deque
from contextlib import closing
from dataclasses import dataclass, field
from pathlib import Path
from .constants import REVIEWED_FIXED_SEED_LUA

LABELS = {name for name, _ in REVIEWED_FIXED_SEED_LUA.values()}

@dataclass
class Counts:
    inputs: Counter = field(default_factory=Counter)
    starts: int = 0
    last50: int = 0
    last500: int = 0
    prior: int = 0

    @property
    def wus(self):
        return sum(self.inputs.values())

    @property
    def repeats(self):
        return self.wus - len(self.inputs)

    @property
    def rate(self):
        return f"{self.repeats/self.wus:.2%}" if self.wus else "n/a"

def overview(path):
    uri = Path(path).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=2)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        if db.execute("SELECT count(*) FROM hosts").fetchone()[0] > 1:
            raise ValueError("Open one computer's monitor database at a time.")
        sessions = db.execute("""SELECT started_ts,ended_ts,poll_interval_sec,polls_total,xml_errors
            FROM watch_sessions WHERE mode='watch' ORDER BY ended_ts""").fetchall()
        tasks = db.execute("""SELECT task_name,wu_name,campaign,effective_key,classification_status,
            original_seed,received_time,outcome FROM tasks ORDER BY received_time,task_name""").fetchall()
        events = db.execute("""SELECT e.task_name,e.event_type FROM event_log_entries e
            WHERE e.event_type='start' OR (e.event_type='finish' AND EXISTS
            (SELECT 1 FROM job_log_entries j WHERE j.task_name=e.task_name
            AND j.host_alias=e.host_alias AND j.exit_status=0 AND abs(j.finish_ts-e.event_ts)<=1))
            ORDER BY e.event_ts,e.within_sec_idx,e.rowid""").fetchall()
    total = Counts()
    families = defaultdict(Counts)
    groups = defaultdict(list)
    arrivals = []
    lookup, seen, counted = {}, set(), set()
    for task, wu, label, key, status, seed, received, outcome in tasks:
        seen.add(wu)
        if status != "classified" or not key:
            continue
        family = label if label in LABELS else "Other"
        lookup[task] = wu, label, family, key
        if wu in counted:
            continue
        counted.add(wu)
        arrivals.append((received, family, bool(groups[key])))
        for c in (total, families[family]):
            c.inputs[key] += 1
        groups[key].append((family, wu, seed, received, outcome))
    history = defaultdict(lambda: deque(maxlen=500))
    prior = defaultdict(set)
    started, finished = set(), set()
    for name, event in events:
        if name not in lookup:
            continue
        wu, label, family, key = lookup[name]
        window = history[label]
        if event == "finish":
            if wu not in finished:
                finished.add(wu)
                window.append(key)
                prior[label].add(key)
        elif wu not in started and wu not in finished:
            started.add(wu)
            hit = key in window
            recent = hit and key in list(window)[-50:]
            for c in (total, families[family]):
                c.starts += 1
                c.last50 += recent
                c.last500 += hit
                c.prior += key in prior[label]
    return dict(total=total, families=dict(sorted(families.items())), sessions=sessions, arrivals=arrivals,
                excluded=len(seen-counted), groups=sorted((g for g in groups.values() if len(g)>1),
                key=len, reverse=True))

def breakdown(data):
    combined = Counts()
    n = 0
    for label,c in data["families"].items():
        if label.startswith("v1.96 "):
            n += 1
            combined.inputs.update(c.inputs)
            combined.starts += c.starts
            combined.last50 += c.last50
            combined.last500 += c.last500
            combined.prior += c.prior
            yield label,c
    if n > 1:
        yield "v1.96 subtotal",combined
    for label,c in data["families"].items():
        if not label.startswith("v1.96 "):
            yield label,c
    yield "Overall",data["total"]

def share(data):
    lines = ["MilkyWay@home | Duplicate workunits | Single PC",
             "Observed WUs with matching simulation inputs, counting each extra copy once.",
             "History matches at recorded starts use earlier successful finishes of the same workload.", ""]
    for label, c in breakdown(data):
        safe = label if label in LABELS or label in ("Overall", "v1.96 subtotal") else "Other"
        lines.append(f"{safe} - {c.repeats:,} repeats / {c.wus:,} classified WUs ({c.rate}). "
                     f"Largest group {max(c.inputs.values(), default=0):,}.")
        lines.append(f"  {c.starts:,} recorded starts | last 50: {c.last50:,} | last 500: {c.last500:,} | all history: {c.prior:,}")
    sessions = data["sessions"]
    hours = sum(max(0, e-s) for s,e,*_ in sessions)/3600
    lines.extend(["", f"Unclassified WUs excluded: {data['excluded']:,}. "
                  f"Watch sessions: {len(sessions)} ({hours:.1f} h). XML errors: {sum(r[4] for r in sessions)}.",
                  "Local observations only. Gaps and missing logs can reduce coverage. No results reused."])
    return "\n".join(lines) + "\n"
