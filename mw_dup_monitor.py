#!/usr/bin/env python3
"""Standalone passive BOINC MilkyWay@home N-Body duplicate workunit monitor.

Python standard library only. Strictly read-only against BOINC data directories.
Defaults to a single snapshot when invoked without a subcommand.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import socket
import sys
from pathlib import Path
from typing import List, Optional, Sequence, Tuple

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from monitor_pkg import __version__
from monitor_pkg.analyzer import analyze_database
from monitor_pkg.boinc_reader import detect_default_boinc_dir
from monitor_pkg.collector import PassiveCollector
from monitor_pkg.constants import DEFAULT_CACHE_SIZES, DEFAULT_POLL_INTERVAL_SEC, DEFAULT_XML_RETRIES
from monitor_pkg.db import open_db
from monitor_pkg.importer import import_database
from monitor_pkg.reporter import export_csv_reports, format_report_markdown


def _sanitize_alias(raw: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", raw.strip())
    return cleaned.strip("._-") or "host"


def _default_host_alias() -> str:
    return _sanitize_alias(socket.gethostname() or os.environ.get("COMPUTERNAME") or "host")


def _default_db_path(host_alias: str) -> Path:
    return SCRIPT_DIR / "data" / f"{_sanitize_alias(host_alias)}.sqlite"


def _parse_cache_sizes(raw: str) -> Tuple[Optional[int], ...]:
    out: List[Optional[int]] = []
    for tok in raw.split(","):
        s = tok.strip().lower()
        if not s:
            continue
        if s in ("unlimited", "inf", "none", "all"):
            out.append(None)
        else:
            val = int(s)
            if val <= 0:
                raise argparse.ArgumentTypeError(f"Cache size must be positive or 'unlimited', got {tok!r}")
            out.append(val)
    if not out:
        return DEFAULT_CACHE_SIZES
    return tuple(out)


def _cmd_snapshot(args: argparse.Namespace) -> int:
    host_alias = args.host or _default_host_alias()
    boinc_dir = Path(args.boinc_dir) if args.boinc_dir else detect_default_boinc_dir()
    db_path = Path(args.db) if args.db else _default_db_path(host_alias)

    collector = PassiveCollector(
        boinc_dir=boinc_dir,
        db_path=db_path,
        host_alias=host_alias,
        xml_retries=args.xml_retries,
        peek_slot_stderr=not args.no_slot_stderr,
        history_lookback_hours=args.history_lookback_hours,
    )
    summary = collector.run_snapshot()
    print(f"Snapshot complete (host={host_alias}, boinc_dir={boinc_dir}, db={db_path})")
    print(
        f"  xml={summary.xml_status} tasks_seen={summary.tasks_seen} "
        f"(classified={summary.classified_seen}, unclassified={summary.unclassified_seen}) "
        f"job_log_added={summary.job_log_added} events_added={summary.events_added} "
        f"xml_retries={summary.xml_retries}"
    )
    if summary.error_message:
        print(f"  warning: {summary.error_message}", file=sys.stderr)
        return 2 if summary.xml_status in ("error", "missing") else 0
    return 0


def _cmd_watch(args: argparse.Namespace) -> int:
    host_alias = args.host or _default_host_alias()
    boinc_dir = Path(args.boinc_dir) if args.boinc_dir else detect_default_boinc_dir()
    db_path = Path(args.db) if args.db else _default_db_path(host_alias)

    print(f"MilkyWay@home N-Body Passive Duplicate Monitor v{__version__} (READ-ONLY)")
    print(f"  Host alias : {host_alias}")
    print(f"  BOINC dir  : {boinc_dir}")
    print(f"  SQLite DB  : {db_path}")
    print(f"  Interval   : {args.interval:.1f}s (Ctrl+C to stop cleanly)")
    print("", flush=True)

    collector = PassiveCollector(
        boinc_dir=boinc_dir,
        db_path=db_path,
        host_alias=host_alias,
        xml_retries=args.xml_retries,
        peek_slot_stderr=not args.no_slot_stderr,
        history_lookback_hours=args.history_lookback_hours,
    )
    stats = collector.run_watch(
        interval_sec=args.interval,
        max_polls=args.max_polls,
        duration_sec=args.duration,
        quiet=args.quiet,
    )
    print(
        f"\nWatch stopped cleanly: polls={stats['polls_total']} "
        f"xml_reads={stats['xml_reads']} skipped_unchanged={stats['xml_skipped_unchanged']} "
        f"retries={stats['xml_retries']} errors={stats['xml_errors']}",
        flush=True,
    )
    return 0


def _cmd_report(args: argparse.Namespace) -> int:
    db_path = Path(args.db)
    if not db_path.is_file():
        print(f"Error: database file not found: {db_path}", file=sys.stderr)
        return 1

    cache_sizes = _parse_cache_sizes(args.cache_sizes) if args.cache_sizes else DEFAULT_CACHE_SIZES
    report = analyze_database(db_path=db_path, host_filter=args.host, cache_sizes=cache_sizes)
    md = format_report_markdown(report)

    if args.out:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(md, encoding="utf-8")
        print(f"Wrote Markdown report: {out_path}")
    else:
        print(md)

    if args.csv_dir:
        csv_files = export_csv_reports(report, Path(args.csv_dir))
        print(f"Exported {len(csv_files)} CSV files to {Path(args.csv_dir)}:")
        for p in csv_files:
            print(f"  - {p.name}")

    return 0


def _cmd_import(args: argparse.Namespace) -> int:
    target_db = Path(args.db)
    sources = [Path(s) for s in args.source]
    if args.host_override and len(sources) > 1:
        print("Error: --host-override can only be used with a single --source DB.", file=sys.stderr)
        return 1

    for src in sources:
        res = import_database(target_db, src, host_alias_override=args.host_override)
        print(
            f"Imported {res.source_path} -> {target_db}: "
            f"hosts={res.source_hosts} tasks_merged={res.tasks_merged} "
            f"signatures={res.signatures_merged} +job_log={res.job_logs_merged} "
            f"+events={res.events_merged} sessions={res.sessions_merged}"
        )
    return 0


def _cmd_inspect_key(args: argparse.Namespace) -> int:
    db_path = Path(args.db)
    if not db_path.is_file():
        print(f"Error: database file not found: {db_path}", file=sys.stderr)
        return 1
    conn = open_db(db_path)
    try:
        prefix = args.key.strip().lower()
        sigs = conn.execute(
            "SELECT * FROM input_signatures WHERE signature_key LIKE ? ORDER BY key_kind, signature_key",
            (f"{prefix}%",),
        ).fetchall()
        if not sigs:
            print(f"No signature found matching prefix {prefix!r}")
            return 1
        for s in sigs:
            print(f"=== {s['key_kind'].upper()} KEY: {s['signature_key']} ===")
            print(f"  App/Ver : {s['app_name']} v{s['version_num']} | Campaign: {s['campaign']}")
            print(f"  Lua     : {s['lua_logical_name']} (sha256={s['lua_sha256']}, profile={s['lua_profile']})")
            print(f"  Seed    : effective={s['effective_seed']} override_applied={bool(s['seed_override_applied'])}")
            print(f"  Canonical JSON:\n    {s['canonical_json']}")
            col = "exact_key" if s["key_kind"] == "exact" else "effective_key"
            wus = conn.execute(
                f"SELECT host_alias, wu_name, task_name, original_seed, outcome, received_time, first_start_ts, finish_ts "
                f"FROM tasks WHERE {col} = ? ORDER BY received_time, host_alias, wu_name",
                (s["signature_key"],),
            ).fetchall()
            print(f"  Matching task observations ({len(wus)}):")
            for w in wus:
                print(
                    f"    - [{w['host_alias']}] wu={w['wu_name']} task={w['task_name']} "
                    f"orig_seed={w['original_seed']} outcome={w['outcome']}"
                )
        return 0
    finally:
        conn.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="mw_dup_monitor.py",
        description=(
            "Passive, read-only BOINC MilkyWay@home N-Body duplicate workunit monitor. "
            "Defaults to a single 'snapshot' when run without a subcommand."
        ),
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    sub = parser.add_subparsers(dest="command")

    # snapshot
    p_snap = sub.add_parser("snapshot", help="Take a single passive BOINC snapshot (default)")
    p_snap.add_argument("--host", help="Host alias label (default: local hostname)")
    p_snap.add_argument("--boinc-dir", help="BOINC data directory (auto-detected if omitted)")
    p_snap.add_argument("--db", help="SQLite database path (default: data/<host>.sqlite)")
    p_snap.add_argument("--xml-retries", type=int, default=DEFAULT_XML_RETRIES)
    p_snap.add_argument("--no-slot-stderr", action="store_true", help="Do not peek slots/*/stderr.txt for build tag")
    p_snap.add_argument(
        "--history-lookback-hours",
        type=float,
        default=72.0,
        help="Hours of pre-monitoring log history to retain in SQLite (default: 72; negative keeps all)",
    )
    p_snap.set_defaults(func=_cmd_snapshot)

    # watch
    p_watch = sub.add_parser("watch", help="Run explicit foreground passive watch loop")
    p_watch.add_argument("--host", help="Host alias label (default: local hostname)")
    p_watch.add_argument("--boinc-dir", help="BOINC data directory (auto-detected if omitted)")
    p_watch.add_argument("--db", help="SQLite database path (default: data/<host>.sqlite)")
    p_watch.add_argument(
        "--interval",
        type=float,
        default=DEFAULT_POLL_INTERVAL_SEC,
        help=f"Poll interval in seconds (default: {DEFAULT_POLL_INTERVAL_SEC:.0f}, min: 1.0)",
    )
    p_watch.add_argument("--max-polls", type=int, default=None, help="Optional max polls before stopping")
    p_watch.add_argument("--duration", type=float, default=None, help="Optional max duration in seconds")
    p_watch.add_argument("--xml-retries", type=int, default=DEFAULT_XML_RETRIES)
    p_watch.add_argument("--no-slot-stderr", action="store_true", help="Do not peek slots/*/stderr.txt for build tag")
    p_watch.add_argument(
        "--history-lookback-hours",
        type=float,
        default=72.0,
        help="Hours of pre-monitoring log history to retain in SQLite (default: 72; negative keeps all)",
    )
    p_watch.add_argument("--quiet", action="store_true", help="Reduce per-poll console output")
    p_watch.set_defaults(func=_cmd_watch)

    # report
    p_rep = sub.add_parser("report", help="Generate offline Markdown summary report and/or CSV exports")
    p_rep.add_argument("--db", required=True, help="SQLite database path to analyze")
    p_rep.add_argument("--host", default=None, help="Optional single host alias filter")
    p_rep.add_argument("--out", default=None, help="Write Markdown report to this file (prints to stdout if omitted)")
    p_rep.add_argument("--csv-dir", default=None, help="Directory to export CSV tables")
    p_rep.add_argument(
        "--cache-sizes",
        default="10,50,100,500,unlimited",
        help="Comma-separated simulated cache sizes (default: 10,50,100,500,unlimited)",
    )
    p_rep.set_defaults(func=_cmd_report)

    # import-db
    p_imp = sub.add_parser("import-db", help="Import and deduplicate one or more host SQLite databases")
    p_imp.add_argument("--db", required=True, help="Target (combined) SQLite database path")
    p_imp.add_argument("--source", nargs="+", required=True, help="One or more source SQLite database files")
    p_imp.add_argument("--host-override", default=None, help="Optional alias override when importing a single-host DB")
    p_imp.set_defaults(func=_cmd_import)

    # inspect-key
    p_ins = sub.add_parser("inspect-key", help="Inspect canonical JSON and member WUs for a signature key prefix")
    p_ins.add_argument("--db", required=True, help="SQLite database path")
    p_ins.add_argument("--key", required=True, help="Full or prefix of exact_key / effective_key")
    p_ins.set_defaults(func=_cmd_inspect_key)

    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    known_cmds = {"snapshot", "watch", "report", "import-db", "inspect-key", "-h", "--help", "--version"}
    # Default to one-shot 'snapshot' if invoked without a subcommand
    if not raw_argv or raw_argv[0] not in known_cmds:
        raw_argv = ["snapshot"] + raw_argv

    parser = build_parser()
    args = parser.parse_args(raw_argv)
    if not hasattr(args, "func"):
        parser.print_help()
        return 1
    return int(args.func(args))


if __name__ == "__main__":
    sys.exit(main())
