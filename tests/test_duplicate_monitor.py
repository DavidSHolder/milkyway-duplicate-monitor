"""Comprehensive unit and acceptance tests for the passive BOINC duplicate monitor."""

from __future__ import annotations

import csv
import datetime
import hashlib
import os
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

MONITOR_DIR = Path(__file__).resolve().parent.parent
if str(MONITOR_DIR) not in sys.path:
    sys.path.insert(0, str(MONITOR_DIR))

import mw_dup_monitor
from monitor_pkg.analyzer import analyze_database
from monitor_pkg.boinc_reader import FileHashCache, read_client_state, safe_resolve_inside
from monitor_pkg.collector import PassiveCollector
from monitor_pkg.constants import REVIEWED_FIXED_SEED_LUA
from monitor_pkg.db import open_db
from monitor_pkg.identity import InputFileRecord, compute_identities
from monitor_pkg.importer import import_database
from monitor_pkg.reporter import export_csv_reports, format_report_markdown


def _fmt_boinc_ts(epoch_ts: float) -> str:
    """Format epoch seconds as BOINC stdoutdae local timestamp (dd-Mon-YYYY HH:MM:SS)."""
    months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
    dt = datetime.datetime.fromtimestamp(int(epoch_ts))
    return f"{dt.day:02d}-{months[dt.month - 1]}-{dt.year:04d} {dt.hour:02d}:{dt.minute:02d}:{dt.second:02d}"


class SyntheticBoincDir:
    """Helper to construct realistic read-only BOINC directory fixtures."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.proj_dir = root / "projects" / "milkyway.cs.rpi.edu_milkyway"
        self.slots_dir = root / "slots"
        self.proj_dir.mkdir(parents=True, exist_ok=True)
        self.slots_dir.mkdir(parents=True, exist_ok=True)

    def write_project_file(self, name: str, content: bytes) -> str:
        p = self.proj_dir / name
        p.write_bytes(content)
        return hashlib.sha256(content).hexdigest()

    def write_slot_stderr(self, slot: int, text: str) -> None:
        sdir = self.slots_dir / str(slot)
        sdir.mkdir(parents=True, exist_ok=True)
        (sdir / "stderr.txt").write_text(text, encoding="utf-8")

    def write_client_state(
        self,
        workunits: list,
        results: list,
        active_tasks: list | None = None,
        app_versions: list | None = None,
        include_other_project: bool = True,
    ) -> Path:
        lines = ["<client_state>"]
        if include_other_project:
            lines.extend([
                "  <project>",
                "    <master_url>https://einstein.phys.uwm.edu/</master_url>",
                "    <project_name>Einstein@Home</project_name>",
                "    <authenticator>SUPER_SECRET_AUTH_TOKEN_99999</authenticator>",
                "    <email_addr>private-user@example.invalid</email_addr>",
                "  </project>",
                "  <workunit>",
                "    <name>einstein_wu_should_be_ignored</name>",
                "    <app_name>einsteinbinary_BRP4</app_name>",
                "    <version_num>100</version_num>",
                "    <command_line>--secret-arg 42</command_line>",
                "  </workunit>",
                "  <result>",
                "    <name>einstein_wu_should_be_ignored_0</name>",
                "    <wu_name>einstein_wu_should_be_ignored</wu_name>",
                "    <state>2</state>",
                "    <received_time>1798000000.0</received_time>",
                "  </result>",
            ])

        lines.extend([
            "  <project>",
            "    <master_url>http://milkyway.cs.rpi.edu/milkyway/</master_url>",
            "    <project_name>Milkyway@home</project_name>",
            "    <authenticator>MW_SECRET_AUTH_DO_NOT_STORE</authenticator>",
            "    <user_name>SecretUser</user_name>",
            "  </project>",
        ])

        for av in (app_versions or []):
            lines.append("  <app_version>")
            lines.append(f"    <app_name>{av['app_name']}</app_name>")
            lines.append(f"    <version_num>{av['version_num']}</version_num>")
            if av.get("exec_name"):
                lines.append("    <file_ref>")
                lines.append(f"      <file_name>{av['exec_name']}</file_name>")
                lines.append("      <main_program/>")
                lines.append("    </file_ref>")
            lines.append("  </app_version>")

        for wu in workunits:
            lines.append("  <workunit>")
            lines.append(f"    <name>{wu['name']}</name>")
            lines.append(f"    <app_name>{wu.get('app_name', 'milkyway_nbody')}</app_name>")
            lines.append(f"    <version_num>{wu.get('version_num', '196')}</version_num>")
            lines.append(f"    <rsc_fpops_est>{wu.get('fpops_est', 40000000000000.0)}</rsc_fpops_est>")
            lines.append(f"    <command_line>{wu['command_line']}</command_line>")
            for open_name, file_name in wu.get("files", []):
                lines.append("    <file_ref>")
                lines.append(f"      <file_name>{file_name}</file_name>")
                lines.append(f"      <open_name>{open_name}</open_name>")
                lines.append("    </file_ref>")
            lines.append("  </workunit>")

        for res in results:
            lines.append("  <result>")
            lines.append(f"    <name>{res['name']}</name>")
            lines.append(f"    <wu_name>{res['wu_name']}</wu_name>")
            lines.append(f"    <state>{res.get('state', 2)}</state>")
            lines.append(f"    <exit_status>{res.get('exit_status', 0)}</exit_status>")
            lines.append(f"    <version_num>{res.get('version_num', '196')}</version_num>")
            lines.append(f"    <platform>{res.get('platform', 'windows_x86_64')}</platform>")
            if res.get("received_time") is not None:
                lines.append(f"    <received_time>{res['received_time']:.6f}</received_time>")
            if res.get("final_cpu_time") is not None:
                lines.append(f"    <final_cpu_time>{res['final_cpu_time']:.6f}</final_cpu_time>")
            if res.get("final_elapsed_time") is not None:
                lines.append(f"    <final_elapsed_time>{res['final_elapsed_time']:.6f}</final_elapsed_time>")
            lines.append("  </result>")

        lines.append("  <active_task_set>")
        for at in (active_tasks or []):
            lines.append("    <active_task>")
            lines.append("      <project_master_url>http://milkyway.cs.rpi.edu/milkyway/</project_master_url>")
            lines.append(f"      <result_name>{at['result_name']}</result_name>")
            lines.append(f"      <active_task_state>{at.get('state', 1)}</active_task_state>")
            lines.append(f"      <slot>{at.get('slot', 0)}</slot>")
            lines.append(f"      <checkpoint_fraction_done>{at.get('fraction_done', 0.5)}</checkpoint_fraction_done>")
            lines.append(f"      <current_cpu_time>{at.get('cpu_time', 10.0)}</current_cpu_time>")
            lines.append(f"      <checkpoint_elapsed_time>{at.get('elapsed_time', 12.0)}</checkpoint_elapsed_time>")
            lines.append("    </active_task>")
        lines.append("  </active_task_set>")
        lines.append("</client_state>\n")

        p = self.root / "client_state.xml"
        p.write_text("\n".join(lines), encoding="utf-8")
        return p

    def append_job_log(self, entries: list) -> Path:
        p = self.root / "job_log_milkyway.cs.rpi.edu_milkyway.txt"
        with open(p, "a", encoding="utf-8") as f:
            for e in entries:
                f.write(
                    f"{int(e['finish_ts'])} ue 5000.0 ct {e.get('ct', 100.0):.6f} "
                    f"fe 40000000000000 nm {e['task_name']} et {e.get('et', 120.0):.6f} "
                    f"es {e.get('es', 0)}\n"
                )
        return p

    def append_stdoutdae(self, events: list) -> Path:
        p = self.root / "stdoutdae.txt"
        with open(p, "a", encoding="utf-8") as f:
            for ts, msg in events:
                f.write(f"{_fmt_boinc_ts(ts)} [Milkyway@home] {msg}\n")
        return p


def _snapshot_dir_state(root: Path) -> dict:
    """Return {rel_path: (size, sha256)} for all files under root."""
    state = {}
    for dirpath, _, filenames in os.walk(root):
        for fn in filenames:
            p = Path(dirpath) / fn
            rel = str(p.relative_to(root))
            data = p.read_bytes()
            state[rel] = (len(data), hashlib.sha256(data).hexdigest())
    return state


class TestIdentityAndMatching(unittest.TestCase):
    """Tests for strict exact vs effective identity logic and zero false positives."""

    def test_reviewed_lua_seed_override_vs_unknown_lua(self):
        hist_sha = hashlib.sha256(b"hist_v1").hexdigest()
        # Test every one of the 4 reviewed Lua SHA-256 entries
        for reviewed_sha, (expected_label, expected_seed) in REVIEWED_FIXED_SEED_LUA.items():
            inputs = [
                InputFileRecord("nbody_parameters.lua", "script.lua", reviewed_sha, "ok", 100),
                InputFileRecord("histogram.txt", "hist.hist", hist_sha, "ok", 100),
            ]
            cmd1 = "-f nbody_parameters.lua -h histogram.txt --seed 111111 -np 4 -p 5.0 1 0.5 0.25"
            cmd2 = "-f nbody_parameters.lua -h histogram.txt --seed 222222 -np 4 -p 5.0 1 0.5 0.25"
            id1 = compute_identities("milkyway.cs.rpi.edu/milkyway", "milkyway_nbody", "196", "wu1", cmd1, inputs)
            id2 = compute_identities("milkyway.cs.rpi.edu/milkyway", "milkyway_nbody", "196", "wu2", cmd2, inputs)

            self.assertEqual(id1.classification_status, "classified")
            self.assertEqual(id1.campaign, expected_label)
            self.assertTrue(id1.seed_override_applied)
            self.assertEqual(id1.original_seed, "111111")
            self.assertEqual(id2.original_seed, "222222")
            self.assertEqual(id1.effective_seed, expected_seed)
            self.assertEqual(id2.effective_seed, expected_seed)
            # Exact keys MUST differ because command lines differ on --seed
            self.assertNotEqual(id1.exact_key, id2.exact_key)
            # Effective keys MUST match because Lua overrides seed to 34086709
            self.assertEqual(id1.effective_key, id2.effective_key)

        # Unknown / modified Lua script MUST NOT receive seed substitution
        unknown_sha = hashlib.sha256(b"unknown lua script").hexdigest()
        inputs_unk = [
            InputFileRecord("nbody_parameters.lua", "custom.lua", unknown_sha, "ok", 100),
            InputFileRecord("histogram.txt", "hist.hist", hist_sha, "ok", 100),
        ]
        id_u1 = compute_identities("milkyway.cs.rpi.edu/milkyway", "milkyway_nbody", "196", "wu3", cmd1, inputs_unk)
        id_u2 = compute_identities("milkyway.cs.rpi.edu/milkyway", "milkyway_nbody", "196", "wu4", cmd2, inputs_unk)
        self.assertFalse(id_u1.seed_override_applied)
        self.assertEqual(id_u1.effective_seed, "111111")
        self.assertEqual(id_u2.effective_seed, "222222")
        self.assertNotEqual(id_u1.exact_key, id_u2.exact_key)
        self.assertNotEqual(id_u1.effective_key, id_u2.effective_key)

    def test_last_digit_change_and_no_float_tolerance(self):
        reviewed_sha = next(iter(REVIEWED_FIXED_SEED_LUA.keys()))
        hist_sha = hashlib.sha256(b"hist_v1").hexdigest()
        inputs = [
            InputFileRecord("nbody_parameters.lua", "erkal.lua", reviewed_sha, "ok", 100),
            InputFileRecord("histogram.txt", "hist.hist", hist_sha, "ok", 100),
        ]
        base = "-f nbody_parameters.lua -h histogram.txt --seed 35241447 -np 12 -p 5.69242 1 0.859775 0.915761 23.6404 0.632058 46.0843 19.7537 -197.181 175.123 168.113 546370"
        diff_last = "-f nbody_parameters.lua -h histogram.txt --seed 35241447 -np 12 -p 5.69242 1 0.859775 0.915761 23.6404 0.632058 46.0843 19.7537 -197.181 175.123 168.113 546371"
        diff_fmt = "-f nbody_parameters.lua -h histogram.txt --seed 35241447 -np 12 -p 5.69242 1.0 0.859775 0.915761 23.6404 0.632058 46.0843 19.7537 -197.181 175.123 168.113 546370"

        r_base = compute_identities("milkyway.cs.rpi.edu/milkyway", "milkyway_nbody", "196", "wu_a", base, inputs)
        r_last = compute_identities("milkyway.cs.rpi.edu/milkyway", "milkyway_nbody", "196", "wu_b", diff_last, inputs)
        r_fmt = compute_identities("milkyway.cs.rpi.edu/milkyway", "milkyway_nbody", "196", "wu_c", diff_fmt, inputs)

        self.assertNotEqual(r_base.exact_key, r_last.exact_key)
        self.assertNotEqual(r_base.effective_key, r_last.effective_key)
        self.assertNotEqual(r_base.exact_key, r_fmt.exact_key)
        self.assertNotEqual(r_base.effective_key, r_fmt.effective_key)

    def test_changed_histogram_never_matches(self):
        reviewed_sha = next(iter(REVIEWED_FIXED_SEED_LUA.keys()))
        cmd = "-f nbody_parameters.lua -h histogram.txt --seed 100 -np 4 -p 5.0 1 0.5 0.25"
        in1 = [
            InputFileRecord("nbody_parameters.lua", "erkal.lua", reviewed_sha, "ok", 100),
            InputFileRecord("histogram.txt", "hist.hist", hashlib.sha256(b"hist A").hexdigest(), "ok", 6),
        ]
        in2 = [
            InputFileRecord("nbody_parameters.lua", "erkal.lua", reviewed_sha, "ok", 100),
            InputFileRecord("histogram.txt", "hist.hist", hashlib.sha256(b"hist B").hexdigest(), "ok", 6),
        ]
        r1 = compute_identities("milkyway.cs.rpi.edu/milkyway", "milkyway_nbody", "196", "wu_h1", cmd, in1)
        r2 = compute_identities("milkyway.cs.rpi.edu/milkyway", "milkyway_nbody", "196", "wu_h2", cmd, in2)
        self.assertNotEqual(r1.exact_key, r2.exact_key)
        self.assertNotEqual(r1.effective_key, r2.effective_key)

    def test_missing_and_unsafe_files_remain_unclassified(self):
        cmd = "-f nbody_parameters.lua -h histogram.txt --seed 100 -np 4 -p 5.0 1 0.5 0.25"
        in_missing = [
            InputFileRecord("nbody_parameters.lua", "erkal.lua", hashlib.sha256(b"x").hexdigest(), "ok", 1),
            InputFileRecord("histogram.txt", "missing.hist", None, "missing", None),
        ]
        r = compute_identities("milkyway.cs.rpi.edu/milkyway", "milkyway_nbody", "196", "wu_m1", cmd, in_missing)
        self.assertEqual(r.classification_status, "unclassified_missing_input")
        self.assertIsNone(r.exact_key)
        self.assertIsNone(r.effective_key)

        with tempfile.TemporaryDirectory() as td:
            proj = Path(td) / "proj"
            proj.mkdir()
            self.assertIsNone(safe_resolve_inside(proj, "../outside.lua"))
            self.assertIsNone(safe_resolve_inside(proj, "/etc/passwd"))
            self.assertIsNone(safe_resolve_inside(proj, r"C:\Windows\win.ini"))
            self.assertIsNone(safe_resolve_inside(proj, "sub/file.lua"))
            ok = safe_resolve_inside(proj, "valid.lua")
            self.assertIsNotNone(ok)


class TestCollectorAnalyzerAndAcceptance(unittest.TestCase):
    """End-to-end acceptance tests covering all Assignment B and user scenarios."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self.tmp.name)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_repeated_poll_restart_privacy_and_readonly(self):
        boinc = SyntheticBoincDir(self.tmp_path / "boinc")
        boinc.write_project_file("erkal.lua", b"-- lua script content\n")
        boinc.write_project_file("north.hist", b"1 2 3\n")
        boinc.write_project_file("mw_196.exe", b"FAKE_EXE_BYTES")
        boinc.write_slot_stderr(0, "[nbody_build] r5 (v1.96 gpu-phase2, commit d6be09e3)\n")

        cmd = "-f nbody_parameters.lua -h histogram.txt --seed 12345 -np 4 -p 5.0 1 0.5 0.25"
        t0 = 1798100000.0
        boinc.write_client_state(
            app_versions=[{"app_name": "milkyway_nbody", "version_num": "196", "exec_name": "mw_196.exe"}],
            workunits=[{
                "name": "de_nbody_wu_1",
                "command_line": cmd,
                "files": [("nbody_parameters.lua", "erkal.lua"), ("histogram.txt", "north.hist")],
            }],
            results=[{"name": "de_nbody_wu_1_0", "wu_name": "de_nbody_wu_1", "received_time": t0}],
            active_tasks=[{"result_name": "de_nbody_wu_1_0", "slot": 0, "cpu_time": 25.0, "elapsed_time": 30.0}],
            include_other_project=True,
        )
        boinc.append_stdoutdae([(t0 + 5, "Starting task de_nbody_wu_1_0")])
        before_boinc = _snapshot_dir_state(boinc.root)

        db_path = self.tmp_path / "monitor.sqlite"
        c1 = PassiveCollector(boinc.root, db_path, host_alias="host-alpha")
        s1 = c1.run_snapshot(now_ts=t0 + 10)
        self.assertEqual(s1.xml_status, "ok")
        self.assertEqual(s1.tasks_seen, 1)
        self.assertEqual(s1.classified_seen, 1)

        # Repeated poll (unchanged XML skips re-parse)
        conn = open_db(db_path)
        s2 = c1.poll_once(conn, now_ts=t0 + 20, force_xml=False)
        conn.close()
        self.assertEqual(s2.xml_status, "unchanged")

        # Simulated restart with brand-new PassiveCollector instance
        c2 = PassiveCollector(boinc.root, db_path, host_alias="host-alpha")
        s3 = c2.run_snapshot(now_ts=t0 + 30)
        self.assertEqual(s3.xml_status, "ok")
        self.assertEqual(s3.tasks_seen, 1)

        # Verify single task row with seen_count=2, zero duplicate events, zero secret leakage
        conn = open_db(db_path)
        tasks = conn.execute("SELECT * FROM tasks").fetchall()
        events = conn.execute("SELECT * FROM event_log_entries").fetchall()
        conn.close()
        self.assertEqual(len(tasks), 1)
        self.assertEqual(tasks[0]["seen_count"], 2)
        self.assertEqual(tasks[0]["build_tag"], "r5 (v1.96 gpu-phase2, commit d6be09e3)")
        self.assertEqual(len(events), 1)

        # Verify strictly read-only on BOINC dir
        after_boinc = _snapshot_dir_state(boinc.root)
        self.assertEqual(before_boinc, after_boinc)

        # Verify no credentials or unrelated projects leaked into SQLite or reports
        report = analyze_database(db_path)
        md = format_report_markdown(report)
        csv_dir = self.tmp_path / "csv_out"
        export_csv_reports(report, csv_dir)
        db_bytes = db_path.read_bytes()
        for forbidden in (b"SUPER_SECRET_AUTH", b"MW_SECRET_AUTH", b"private-user@example", b"einstein"):
            self.assertNotIn(forbidden, db_bytes.lower())
            self.assertNotIn(forbidden.decode("ascii"), md.lower())

    def test_partial_xml_retry_and_recovery(self):
        boinc = SyntheticBoincDir(self.tmp_path / "boinc_xml")
        boinc.write_project_file("erkal.lua", b"-- lua")
        boinc.write_project_file("north.hist", b"hist")
        cs_path = boinc.root / "client_state.xml"
        cs_path.write_text("<client_state><project><master_url>http://milkyway", encoding="utf-8")

        cache = FileHashCache()
        res_bad = read_client_state(boinc.root, cache, max_retries=2, retry_delays=(0.01, 0.01))
        self.assertEqual(res_bad.status, "error")
        self.assertEqual(res_bad.retries_used, 2)

        # Now test transient corruption that recovers mid-retry
        def repair_soon():
            time.sleep(0.05)
            boinc.write_client_state(
                workunits=[{
                    "name": "de_nbody_recover",
                    "command_line": "-f nbody_parameters.lua -h histogram.txt --seed 1 -np 2 -p 1 2",
                    "files": [("nbody_parameters.lua", "erkal.lua"), ("histogram.txt", "north.hist")],
                }],
                results=[{"name": "de_nbody_recover_0", "wu_name": "de_nbody_recover", "received_time": 1798100000.0}],
            )

        t = threading.Thread(target=repair_soon)
        t.start()
        try:
            res_ok = read_client_state(boinc.root, cache, max_retries=4, retry_delays=(0.04, 0.04, 0.04, 0.04))
        finally:
            t.join()
        self.assertEqual(res_ok.status, "ok")
        self.assertEqual(len(res_ok.tasks), 1)
        self.assertGreaterEqual(res_ok.retries_used, 1)

    def test_same_wu_on_two_hosts_and_idempotent_import(self):
        t0 = 1798110000.0
        cmd_a = "-f nbody_parameters.lua -h histogram.txt --seed 777 -np 3 -p 3.5 1 0.2"
        cmd_b = "-f nbody_parameters.lua -h histogram.txt --seed 777 -np 3 -p 3.5 1 0.2"

        # Host A: runs replica _0 of shared WU + unique WU_A
        b_a = SyntheticBoincDir(self.tmp_path / "boinc_a")
        b_a.write_project_file("erkal.lua", b"same_lua")
        b_a.write_project_file("north.hist", b"same_hist")
        b_a.write_client_state(
            workunits=[
                {"name": "de_nbody_shared_wu", "command_line": cmd_a,
                 "files": [("nbody_parameters.lua", "erkal.lua"), ("histogram.txt", "north.hist")]},
                {"name": "de_nbody_only_a", "command_line": cmd_a,
                 "files": [("nbody_parameters.lua", "erkal.lua"), ("histogram.txt", "north.hist")]},
            ],
            results=[
                {"name": "de_nbody_shared_wu_0", "wu_name": "de_nbody_shared_wu", "received_time": t0},
                {"name": "de_nbody_only_a_0", "wu_name": "de_nbody_only_a", "received_time": t0 + 10},
            ],
        )
        db_a = self.tmp_path / "host_a.sqlite"
        PassiveCollector(b_a.root, db_a, host_alias="main-pc").run_snapshot(now_ts=t0 + 20)

        # Host B: runs replica _1 of the EXACT SAME BOINC WU (de_nbody_shared_wu)
        b_b = SyntheticBoincDir(self.tmp_path / "boinc_b")
        b_b.write_project_file("erkal.lua", b"same_lua")
        b_b.write_project_file("north.hist", b"same_hist")
        b_b.write_client_state(
            workunits=[
                {"name": "de_nbody_shared_wu", "command_line": cmd_b,
                 "files": [("nbody_parameters.lua", "erkal.lua"), ("histogram.txt", "north.hist")]},
            ],
            results=[
                {"name": "de_nbody_shared_wu_1", "wu_name": "de_nbody_shared_wu", "received_time": t0 + 5},
            ],
        )
        db_b = self.tmp_path / "host_b.sqlite"
        PassiveCollector(b_b.root, db_b, host_alias="secondary-pc").run_snapshot(now_ts=t0 + 25)

        # Merge into combined DB (twice to prove idempotency!)
        combined = self.tmp_path / "combined.sqlite"
        import_database(combined, db_a)
        import_database(combined, db_b)
        rep1 = analyze_database(combined)

        import_database(combined, db_a)
        import_database(combined, db_b)
        rep2 = analyze_database(combined)

        # Pooled view collapses de_nbody_shared_wu across main-pc & secondary-pc FIRST:
        # Distinct WUs = 2 (de_nbody_shared_wu and de_nbody_only_a), NOT 3!
        self.assertEqual(rep1.pooled_overall.distinct_wus, 2)
        self.assertEqual(rep1.pooled_overall.total_task_observations, 3)
        self.assertEqual(rep1.pooled_overall.boinc_replica_extra_observations, 1)
        self.assertEqual(rep1.pooled_overall.cross_host_replica_wus, 1)
        # Only 1 additional copy (de_nbody_only_a duplicates de_nbody_shared_wu), NOT 2!
        self.assertEqual(rep1.pooled_overall.exact_additional_copies, 1)
        self.assertEqual(rep1.pooled_overall.exact_largest_group, 2)

        # Second import produced bit-for-bit identical metrics
        self.assertEqual(rep1.pooled_overall, rep2.pooled_overall)

    def test_missing_files_not_equated_and_recover_when_present(self):
        t0 = 1798120000.0
        boinc = SyntheticBoincDir(self.tmp_path / "boinc_missing")
        boinc.write_project_file("erkal.lua", b"lua_bytes")
        # Intentionally DO NOT create missing.hist yet
        cmd = "-f nbody_parameters.lua -h histogram.txt --seed 1 -np 2 -p 1 2"
        boinc.write_client_state(
            workunits=[
                {"name": "de_nbody_m1", "command_line": cmd,
                 "files": [("nbody_parameters.lua", "erkal.lua"), ("histogram.txt", "missing.hist")]},
                {"name": "de_nbody_m2", "command_line": cmd,
                 "files": [("nbody_parameters.lua", "erkal.lua"), ("histogram.txt", "missing.hist")]},
            ],
            results=[
                {"name": "de_nbody_m1_0", "wu_name": "de_nbody_m1", "received_time": t0},
                {"name": "de_nbody_m2_0", "wu_name": "de_nbody_m2", "received_time": t0 + 1},
            ],
        )
        db = self.tmp_path / "missing.sqlite"
        PassiveCollector(boinc.root, db, host_alias="h1").run_snapshot(now_ts=t0 + 10)
        rep = analyze_database(db)
        self.assertEqual(rep.pooled_overall.distinct_wus, 2)
        self.assertEqual(rep.pooled_overall.classified_wus, 0)
        self.assertEqual(rep.pooled_overall.unclassified_wus, 2)
        # Missing files MUST NEVER be equated as duplicates!
        self.assertEqual(rep.pooled_overall.exact_additional_copies, 0)
        self.assertEqual(rep.pooled_overall.effective_additional_copies, 0)

        # Once missing.hist arrives, subsequent snapshot classifies both and detects the repeat
        boinc.write_project_file("missing.hist", b"histogram data")
        PassiveCollector(boinc.root, db, host_alias="h1").run_snapshot(now_ts=t0 + 20)
        rep2 = analyze_database(db)
        self.assertEqual(rep2.pooled_overall.classified_wus, 2)
        self.assertEqual(rep2.pooled_overall.exact_additional_copies, 1)

    def test_failed_task_and_overlapping_pair_hit_by_launch(self):
        t0 = 1798130000.0
        boinc = SyntheticBoincDir(self.tmp_path / "boinc_overlap")
        boinc.write_project_file("erkal.lua", b"lua_content")
        boinc.write_project_file("north.hist", b"hist_content")
        cmd = "-f nbody_parameters.lua -h histogram.txt --seed 555 -np 2 -p 4.0 1"

        # Scenario:
        # 1. WU_FAIL arrives at t0, starts t0+5, FAILS (es=195) at t0+50.
        # 2. WU_A arrives at t0+100 (receipt sees prior_error_only!), starts t0+110 (0 cache hits!), finishes OK (es=0) at t0+200.
        # 3. WU_B arrives at t0+102 (while WU_A is outstanding -> receipt sees outstanding_match_only!),
        #    starts at t0+200 in the EXACT SAME SECOND right after WU_A finished in stdoutdae! -> cache HIT & arrived_while_outstanding!
        # 4. WU_C arrives at t0+250 (after WU_A succeeded -> receipt sees prior_local_success!), starts at t0+260 -> cache HIT!
        # 5. WU_A_1 (same wu_name as WU_A, retry/replica) starts at t0+270 -> NOT counted as extra WU or cache hit!
        boinc.write_client_state(
            workunits=[
                {"name": "de_nbody_fail", "command_line": cmd,
                 "files": [("nbody_parameters.lua", "erkal.lua"), ("histogram.txt", "north.hist")]},
                {"name": "de_nbody_a", "command_line": cmd,
                 "files": [("nbody_parameters.lua", "erkal.lua"), ("histogram.txt", "north.hist")]},
                {"name": "de_nbody_b", "command_line": cmd,
                 "files": [("nbody_parameters.lua", "erkal.lua"), ("histogram.txt", "north.hist")]},
                {"name": "de_nbody_c", "command_line": cmd,
                 "files": [("nbody_parameters.lua", "erkal.lua"), ("histogram.txt", "north.hist")]},
            ],
            results=[
                {"name": "de_nbody_fail_0", "wu_name": "de_nbody_fail", "received_time": t0},
                {"name": "de_nbody_a_0", "wu_name": "de_nbody_a", "received_time": t0 + 100},
                {"name": "de_nbody_a_1", "wu_name": "de_nbody_a", "received_time": t0 + 265},
                {"name": "de_nbody_b_0", "wu_name": "de_nbody_b", "received_time": t0 + 102},
                {"name": "de_nbody_c_0", "wu_name": "de_nbody_c", "received_time": t0 + 250},
            ],
        )
        boinc.append_stdoutdae([
            (t0 + 5, "Starting task de_nbody_fail_0"),
            (t0 + 50, "Computation for task de_nbody_fail_0 finished"),
            (t0 + 110, "Starting task de_nbody_a_0"),
            (t0 + 200, "Computation for task de_nbody_a_0 finished"),
            (t0 + 200, "Starting task de_nbody_b_0"),
            (t0 + 260, "Starting task de_nbody_c_0"),
            (t0 + 270, "Starting task de_nbody_a_1"),
            (t0 + 300, "Computation for task de_nbody_b_0 finished"),
            (t0 + 350, "Computation for task de_nbody_c_0 finished"),
        ])
        boinc.append_job_log([
            {"finish_ts": t0 + 50, "task_name": "de_nbody_fail_0", "es": 195, "ct": 20.0, "et": 45.0},
            {"finish_ts": t0 + 200, "task_name": "de_nbody_a_0", "es": 0, "ct": 80.0, "et": 90.0},
            {"finish_ts": t0 + 300, "task_name": "de_nbody_b_0", "es": 0, "ct": 82.0, "et": 100.0},
            {"finish_ts": t0 + 350, "task_name": "de_nbody_c_0", "es": 0, "ct": 81.0, "et": 90.0},
        ])

        db = self.tmp_path / "overlap.sqlite"
        PassiveCollector(boinc.root, db, host_alias="h1").run_snapshot(now_ts=t0 + 360)
        rep = analyze_database(db)

        self.assertEqual(rep.pooled_overall.distinct_wus, 4)
        self.assertEqual(rep.pooled_overall.boinc_replica_extra_observations, 1)
        self.assertEqual(rep.pooled_overall.exact_additional_copies, 3)

        # Receipt classification check (exact mode)
        rc = [r for r in rep.receipts if r.key_mode == "exact"][0]
        self.assertEqual(rc.prior_error_only, 1)         # de_nbody_a
        self.assertEqual(rc.outstanding_match_only, 1)   # de_nbody_b
        self.assertEqual(rc.prior_local_success, 1)      # de_nbody_c
        self.assertEqual(rc.unknown_first_observed_local, 1)  # de_nbody_fail

        # Cache simulation check (size 50, exact mode)
        sim50 = [s for s in rep.cache_simulations if s.key_mode == "exact" and s.cache_size == 50][0]
        self.assertEqual(sim50.eligible_starts, 4)
        self.assertEqual(sim50.hits, 2)  # de_nbody_b + de_nbody_c (NOT de_nbody_a, NOT de_nbody_a_1!)
        self.assertEqual(sim50.hits_arrived_while_outstanding, 1)  # de_nbody_b
        self.assertEqual(sim50.hits_prior_success_at_receipt, 1)   # de_nbody_c

    def test_75_wus_one_input_all_start_before_first_finish(self):
        """Acceptance test: 75 distinct WUs with one input -> 74 additional copies.
        If all 75 start before the first successful finish -> 0 possible local cache hits.
        """
        t0 = 1798140000.0
        boinc = SyntheticBoincDir(self.tmp_path / "boinc_75")
        boinc.write_project_file("erkal.lua", b"erkal_lua")
        boinc.write_project_file("north.hist", b"north_hist")
        cmd = "-f nbody_parameters.lua -h histogram.txt --seed 999 -np 2 -p 5.0 1"

        wus = []
        results = []
        sd_events = []
        jl_entries = []
        for i in range(75):
            wname = f"de_nbody_burst_{i:03d}"
            tname = f"{wname}_0"
            wus.append({
                "name": wname,
                "command_line": cmd,
                "files": [("nbody_parameters.lua", "erkal.lua"), ("histogram.txt", "north.hist")],
            })
            results.append({"name": tname, "wu_name": wname, "received_time": t0 + i * 0.01})
            # All 75 start at t0 + 10 .. t0 + 84
            sd_events.append((t0 + 10 + i, f"Starting task {tname}"))
            # Earliest finish is at t0 + 200 (strictly AFTER all 75 have started!)
            sd_events.append((t0 + 200 + i, f"Computation for task {tname} finished"))
            jl_entries.append({"finish_ts": t0 + 200 + i, "task_name": tname, "es": 0, "ct": 50.0, "et": 190.0})

        boinc.write_client_state(workunits=wus, results=results)
        boinc.append_stdoutdae(sd_events)
        boinc.append_job_log(jl_entries)

        db = self.tmp_path / "burst75.sqlite"
        PassiveCollector(boinc.root, db, host_alias="burst-host").run_snapshot(now_ts=t0 + 300)
        rep = analyze_database(db)

        self.assertEqual(rep.pooled_overall.distinct_wus, 75)
        self.assertEqual(rep.pooled_overall.exact_distinct_inputs, 1)
        self.assertEqual(rep.pooled_overall.exact_repeat_groups, 1)
        self.assertEqual(rep.pooled_overall.exact_additional_copies, 74)
        self.assertEqual(rep.pooled_overall.exact_largest_group, 75)

        # Receipt state: 1 first_observed, 74 outstanding_match_only, 0 prior_local_success
        rc = [r for r in rep.receipts if r.key_mode == "exact"][0]
        self.assertEqual(rc.prior_local_success, 0)
        self.assertEqual(rc.outstanding_match_only, 74)
        self.assertEqual(rc.unknown_first_observed_local, 1)

        # Every cache size (10, 50, 100, 500, unlimited) MUST report 0 hits!
        for sim in [s for s in rep.cache_simulations if s.key_mode == "exact"]:
            self.assertEqual(sim.eligible_starts, 75)
            self.assertEqual(sim.hits, 0, f"Expected 0 hits for cache size {sim.cache_size}")

    def test_75_wus_partial_sequential_launches_and_ambiguous_start_window(self):
        """15 of 75 WUs start before first finish, 60 start after -> 60 hits (arrived_while_outstanding).
        Also verify missing stdoutdae start with ambiguous transition window -> unknown timing (0 false hits).
        """
        t0 = 1798145000.0
        boinc = SyntheticBoincDir(self.tmp_path / "boinc_75_seq")
        boinc.write_project_file("erkal.lua", b"erkal_lua")
        boinc.write_project_file("north.hist", b"north_hist")
        cmd = "-f nbody_parameters.lua -h histogram.txt --seed 999 -np 2 -p 5.0 1"

        wus, results, sd_events, jl_entries = [], [], [], []
        for i in range(75):
            wname = f"de_nbody_seq_{i:03d}"
            tname = f"{wname}_0"
            wus.append({
                "name": wname, "command_line": cmd,
                "files": [("nbody_parameters.lua", "erkal.lua"), ("histogram.txt", "north.hist")],
            })
            results.append({"name": tname, "wu_name": wname, "received_time": t0 + i * 0.01})
            if i < 15:
                sd_events.append((t0 + 10 + i, f"Starting task {tname}"))
                sd_events.append((t0 + 100 + i, f"Computation for task {tname} finished"))
                jl_entries.append({"finish_ts": t0 + 100 + i, "task_name": tname, "es": 0, "ct": 50.0, "et": 90.0})
            else:
                # Start strictly after WU 0 finished at t0 + 100
                sd_events.append((t0 + 101 + (i - 15), f"Starting task {tname}"))

        boinc.write_client_state(workunits=wus, results=results)
        boinc.append_stdoutdae(sd_events)
        boinc.append_job_log(jl_entries)

        db = self.tmp_path / "burst75_seq.sqlite"
        PassiveCollector(boinc.root, db, host_alias="seq-host").run_snapshot(now_ts=t0 + 300)
        rep = analyze_database(db)

        self.assertEqual(rep.pooled_overall.exact_additional_copies, 74)
        for sim in [s for s in rep.cache_simulations if s.key_mode == "exact"]:
            self.assertEqual(sim.eligible_starts, 75)
            self.assertEqual(sim.hits, 60)
            self.assertEqual(sim.hits_arrived_while_outstanding, 60)

        # Ambiguous start window test (no stdoutdae): WU_2 transitions queued->running across [t0+10, t0+30]
        # while WU_1 finishes inside that exact window at t0+20 -> MUST be marked unknown_start_timing!
        boinc2 = SyntheticBoincDir(self.tmp_path / "boinc_ambig")
        boinc2.write_project_file("erkal.lua", b"erkal_lua")
        boinc2.write_project_file("north.hist", b"north_hist")
        boinc2.write_client_state(
            workunits=[
                {"name": "de_nbody_amb1", "command_line": cmd,
                 "files": [("nbody_parameters.lua", "erkal.lua"), ("histogram.txt", "north.hist")]},
                {"name": "de_nbody_amb2", "command_line": cmd,
                 "files": [("nbody_parameters.lua", "erkal.lua"), ("histogram.txt", "north.hist")]},
            ],
            results=[
                {"name": "de_nbody_amb1_0", "wu_name": "de_nbody_amb1", "received_time": t0},
                {"name": "de_nbody_amb2_0", "wu_name": "de_nbody_amb2", "received_time": t0 + 1},
            ],
            active_tasks=[{"result_name": "de_nbody_amb1_0", "slot": 0}],
        )
        db2 = self.tmp_path / "ambig.sqlite"
        col2 = PassiveCollector(boinc2.root, db2, host_alias="amb-host")
        col2.run_snapshot(now_ts=t0 + 10)  # amb2 is queued

        # Between poll 1 (t0+10) and poll 2 (t0+30), amb1 finishes at t0+20 and amb2 becomes active
        boinc2.append_job_log([{"finish_ts": t0 + 20, "task_name": "de_nbody_amb1_0", "es": 0, "ct": 10.0, "et": 10.0}])
        boinc2.write_client_state(
            workunits=[
                {"name": "de_nbody_amb2", "command_line": cmd,
                 "files": [("nbody_parameters.lua", "erkal.lua"), ("histogram.txt", "north.hist")]},
            ],
            results=[{"name": "de_nbody_amb2_0", "wu_name": "de_nbody_amb2", "received_time": t0 + 1}],
            active_tasks=[{"result_name": "de_nbody_amb2_0", "slot": 0}],
        )
        col2.run_snapshot(now_ts=t0 + 30)  # amb2 transition window [t0+10, t0+30] straddles finish t0+20!
        rep2 = analyze_database(db2)
        sim_amb = [s for s in rep2.cache_simulations if s.key_mode == "exact" and s.cache_size == 50][0]
        self.assertEqual(sim_amb.hits, 0)
        self.assertEqual(sim_amb.unknown_start_timing, 2)  # amb1 (already running) + amb2 (ambiguous window)

    def test_cache_sizes_10_50_100_500_unlimited_eviction_and_app_type_scoping(self):
        """Verify LRU capacity eviction across 10/50/100/500/unlimited and app-type isolation."""
        t0 = 1798150000.0
        boinc = SyntheticBoincDir(self.tmp_path / "boinc_cache")
        boinc.write_project_file("erkal.lua", b"erkal_lua")
        boinc.write_project_file("north.hist", b"north_hist")

        wus = []
        results = []
        sd_events = []
        jl_entries = []

        # Key 0 runs and succeeds first (t=10..20)
        cmd_k0 = "-f nbody_parameters.lua -h histogram.txt --seed 1 -np 2 -p 10.0 0"
        wus.append({"name": "de_nbody_k0_first", "app_name": "milkyway_nbody", "version_num": "196",
                    "command_line": cmd_k0, "files": [("nbody_parameters.lua", "erkal.lua"), ("histogram.txt", "north.hist")]})
        results.append({"name": "de_nbody_k0_first_0", "wu_name": "de_nbody_k0_first", "version_num": "196", "received_time": t0})
        sd_events.append((t0 + 10, "Starting task de_nbody_k0_first_0"))
        sd_events.append((t0 + 20, "Computation for task de_nbody_k0_first_0 finished"))
        jl_entries.append({"finish_ts": t0 + 20, "task_name": "de_nbody_k0_first_0", "es": 0, "ct": 10.0, "et": 10.0})

        # 60 distinct v1.96 keys finish next (evicting k0 from 10 and 50, but NOT 100/500/unlimited)
        for i in range(1, 61):
            wname = f"de_nbody_filler_{i:03d}"
            tname = f"{wname}_0"
            wus.append({
                "name": wname, "app_name": "milkyway_nbody", "version_num": "196",
                "command_line": f"-f nbody_parameters.lua -h histogram.txt --seed 1 -np 2 -p 10.0 {i}",
                "files": [("nbody_parameters.lua", "erkal.lua"), ("histogram.txt", "north.hist")],
            })
            results.append({"name": tname, "wu_name": wname, "version_num": "196", "received_time": t0 + 20 + i})
            sd_events.append((t0 + 100 + i * 2, f"Starting task {tname}"))
            sd_events.append((t0 + 101 + i * 2, f"Computation for task {tname} finished"))
            jl_entries.append({"finish_ts": t0 + 101 + i * 2, "task_name": tname, "es": 0, "ct": 10.0, "et": 1.0})

        # Second WU with key K0 starts after all 60 fillers finished
        wus.append({"name": "de_nbody_k0_repeat", "app_name": "milkyway_nbody", "version_num": "196",
                    "command_line": cmd_k0, "files": [("nbody_parameters.lua", "erkal.lua"), ("histogram.txt", "north.hist")]})
        results.append({"name": "de_nbody_k0_repeat_0", "wu_name": "de_nbody_k0_repeat", "version_num": "196", "received_time": t0 + 400})
        sd_events.append((t0 + 500, "Starting task de_nbody_k0_repeat_0"))
        sd_events.append((t0 + 510, "Computation for task de_nbody_k0_repeat_0 finished"))
        jl_entries.append({"finish_ts": t0 + 510, "task_name": "de_nbody_k0_repeat_0", "es": 0, "ct": 10.0, "et": 10.0})

        # A v1.97 task with the exact same command line & files MUST NOT hit the v1.96 cache (different app/version)
        wus.append({"name": "de_nbody_v197_diff_app", "app_name": "milkyway_nbody_orbit_fitting", "version_num": "197",
                    "command_line": cmd_k0, "files": [("nbody_parameters.lua", "erkal.lua"), ("histogram.txt", "north.hist")]})
        results.append({"name": "de_nbody_v197_diff_app_0", "wu_name": "de_nbody_v197_diff_app", "version_num": "197", "received_time": t0 + 520})
        sd_events.append((t0 + 530, "Starting task de_nbody_v197_diff_app_0"))

        boinc.write_client_state(workunits=wus, results=results)
        boinc.append_stdoutdae(sd_events)
        boinc.append_job_log(jl_entries)

        db = self.tmp_path / "cache_sizes.sqlite"
        PassiveCollector(boinc.root, db, host_alias="cache-host").run_snapshot(now_ts=t0 + 600)
        rep = analyze_database(db)

        v196_sims = {
            s.cache_size: s
            for s in rep.cache_simulations
            if s.key_mode == "exact" and s.app_type == "milkyway_nbody v196"
        }
        self.assertEqual(v196_sims[10].hits, 0)
        self.assertEqual(v196_sims[10].capacity_evictions, 1)
        self.assertEqual(v196_sims[50].hits, 0)
        self.assertEqual(v196_sims[50].capacity_evictions, 1)
        self.assertEqual(v196_sims[100].hits, 1)
        self.assertEqual(v196_sims[100].capacity_evictions, 0)
        self.assertEqual(v196_sims[500].hits, 1)
        self.assertEqual(v196_sims[None].hits, 1)

        v197_sims = {
            s.cache_size: s
            for s in rep.cache_simulations
            if s.key_mode == "exact" and s.app_type == "milkyway_nbody_orbit_fitting v197"
        }
        self.assertEqual(v197_sims[None].hits, 0)

    def test_seed_only_match_end_to_end_and_coverage_missed_tasks(self):
        """Verify seed-only detection (reviewed Lua) + historical vs in-window missed tasks + CLI."""
        t0 = 1798160000.0
        boinc = SyntheticBoincDir(self.tmp_path / "boinc_e2e")
        lua_bytes = b"-- mocked reviewed lua script\nargSeed = 34086709\n"
        lua_sha = boinc.write_project_file("EMD_v196_erkal.lua", lua_bytes)
        boinc.write_project_file("OCS.hist", b"histogram_bytes")

        cmd1 = "-f nbody_parameters.lua -h histogram.txt --seed 11111 -np 2 -p 4.5 1"
        cmd2 = "-f nbody_parameters.lua -h histogram.txt --seed 22222 -np 2 -p 4.5 1"
        boinc.write_client_state(
            workunits=[
                {"name": "de_nbody_s1", "command_line": cmd1,
                 "files": [("nbody_parameters.lua", "EMD_v196_erkal.lua"), ("histogram.txt", "OCS.hist")]},
                {"name": "de_nbody_s2", "command_line": cmd2,
                 "files": [("nbody_parameters.lua", "EMD_v196_erkal.lua"), ("histogram.txt", "OCS.hist")]},
            ],
            results=[
                {"name": "de_nbody_s1_0", "wu_name": "de_nbody_s1", "received_time": t0},
                {"name": "de_nbody_s2_0", "wu_name": "de_nbody_s2", "received_time": t0 + 1},
            ],
        )
        # Historical job_log entry BEFORE monitoring starts + one missed task DURING monitoring
        boinc.append_job_log([
            {"finish_ts": t0 - 500, "task_name": "de_nbody_historical_old_0", "es": 0, "ct": 10.0, "et": 12.0},
            {"finish_ts": t0 + 15, "task_name": "de_nbody_missed_in_window_0", "es": 0, "ct": 10.0, "et": 12.0},
        ])

        db = self.tmp_path / "e2e.sqlite"
        patched_table = dict(REVIEWED_FIXED_SEED_LUA)
        patched_table[lua_sha] = ("v1.96 Erkal", "34086709")

        with mock.patch("monitor_pkg.identity.REVIEWED_FIXED_SEED_LUA", patched_table):
            c = PassiveCollector(boinc.root, db, host_alias="test-host")
            c.run_snapshot(now_ts=t0 + 10)
            # Second snapshot at t0+20 establishes window [t0+10, t0+20] covering the missed task at t0+15
            c.run_snapshot(now_ts=t0 + 20)

        rep = analyze_database(db)
        self.assertEqual(rep.pooled_overall.distinct_wus, 2)
        self.assertEqual(rep.pooled_overall.exact_additional_copies, 0)
        self.assertEqual(rep.pooled_overall.effective_additional_copies, 1)
        self.assertEqual(rep.pooled_overall.seed_only_additional_copies, 1)
        self.assertEqual(rep.pooled_overall.seed_only_groups, 1)

        cov = rep.coverage_by_host[0]
        self.assertEqual(cov.job_log_historical_before_monitoring, 1)
        self.assertEqual(cov.missed_tasks_in_window, 1)
        self.assertEqual(cov.missed_task_details[0]["task_name"], "de_nbody_missed_in_window_0")

        # Exercise CLI report + CSV export + inspect-key
        out_md = self.tmp_path / "report.md"
        out_csv = self.tmp_path / "csv"
        rc = mw_dup_monitor.main(["report", "--db", str(db), "--out", str(out_md), "--csv-dir", str(out_csv)])
        self.assertEqual(rc, 0)
        self.assertTrue(out_md.is_file())
        for expected_csv in (
            "summary_overview.csv", "workunits.csv", "cache_simulation.csv",
            "duplicate_groups.csv", "coverage_summary.csv", "missed_tasks.csv", "receipt_states.csv",
        ):
            self.assertTrue((out_csv / expected_csv).is_file(), f"Missing {expected_csv}")

        # Verify CSV workunits row count matches
        with open(out_csv / "workunits.csv", "r", encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
        self.assertEqual(len(rows), 2)

        # Exercise CLI inspect-key
        eff_key = rep.top_groups_pooled_effective[0].signature_key
        rc_ins = mw_dup_monitor.main(["inspect-key", "--db", str(db), "--key", eff_key[:12]])
        self.assertEqual(rc_ins, 0)

    def test_cli_default_snapshot_and_short_watch(self):
        t0 = 1798170000.0
        boinc = SyntheticBoincDir(self.tmp_path / "boinc_cli")
        boinc.write_project_file("erkal.lua", b"lua")
        boinc.write_project_file("north.hist", b"hist")
        boinc.write_client_state(
            workunits=[{
                "name": "de_nbody_cli_1",
                "command_line": "-f nbody_parameters.lua -h histogram.txt --seed 1 -np 2 -p 1 2",
                "files": [("nbody_parameters.lua", "erkal.lua"), ("histogram.txt", "north.hist")],
            }],
            results=[{"name": "de_nbody_cli_1_0", "wu_name": "de_nbody_cli_1", "received_time": t0}],
        )
        db = self.tmp_path / "cli.sqlite"
        # Default invocation without subcommand defaults to snapshot!
        rc1 = mw_dup_monitor.main(["--host", "cli-pc", "--boinc-dir", str(boinc.root), "--db", str(db)])
        self.assertEqual(rc1, 0)
        # Foreground watch with max-polls=2, interval=1.0
        rc2 = mw_dup_monitor.main([
            "watch", "--host", "cli-pc", "--boinc-dir", str(boinc.root),
            "--db", str(db), "--interval", "1.0", "--max-polls", "2", "--quiet",
        ])
        self.assertEqual(rc2, 0)
        conn = open_db(db)
        sessions = conn.execute("SELECT mode, polls_total, xml_skipped_unchanged FROM watch_sessions ORDER BY started_ts").fetchall()
        conn.close()
        self.assertEqual(len(sessions), 2)
        self.assertEqual(sessions[0]["mode"], "snapshot")
        self.assertEqual(sessions[1]["mode"], "watch")
        self.assertEqual(sessions[1]["polls_total"], 2)
        self.assertEqual(sessions[1]["xml_skipped_unchanged"], 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
