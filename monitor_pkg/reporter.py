"""Human-readable summary reports and structured CSV exports."""

from __future__ import annotations

import csv
import datetime
from pathlib import Path
from typing import List, Optional

from .analyzer import AnalysisReport, CacheSimSummary, DuplicateMetrics
from .constants import CREDITS_TEXT


def _fmt_ts(ts: Optional[float]) -> str:
    if ts is None:
        return "n/a"
    return datetime.datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S")


def _fmt_sec(sec: float) -> str:
    if sec < 60.0:
        return f"{sec:.1f}s"
    if sec < 3600.0:
        return f"{sec / 60.0:.1f}m ({sec:.0f}s)"
    return f"{sec / 3600.0:.2f}h ({sec:.0f}s)"


def _fmt_pct(val: Optional[float]) -> str:
    if val is None:
        return "n/a"
    return f"{val:.2f}%"


def _fmt_cache_size(cs: Optional[int]) -> str:
    return "unlimited" if cs is None else str(cs)


def _dup_pct(add_copies: int, classified: int) -> str:
    if classified <= 0:
        return "n/a"
    return f"{(add_copies / classified * 100.0):.2f}%"


def _format_metrics_table(rows: List[DuplicateMetrics], include_host: bool = True) -> List[str]:
    lines: List[str] = []
    if include_host:
        lines.append(
            "| Host | Campaign | Distinct WUs | Classified | Unclass. | BOINC Replicas | "
            "Exact Distinct | Exact Repeat Grps | Exact Add'l Copies (%) | Exact Max Grp | "
            "Eff. Distinct | Eff. Repeat Grps | Eff. Add'l Copies (%) | Eff. Max Grp | Seed-Only Copies | "
            "Task CPU Sum | Task Elapsed Sum |"
        )
        lines.append("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    else:
        lines.append(
            "| Campaign | Distinct WUs | Classified | Unclass. | BOINC Replicas | Cross-Host WUs | "
            "Exact Distinct | Exact Repeat Grps | Exact Add'l Copies (%) | Exact Max Grp | "
            "Eff. Distinct | Eff. Repeat Grps | Eff. Add'l Copies (%) | Eff. Max Grp | Seed-Only Copies | "
            "Task CPU Sum | Task Elapsed Sum |"
        )
        lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")

    for r in rows:
        ex_str = f"{r.exact_additional_copies} ({_dup_pct(r.exact_additional_copies, r.classified_wus)})"
        ef_str = f"{r.effective_additional_copies} ({_dup_pct(r.effective_additional_copies, r.classified_wus)})"
        if include_host:
            lines.append(
                f"| {r.host_alias} | {r.campaign} | {r.distinct_wus} | {r.classified_wus} | "
                f"{r.unclassified_wus} | {r.boinc_replica_extra_observations} | "
                f"{r.exact_distinct_inputs} | {r.exact_repeat_groups} | {ex_str} | {r.exact_largest_group} | "
                f"{r.effective_distinct_inputs} | {r.effective_repeat_groups} | {ef_str} | {r.effective_largest_group} | "
                f"{r.seed_only_additional_copies} | {_fmt_sec(r.cpu_time_sec_sum)} | {_fmt_sec(r.elapsed_time_sec_sum)} |"
            )
        else:
            lines.append(
                f"| {r.campaign} | {r.distinct_wus} | {r.classified_wus} | "
                f"{r.unclassified_wus} | {r.boinc_replica_extra_observations} | {r.cross_host_replica_wus} | "
                f"{r.exact_distinct_inputs} | {r.exact_repeat_groups} | {ex_str} | {r.exact_largest_group} | "
                f"{r.effective_distinct_inputs} | {r.effective_repeat_groups} | {ef_str} | {r.effective_largest_group} | "
                f"{r.seed_only_additional_copies} | {_fmt_sec(r.cpu_time_sec_sum)} | {_fmt_sec(r.elapsed_time_sec_sum)} |"
            )
    return lines


def format_report_markdown(report: AnalysisReport) -> str:
    """Render a complete, human-readable Markdown summary report."""
    lines: List[str] = []
    now_str = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    lines.append("# MilkyWay@home N-Body Passive Duplicate Workunit Report")
    lines.append("")
    lines.append(f"- **Generated:** {now_str} (local time)")
    lines.append(f"- **Database:** `{report.db_path}`")
    lines.append(f"- **Hosts Included:** {', '.join(report.hosts) if report.hosts else '(none)'}")
    lines.append(f"- **Attribution:** {CREDITS_TEXT}")
    lines.append("")
    lines.append("> **Methodological Notes (Measurement Only)**")
    lines.append("> - Strictly passive read-only measurement. No results are cached or reused, and BOINC state is never modified.")
    lines.append("> - **Exact match**: identical app, version, all logical input file SHA-256 hashes, and exact ordered command-line tokens (including `--seed`, zero numeric tolerance).")
    lines.append("> - **Effective match**: substitutes fixed seed `34086709` *only* for the four reviewed byte-identical Lua scripts (`v1.96 Erkal`, `v1.96 Core 110k`, `v1.96 Core 40k`, `v1.97 Orbit Fitting`). Unknown or modified scripts retain their command-line seed. Effective matches identify candidate repeats and do not prove bit-identical cross-device/OS results.")
    lines.append("> - **BOINC replicas** (same project + full `wu_name`, on one host or across hosts) are collapsed first and never counted as duplicate proposals.")
    lines.append("> - **Local success does not imply server validation.** Local overlap does not reveal when the server generated jobs or whether a match existed elsewhere.")
    lines.append("> - **Task CPU Sum** and **Task Elapsed Sum** are sums across individual tasks; overlapping task elapsed times are **not** machine wall time.")
    lines.append("")

    # 1. Pooled Overview
    p = report.pooled_overall
    lines.append("## 1. Pooled Summary (All Hosts, BOINC Replicas Collapsed First)")
    lines.append("")
    lines.append(f"- **Distinct BOINC Workunits:** {p.distinct_wus} (Classified: {p.classified_wus}, Unclassified: {p.unclassified_wus})")
    lines.append(
        f"- **Total Task Observations:** {p.total_task_observations} "
        f"(BOINC replica extra observations: {p.boinc_replica_extra_observations}, "
        f"cross-host shared WUs: {p.cross_host_replica_wus})"
    )
    lines.append(
        f"- **Exact Command-Line Repeats:** {p.exact_distinct_inputs} distinct input sets, "
        f"{p.exact_repeat_groups} repeat groups, **{p.exact_additional_copies} additional copies** "
        f"({_dup_pct(p.exact_additional_copies, p.classified_wus)}), largest group = {p.exact_largest_group}"
    )
    lines.append(
        f"- **Effective (Reviewed Lua Fixed-Seed) Repeats:** {p.effective_distinct_inputs} distinct simulations, "
        f"{p.effective_repeat_groups} repeat groups, **{p.effective_additional_copies} additional copies** "
        f"({_dup_pct(p.effective_additional_copies, p.classified_wus)}), largest group = {p.effective_largest_group}"
    )
    lines.append(
        f"- **Seed-Only Matches (Effective minus Exact):** **{p.seed_only_additional_copies} additional copies** "
        f"across {p.seed_only_groups} seed-only repeat groups"
    )
    lines.append(
        f"- **Observed Task Runtimes (Summed Across Tasks, NOT Wall Time):** "
        f"CPU = {_fmt_sec(p.cpu_time_sec_sum)} | Elapsed = {_fmt_sec(p.elapsed_time_sec_sum)}"
    )
    lines.append(
        f"- **Additional-Copy Task Runtimes (Exact / Effective):** "
        f"CPU = {_fmt_sec(p.redundant_cpu_sec_exact)} / {_fmt_sec(p.redundant_cpu_sec_effective)} | "
        f"Elapsed = {_fmt_sec(p.redundant_elapsed_sec_exact)} / {_fmt_sec(p.redundant_elapsed_sec_effective)}"
    )
    lines.append("")

    if report.pooled_by_campaign:
        lines.append("### Pooled Breakdown by Campaign")
        lines.append("")
        lines.extend(_format_metrics_table(report.pooled_by_campaign, include_host=False))
        lines.append("")

    # 2. Per-Host & Per-Campaign Breakdown
    lines.append("## 2. Breakdown by Host and Campaign")
    lines.append("")
    if report.by_host:
        lines.append("### Per-Host Totals")
        lines.append("")
        lines.extend(_format_metrics_table(report.by_host, include_host=True))
        lines.append("")
    if report.by_host_campaign:
        lines.append("### Per-Host, Per-Campaign Breakdown")
        lines.append("")
        lines.extend(_format_metrics_table(report.by_host_campaign, include_host=True))
        lines.append("")

    # 3. Sample Coverage & Missed Tasks
    lines.append("## 3. Sample Coverage and Missed Tasks")
    lines.append("")
    lines.append(
        "| Host | Platform | Sessions | Monitoring Window | Polls (XML Reads / Skipped / Retries / Errs) | "
        "Tasks Observed | Missed in Window (Active / Gap) | Coverage | Historical Job-Log (Pre-Monitor) | Sched Got Tasks |"
    )
    lines.append("|---|---|---:|---|---|---:|---:|---:|---:|---:|")
    for c in report.coverage_by_host:
        win = f"{_fmt_ts(c.monitoring_start_ts)} -> {_fmt_ts(c.monitoring_end_ts)}"
        polls = f"{c.polls_total} ({c.xml_reads}/{c.xml_skipped_unchanged}/{c.xml_retries}/{c.xml_errors})"
        missed_s = f"{c.missed_tasks_in_window} ({c.missed_during_active_session}/{c.missed_between_sessions})"
        lines.append(
            f"| {c.host_alias} | {c.platform or 'n/a'} | {c.sessions_count} | {win} | {polls} | "
            f"{c.tasks_observed_client_state} | {missed_s} | {_fmt_pct(c.coverage_pct)} | "
            f"{c.job_log_historical_before_monitoring} | {c.sched_got_tasks_in_window} |"
        )
    lines.append("")
    lines.append(
        "_Note: Historical `job_log` entries prior to monitoring start lack command lines and cannot be matched; "
        "they are reported separately from in-window missed tasks._"
    )
    lines.append("")

    # 4. Receipt-Time State Classification
    lines.append("## 4. Receipt-Time State Classification (Per Host)")
    lines.append("")
    lines.append(
        "| Host | Key Mode | Distinct WUs | Classified | Prior Local Success | Outstanding Match Only | "
        "Prior Error Only | Unknown History Total (First Observed / Ambiguous / Unclassified) |"
    )
    lines.append("|---|---|---:|---:|---:|---:|---:|---:|")
    for r in report.receipts:
        unk_detail = (
            f"{r.unknown_history} "
            f"({r.unknown_first_observed_local}/{r.unknown_ambiguous_timing}/{r.unclassified_wus})"
        )
        lines.append(
            f"| {r.host_alias} | {r.key_mode} | {r.total_wus} | {r.classified_wus} | "
            f"{r.prior_local_success} | {r.outstanding_match_only} | "
            f"{r.prior_error_only} | {unk_detail} |"
        )
    lines.append("")

    # 5. Simulated Local Cache at First Task Start
    lines.append("## 5. Simulated Local Cache at First Task Start (Sizes: 10, 50, 100, 500, Unlimited)")
    lines.append("")
    lines.append(
        "_Scoped per host and per BOINC application type (`app_name + version_num`) using only earlier "
        "confirmed local successes of a different workunit. Same-WU starts/retries never count as hits; "
        "missing or ambiguous start times are tracked separately as unknown._"
    )
    lines.append("")
    if report.cache_simulations:
        lines.append(
            "| Host | App Type | Key Mode | Cache Size | Eligible Starts | Not Yet Started | Unknown Timing | "
            "Potential Hits | Hit Rate (Eligible) | From Prior Success at Receipt | "
            "Arrived Outstanding -> Hit by Launch | Capacity Evictions | Hit Task CPU Sum | Hit Task Elapsed Sum |"
        )
        lines.append("|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
        for s in report.cache_simulations:
            lines.append(
                f"| {s.host_alias} | {s.app_type} | {s.key_mode} | {_fmt_cache_size(s.cache_size)} | "
                f"{s.eligible_starts} | {s.not_yet_started} | {s.unknown_start_timing} | {s.hits} | "
                f"{_fmt_pct(s.hit_rate_eligible_pct)} | {s.hits_prior_success_at_receipt} | "
                f"{s.hits_arrived_while_outstanding} | {s.capacity_evictions} | "
                f"{_fmt_sec(s.potential_saved_cpu_sec)} | {_fmt_sec(s.potential_saved_elapsed_sec)} |"
            )
        lines.append("")
    else:
        lines.append("_No classified workunits available for cache simulation yet._")
        lines.append("")

    # 6. Top Repeat Groups (Audit Evidence)
    lines.append("## 6. Top Repeat Groups (Pooled Audit Evidence)")
    lines.append("")
    for label, groups in (
        ("Effective (Lua Fixed-Seed) Repeat Groups", report.top_groups_pooled_effective),
        ("Exact Command-Line Repeat Groups", report.top_groups_pooled_exact),
    ):
        lines.append(f"### {label}")
        lines.append("")
        if not groups:
            lines.append("_No repeat groups observed in this mode._")
            lines.append("")
            continue
        lines.append(
            "| Key Prefix | Campaign | Group Size | Add'l Copies | Distinct Exact Keys | Seed-Only? | "
            "Hosts | Distinct Orig. Seeds | Sample WU Names |"
        )
        lines.append("|---|---|---:|---:|---:|---|---|---:|---|")
        for g in groups[:15]:
            samples = ", ".join(g.sample_wu_names[:3])
            if len(g.sample_wu_names) > 3:
                samples += ", ..."
            lines.append(
                f"| `{g.signature_key[:12]}` | {g.campaign} | {g.group_size} | {g.additional_copies} | "
                f"{g.distinct_exact_keys} | {'YES' if g.is_seed_only_group else 'no'} | "
                f"{', '.join(g.hosts)} | {len(g.original_seeds)} | `{samples}` |"
            )
        lines.append("")

    # 7. Executable & Build Metadata
    if report.build_metadata:
        lines.append("## 7. Observed Executable and Build Metadata")
        lines.append("")
        lines.append("| Host | App | Ver | Campaign | Executable | Exec SHA-256 (prefix) | Build Tag | Distinct WUs |")
        lines.append("|---|---|---|---|---|---|---|---:|")
        for b in report.build_metadata:
            sha_p = (b["exec_sha256"][:12] if b["exec_sha256"] else "n/a")
            lines.append(
                f"| {b['host_alias']} | {b['app_name'] or 'n/a'} | {b['version_num'] or 'n/a'} | "
                f"{b['campaign']} | {b['exec_file_name'] or 'n/a'} | `{sha_p}` | "
                f"{b['build_tag'] or 'n/a'} | {b['distinct_wus']} |"
            )
        lines.append("")

    return "\n".join(lines)


def export_csv_reports(report: AnalysisReport, output_dir: Path) -> List[Path]:
    """Export all structured CSV tables into output_dir."""
    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    written: List[Path] = []

    # 1. summary_overview.csv
    p1 = out_dir / "summary_overview.csv"
    all_metrics = (
        [report.pooled_overall]
        + report.pooled_by_campaign
        + report.by_host
        + report.by_host_campaign
    )
    with open(p1, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow([
            "scope_label", "host_alias", "campaign", "distinct_wus", "classified_wus",
            "unclassified_wus", "total_task_observations", "boinc_replica_extra_observations",
            "cross_host_replica_wus",
            "exact_distinct_inputs", "exact_repeat_groups", "exact_additional_copies", "exact_largest_group",
            "effective_distinct_inputs", "effective_repeat_groups", "effective_additional_copies", "effective_largest_group",
            "seed_only_additional_copies", "seed_only_groups",
            "task_cpu_time_sec_sum", "task_elapsed_time_sec_sum",
            "redundant_cpu_sec_exact", "redundant_elapsed_sec_exact",
            "redundant_cpu_sec_effective", "redundant_elapsed_sec_effective",
        ])
        for m in all_metrics:
            w.writerow([
                m.scope_label, m.host_alias, m.campaign, m.distinct_wus, m.classified_wus,
                m.unclassified_wus, m.total_task_observations, m.boinc_replica_extra_observations,
                m.cross_host_replica_wus,
                m.exact_distinct_inputs, m.exact_repeat_groups, m.exact_additional_copies, m.exact_largest_group,
                m.effective_distinct_inputs, m.effective_repeat_groups, m.effective_additional_copies, m.effective_largest_group,
                m.seed_only_additional_copies, m.seed_only_groups,
                f"{m.cpu_time_sec_sum:.3f}", f"{m.elapsed_time_sec_sum:.3f}",
                f"{m.redundant_cpu_sec_exact:.3f}", f"{m.redundant_elapsed_sec_exact:.3f}",
                f"{m.redundant_cpu_sec_effective:.3f}", f"{m.redundant_elapsed_sec_effective:.3f}",
            ])
    written.append(p1)

    # 2. workunits.csv
    p2 = out_dir / "workunits.csv"
    cs_cols = [_fmt_cache_size(cs) for cs in report.cache_sizes]
    with open(p2, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(
            [
                "host_alias", "project_key", "wu_name", "task_count", "task_names",
                "app_name", "version_num", "campaign", "classification_status",
                "classification_reason", "exact_key", "effective_key",
                "original_seed", "effective_seed", "seed_override_applied", "lua_profile",
                "received_ts", "first_start_ts", "first_start_source",
                "success_finish_ts", "error_finish_ts", "outcome",
                "task_cpu_time_sec", "task_elapsed_time_sec",
                "exec_file_name", "build_tag",
                "receipt_state_exact", "receipt_substate_exact",
                "receipt_state_effective", "receipt_substate_effective",
            ]
            + [f"exact_cache_{c}" for c in cs_cols]
            + [f"effective_cache_{c}" for c in cs_cols]
        )
        for hw in report.host_workunits:
            def _b(v: Optional[bool]) -> str:
                if v is None:
                    return "unknown"
                return "hit" if v else "miss"

            w.writerow(
                [
                    hw.host_alias, hw.project_key, hw.wu_name, len(hw.task_names), ";".join(hw.task_names),
                    hw.app_name or "", hw.version_num or "", hw.campaign, hw.classification_status,
                    hw.classification_reason or "", hw.exact_key or "", hw.effective_key or "",
                    hw.original_seed or "", hw.effective_seed or "", int(hw.seed_override_applied), hw.lua_profile or "",
                    "" if hw.received_ts is None else f"{hw.received_ts:.3f}",
                    "" if hw.first_start_ts is None else f"{hw.first_start_ts:.3f}",
                    hw.first_start_source or "",
                    "" if hw.success_finish_ts is None else f"{hw.success_finish_ts:.3f}",
                    "" if hw.error_finish_ts is None else f"{hw.error_finish_ts:.3f}",
                    hw.outcome,
                    f"{hw.cpu_time_sec:.3f}", f"{hw.elapsed_time_sec:.3f}",
                    hw.exec_file_name or "", hw.build_tag or "",
                    hw.receipt_state_exact, hw.receipt_substate_exact,
                    hw.receipt_state_effective, hw.receipt_substate_effective,
                ]
                + [_b(hw.cache_hits_exact.get(cs)) for cs in report.cache_sizes]
                + [_b(hw.cache_hits_effective.get(cs)) for cs in report.cache_sizes]
            )
    written.append(p2)

    # 3. cache_simulation.csv
    p3 = out_dir / "cache_simulation.csv"
    with open(p3, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow([
            "host_alias", "app_type", "key_mode", "cache_size", "total_classified_wus",
            "eligible_starts", "not_yet_started", "unknown_start_timing", "hits", "misses",
            "hits_prior_success_at_receipt", "hits_arrived_while_outstanding",
            "hits_other_receipt_state", "capacity_evictions", "hit_rate_eligible_pct",
            "potential_saved_cpu_sec", "potential_saved_elapsed_sec",
        ])
        for s in report.cache_simulations:
            w.writerow([
                s.host_alias, s.app_type, s.key_mode, _fmt_cache_size(s.cache_size),
                s.total_classified_wus, s.eligible_starts, s.not_yet_started, s.unknown_start_timing,
                s.hits, s.misses, s.hits_prior_success_at_receipt,
                s.hits_arrived_while_outstanding, s.hits_other_receipt_state,
                s.capacity_evictions,
                "" if s.hit_rate_eligible_pct is None else f"{s.hit_rate_eligible_pct:.4f}",
                f"{s.potential_saved_cpu_sec:.3f}", f"{s.potential_saved_elapsed_sec:.3f}",
            ])
    written.append(p3)

    # 4. duplicate_groups.csv
    p4 = out_dir / "duplicate_groups.csv"
    with open(p4, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow([
            "scope", "key_mode", "signature_key", "campaign", "app_name", "version_num",
            "group_size", "additional_copies", "distinct_exact_keys", "is_seed_only_group",
            "hosts", "original_seeds", "effective_seed", "sample_wu_names",
            "task_cpu_time_sec_sum", "task_elapsed_time_sec_sum",
        ])
        for g in report.top_groups_pooled_exact + report.top_groups_pooled_effective:
            w.writerow([
                g.scope, g.key_mode, g.signature_key, g.campaign, g.app_name or "", g.version_num or "",
                g.group_size, g.additional_copies, g.distinct_exact_keys, int(g.is_seed_only_group),
                ";".join(g.hosts), ";".join(g.original_seeds), g.effective_seed or "",
                ";".join(g.sample_wu_names),
                f"{g.total_cpu_sec:.3f}", f"{g.total_elapsed_sec:.3f}",
            ])
    written.append(p4)

    # 5. coverage_summary.csv & missed_tasks.csv
    p5 = out_dir / "coverage_summary.csv"
    with open(p5, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow([
            "host_alias", "platform", "sessions_count", "monitoring_start_ts", "monitoring_end_ts",
            "polls_total", "xml_reads", "xml_skipped_unchanged", "xml_retries", "xml_errors",
            "tasks_observed_client_state", "distinct_wus_observed", "classified_wus", "unclassified_wus",
            "job_log_total", "job_log_historical_before_monitoring", "job_log_in_window",
            "missed_tasks_in_window", "missed_during_active_session", "missed_between_sessions",
            "coverage_pct", "sched_got_tasks_in_window",
        ])
        for c in report.coverage_by_host:
            w.writerow([
                c.host_alias, c.platform or "", c.sessions_count,
                "" if c.monitoring_start_ts is None else f"{c.monitoring_start_ts:.3f}",
                "" if c.monitoring_end_ts is None else f"{c.monitoring_end_ts:.3f}",
                c.polls_total, c.xml_reads, c.xml_skipped_unchanged, c.xml_retries, c.xml_errors,
                c.tasks_observed_client_state, c.distinct_wus_observed, c.classified_wus, c.unclassified_wus,
                c.job_log_total, c.job_log_historical_before_monitoring, c.job_log_in_window,
                c.missed_tasks_in_window, c.missed_during_active_session, c.missed_between_sessions,
                "" if c.coverage_pct is None else f"{c.coverage_pct:.4f}",
                c.sched_got_tasks_in_window,
            ])
    written.append(p5)

    p6 = out_dir / "missed_tasks.csv"
    with open(p6, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow([
            "host_alias", "task_name", "source", "event_ts",
            "during_active_session", "exit_status", "cpu_time_sec", "elapsed_time_sec",
        ])
        for c in report.coverage_by_host:
            for m in c.missed_task_details:
                w.writerow([
                    m["host_alias"], m["task_name"], m["source"], f"{m['event_ts']:.3f}",
                    int(m["during_active_session"]),
                    "" if m["exit_status"] is None else m["exit_status"],
                    "" if m["cpu_time_sec"] is None else f"{m['cpu_time_sec']:.3f}",
                    "" if m["elapsed_time_sec"] is None else f"{m['elapsed_time_sec']:.3f}",
                ])
    written.append(p6)

    # 6. receipt_states.csv
    p7 = out_dir / "receipt_states.csv"
    with open(p7, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow([
            "host_alias", "key_mode", "total_wus", "classified_wus", "unclassified_wus",
            "prior_local_success", "outstanding_match_only", "prior_error_only",
            "unknown_history_total", "unknown_first_observed_local", "unknown_ambiguous_timing",
        ])
        for r in report.receipts:
            w.writerow([
                r.host_alias, r.key_mode, r.total_wus, r.classified_wus, r.unclassified_wus,
                r.prior_local_success, r.outstanding_match_only, r.prior_error_only,
                r.unknown_history, r.unknown_first_observed_local, r.unknown_ambiguous_timing,
            ])
    written.append(p7)

    return written
