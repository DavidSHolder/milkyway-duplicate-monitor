"""Duplicate workunit, receipt-state, coverage, and simulated cache analyzer."""

from __future__ import annotations

import sqlite3
from collections import OrderedDict, defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

from .constants import DEFAULT_CACHE_SIZES
from .db import open_db


@dataclass
class HostWorkunit:
    """Consolidated view of one BOINC workunit on one host (collapsing task replicas)."""

    host_alias: str
    project_key: str
    wu_name: str
    task_names: List[str]
    app_name: Optional[str]
    version_num: Optional[str]
    campaign: str
    exec_file_name: Optional[str]
    exec_sha256: Optional[str]
    build_tag: Optional[str]
    classification_status: str
    classification_reason: Optional[str]
    exact_key: Optional[str]
    effective_key: Optional[str]
    original_seed: Optional[str]
    effective_seed: Optional[str]
    seed_override_applied: bool
    lua_profile: Optional[str]
    received_ts: Optional[float]
    first_seen_ts: float
    last_seen_ts: float
    first_start_ts: Optional[float]
    first_start_source: Optional[str]
    first_start_seq: Optional[int]
    start_window_lo: Optional[float]
    start_window_hi: Optional[float]
    success_finish_ts: Optional[float]
    success_finish_seq: Optional[int]
    error_finish_ts: Optional[float]
    terminal_finish_ts: Optional[float]
    outcome: str
    cpu_time_sec: float
    elapsed_time_sec: float
    # Populated during receipt & cache analysis:
    receipt_state_exact: str = "unknown_history"
    receipt_substate_exact: str = "unknown"
    receipt_state_effective: str = "unknown_history"
    receipt_substate_effective: str = "unknown"
    cache_hits_exact: Dict[Optional[int], Optional[bool]] = field(default_factory=dict)
    cache_hits_effective: Dict[Optional[int], Optional[bool]] = field(default_factory=dict)

    @property
    def app_type(self) -> str:
        app = self.app_name or "unknown_app"
        ver = self.version_num or "?"
        return f"{app} v{ver}"

    @property
    def is_classified(self) -> bool:
        return self.classification_status == "classified" and self.exact_key is not None and self.effective_key is not None


@dataclass
class PooledWorkunit:
    """One BOINC workunit collapsed across all hosts by (project_key, wu_name)."""

    project_key: str
    wu_name: str
    hosts: List[str]
    task_observations: int
    app_name: Optional[str]
    version_num: Optional[str]
    campaign: str
    classification_status: str
    exact_key: Optional[str]
    effective_key: Optional[str]
    original_seeds: List[str]
    effective_seed: Optional[str]
    seed_override_applied: bool
    lua_profile: Optional[str]
    earliest_received_ts: Optional[float]
    cpu_time_sec_sum: float
    elapsed_time_sec_sum: float

    @property
    def is_classified(self) -> bool:
        return self.classification_status == "classified" and self.exact_key is not None and self.effective_key is not None


@dataclass
class DuplicateMetrics:
    scope_label: str
    host_alias: str
    campaign: str
    distinct_wus: int
    classified_wus: int
    unclassified_wus: int
    total_task_observations: int
    boinc_replica_extra_observations: int
    cross_host_replica_wus: int
    exact_distinct_inputs: int
    exact_repeat_groups: int
    exact_additional_copies: int
    exact_largest_group: int
    effective_distinct_inputs: int
    effective_repeat_groups: int
    effective_additional_copies: int
    effective_largest_group: int
    seed_only_additional_copies: int
    seed_only_groups: int
    cpu_time_sec_sum: float
    elapsed_time_sec_sum: float
    redundant_cpu_sec_exact: float
    redundant_elapsed_sec_exact: float
    redundant_cpu_sec_effective: float
    redundant_elapsed_sec_effective: float


@dataclass
class CoverageReport:
    host_alias: str
    platform: Optional[str]
    sessions_count: int
    monitoring_start_ts: Optional[float]
    monitoring_end_ts: Optional[float]
    polls_total: int
    xml_reads: int
    xml_skipped_unchanged: int
    xml_retries: int
    xml_errors: int
    tasks_observed_client_state: int
    distinct_wus_observed: int
    classified_wus: int
    unclassified_wus: int
    job_log_total: int
    job_log_historical_before_monitoring: int
    job_log_in_window: int
    missed_tasks_in_window: int
    missed_during_active_session: int
    missed_between_sessions: int
    coverage_pct: Optional[float]
    sched_got_tasks_in_window: int
    missed_task_details: List[Dict[str, Any]] = field(default_factory=list)


@dataclass
class ReceiptSummary:
    host_alias: str
    key_mode: str  # "exact" or "effective"
    total_wus: int
    classified_wus: int
    unclassified_wus: int
    prior_local_success: int
    outstanding_match_only: int
    prior_error_only: int
    unknown_history: int
    unknown_first_observed_local: int
    unknown_ambiguous_timing: int


@dataclass
class CacheSimSummary:
    host_alias: str
    app_type: str  # e.g. "milkyway_nbody v196" or "ALL_TYPES_SUM"
    key_mode: str  # "exact" or "effective"
    cache_size: Optional[int]  # None means unlimited
    total_classified_wus: int
    eligible_starts: int
    not_yet_started: int
    unknown_start_timing: int
    hits: int
    misses: int
    hits_prior_success_at_receipt: int
    hits_arrived_while_outstanding: int
    hits_other_receipt_state: int
    capacity_evictions: int
    hit_rate_eligible_pct: Optional[float]
    potential_saved_cpu_sec: float
    potential_saved_elapsed_sec: float


@dataclass
class DuplicateGroupDetail:
    scope: str  # "pooled" or host_alias
    key_mode: str  # "exact" or "effective"
    signature_key: str
    campaign: str
    app_name: Optional[str]
    version_num: Optional[str]
    group_size: int
    additional_copies: int
    distinct_exact_keys: int
    is_seed_only_group: bool
    hosts: List[str]
    original_seeds: List[str]
    effective_seed: Optional[str]
    sample_wu_names: List[str]
    total_cpu_sec: float
    total_elapsed_sec: float


@dataclass
class AnalysisReport:
    db_path: str
    hosts: List[str]
    cache_sizes: Tuple[Optional[int], ...]
    pooled_overall: DuplicateMetrics
    pooled_by_campaign: List[DuplicateMetrics]
    by_host: List[DuplicateMetrics]
    by_host_campaign: List[DuplicateMetrics]
    coverage_by_host: List[CoverageReport]
    receipts: List[ReceiptSummary]
    cache_simulations: List[CacheSimSummary]
    top_groups_pooled_exact: List[DuplicateGroupDetail]
    top_groups_pooled_effective: List[DuplicateGroupDetail]
    host_workunits: List[HostWorkunit]
    build_metadata: List[Dict[str, Any]]


def _consolidate_host_workunits(task_rows: Sequence[sqlite3.Row]) -> List[HostWorkunit]:
    grouped: Dict[Tuple[str, str, str], List[sqlite3.Row]] = defaultdict(list)
    for row in task_rows:
        grouped[(row["host_alias"], row["project_key"], row["wu_name"])].append(row)

    out: List[HostWorkunit] = []
    for (host_alias, project_key, wu_name), rows in sorted(grouped.items()):
        # Prefer a classified row as canonical metadata source
        classified_rows = [r for r in rows if r["classification_status"] == "classified"]
        rep = classified_rows[0] if classified_rows else rows[0]

        task_names = sorted({r["task_name"] for r in rows})
        rec_times = [r["received_time"] for r in rows if r["received_time"] is not None]
        received_ts = min(rec_times) if rec_times else None
        first_seen = min(r["first_seen_ts"] for r in rows if r["first_seen_ts"] is not None)
        last_seen = max(r["last_seen_ts"] for r in rows if r["last_seen_ts"] is not None)

        # Pick earliest reliable first start: stdoutdae_start beats client_state_transition
        start_candidates_sd = [
            (r["first_start_ts"], r["first_start_seq"] if r["first_start_seq"] is not None else 0, r)
            for r in rows
            if r["first_start_source"] == "stdoutdae_start" and r["first_start_ts"] is not None
        ]
        start_candidates_tr = [
            (r["first_start_ts"], r)
            for r in rows
            if r["first_start_source"] == "client_state_transition" and r["first_start_ts"] is not None
        ]
        if start_candidates_sd:
            start_candidates_sd.sort(key=lambda x: (x[0], x[1]))
            first_start_ts, first_start_seq, srow = start_candidates_sd[0]
            first_start_source = "stdoutdae_start"
            start_window_lo = None
            start_window_hi = None
        elif start_candidates_tr:
            start_candidates_tr.sort(key=lambda x: x[0])
            first_start_ts, srow = start_candidates_tr[0]
            first_start_source = "client_state_transition"
            first_start_seq = None
            start_window_lo = srow["start_window_lo"]
            start_window_hi = srow["start_window_hi"]
        else:
            first_start_ts = None
            first_start_source = None
            first_start_seq = None
            start_window_lo = None
            start_window_hi = None

        # Finishes
        succ_rows = [
            (r["finish_ts"], r["finish_seq"], r)
            for r in rows
            if r["outcome"] == "success" and r["finish_ts"] is not None
        ]
        if succ_rows:
            succ_rows.sort(key=lambda x: (x[0], x[1] if x[1] is not None else 10**9))
            success_finish_ts = succ_rows[0][0]
            success_finish_seq = succ_rows[0][1]
        else:
            success_finish_ts = None
            success_finish_seq = None

        err_rows = [
            r["finish_ts"]
            for r in rows
            if r["outcome"] in ("error", "aborted") and r["finish_ts"] is not None
        ]
        error_finish_ts = min(err_rows) if err_rows else None

        term_ts_list = [t for t in (success_finish_ts, error_finish_ts) if t is not None]
        terminal_finish_ts = min(term_ts_list) if term_ts_list else None

        outcomes = {r["outcome"] for r in rows}
        if "success" in outcomes:
            outcome = "success"
        elif "error" in outcomes:
            outcome = "error"
        elif "aborted" in outcomes:
            outcome = "aborted"
        elif "running" in outcomes:
            outcome = "running"
        elif "queued" in outcomes:
            outcome = "queued"
        else:
            outcome = "in_progress"

        cpu_sum = sum((r["cpu_time_sec"] or 0.0) for r in rows)
        el_sum = sum((r["elapsed_time_sec"] or 0.0) for r in rows)

        build_tag = next((r["build_tag"] for r in rows if r["build_tag"]), None)
        exec_file = next((r["exec_file_name"] for r in rows if r["exec_file_name"]), None)
        exec_sha = next((r["exec_sha256"] for r in rows if r["exec_sha256"]), None)

        out.append(
            HostWorkunit(
                host_alias=host_alias,
                project_key=project_key,
                wu_name=wu_name,
                task_names=task_names,
                app_name=rep["app_name"],
                version_num=rep["version_num"],
                campaign=rep["campaign"],
                exec_file_name=exec_file,
                exec_sha256=exec_sha,
                build_tag=build_tag,
                classification_status=rep["classification_status"],
                classification_reason=rep["classification_reason"],
                exact_key=rep["exact_key"],
                effective_key=rep["effective_key"],
                original_seed=rep["original_seed"],
                effective_seed=rep["effective_seed"],
                seed_override_applied=bool(rep["seed_override_applied"]),
                lua_profile=rep["lua_profile"],
                received_ts=received_ts,
                first_seen_ts=first_seen,
                last_seen_ts=last_seen,
                first_start_ts=first_start_ts,
                first_start_source=first_start_source,
                first_start_seq=first_start_seq,
                start_window_lo=start_window_lo,
                start_window_hi=start_window_hi,
                success_finish_ts=success_finish_ts,
                success_finish_seq=success_finish_seq,
                error_finish_ts=error_finish_ts,
                terminal_finish_ts=terminal_finish_ts,
                outcome=outcome,
                cpu_time_sec=cpu_sum,
                elapsed_time_sec=el_sum,
            )
        )
    return out


def _consolidate_pooled_workunits(host_wus: Sequence[HostWorkunit]) -> List[PooledWorkunit]:
    """Collapse identical (project_key, wu_name) across hosts first."""
    grouped: Dict[Tuple[str, str], List[HostWorkunit]] = defaultdict(list)
    for hw in host_wus:
        grouped[(hw.project_key, hw.wu_name)].append(hw)

    out: List[PooledWorkunit] = []
    for (proj_key, wu_name), items in sorted(grouped.items()):
        classified = [i for i in items if i.is_classified]
        rep = classified[0] if classified else items[0]
        hosts = sorted({i.host_alias for i in items})
        task_obs = sum(len(i.task_names) for i in items)
        orig_seeds = sorted({i.original_seed for i in items if i.original_seed is not None})
        rec_ts = [i.received_ts for i in items if i.received_ts is not None]
        out.append(
            PooledWorkunit(
                project_key=proj_key,
                wu_name=wu_name,
                hosts=hosts,
                task_observations=task_obs,
                app_name=rep.app_name,
                version_num=rep.version_num,
                campaign=rep.campaign,
                classification_status=rep.classification_status,
                exact_key=rep.exact_key,
                effective_key=rep.effective_key,
                original_seeds=orig_seeds,
                effective_seed=rep.effective_seed,
                seed_override_applied=rep.seed_override_applied,
                lua_profile=rep.lua_profile,
                earliest_received_ts=min(rec_ts) if rec_ts else None,
                cpu_time_sec_sum=sum(i.cpu_time_sec for i in items),
                elapsed_time_sec_sum=sum(i.elapsed_time_sec for i in items),
            )
        )
    return out


def _compute_duplicate_metrics(
    scope_label: str,
    host_alias: str,
    campaign: str,
    wus: Sequence[Any],  # PooledWorkunit or HostWorkunit
    is_pooled: bool,
) -> DuplicateMetrics:
    distinct_wus = len(wus)
    classified = [w for w in wus if w.is_classified]
    unclassified_wus = distinct_wus - len(classified)

    if is_pooled:
        total_obs = sum(w.task_observations for w in wus)
        cross_host = sum(1 for w in wus if len(w.hosts) >= 2)
        cpu_sum = sum(w.cpu_time_sec_sum for w in wus)
        el_sum = sum(w.elapsed_time_sec_sum for w in wus)
    else:
        total_obs = sum(len(w.task_names) for w in wus)
        cross_host = 0
        cpu_sum = sum(w.cpu_time_sec for w in wus)
        el_sum = sum(w.elapsed_time_sec for w in wus)

    boinc_replica_extra = max(0, total_obs - distinct_wus)

    exact_groups: Dict[str, List[Any]] = defaultdict(list)
    eff_groups: Dict[str, List[Any]] = defaultdict(list)
    for w in classified:
        assert w.exact_key is not None and w.effective_key is not None
        exact_groups[w.exact_key].append(w)
        eff_groups[w.effective_key].append(w)

    def _group_stats(groups: Dict[str, List[Any]]) -> Tuple[int, int, int, int, float, float]:
        distinct_inputs = len(groups)
        repeat_groups = sum(1 for g in groups.values() if len(g) >= 2)
        additional = sum(len(g) - 1 for g in groups.values() if len(g) >= 2)
        largest = max((len(g) for g in groups.values()), default=0)
        red_cpu = 0.0
        red_el = 0.0
        for g in groups.values():
            if len(g) < 2:
                continue
            # Sort by earliest received time / wu_name; keep first as primary, rest as additional
            def _sort_key(w: Any) -> Tuple[float, str]:
                t = w.earliest_received_ts if is_pooled else w.received_ts
                return (t if t is not None else float("inf"), w.wu_name)

            ordered = sorted(g, key=_sort_key)
            for dup in ordered[1:]:
                red_cpu += dup.cpu_time_sec_sum if is_pooled else dup.cpu_time_sec
                red_el += dup.elapsed_time_sec_sum if is_pooled else dup.elapsed_time_sec
        return distinct_inputs, repeat_groups, additional, largest, red_cpu, red_el

    ex_dist, ex_rep, ex_add, ex_max, ex_rcpu, ex_rel = _group_stats(exact_groups)
    ef_dist, ef_rep, ef_add, ef_max, ef_rcpu, ef_rel = _group_stats(eff_groups)

    seed_only_add = max(0, ef_add - ex_add)
    seed_only_groups = sum(
        1 for g in eff_groups.values() if len({w.exact_key for w in g}) >= 2
    )

    return DuplicateMetrics(
        scope_label=scope_label,
        host_alias=host_alias,
        campaign=campaign,
        distinct_wus=distinct_wus,
        classified_wus=len(classified),
        unclassified_wus=unclassified_wus,
        total_task_observations=total_obs,
        boinc_replica_extra_observations=boinc_replica_extra,
        cross_host_replica_wus=cross_host,
        exact_distinct_inputs=ex_dist,
        exact_repeat_groups=ex_rep,
        exact_additional_copies=ex_add,
        exact_largest_group=ex_max,
        effective_distinct_inputs=ef_dist,
        effective_repeat_groups=ef_rep,
        effective_additional_copies=ef_add,
        effective_largest_group=ef_max,
        seed_only_additional_copies=seed_only_add,
        seed_only_groups=seed_only_groups,
        cpu_time_sec_sum=cpu_sum,
        elapsed_time_sec_sum=el_sum,
        redundant_cpu_sec_exact=ex_rcpu,
        redundant_elapsed_sec_exact=ex_rel,
        redundant_cpu_sec_effective=ef_rcpu,
        redundant_elapsed_sec_effective=ef_rel,
    )


def _classify_receipts_for_host(
    host_alias: str,
    host_wus: Sequence[HostWorkunit],
    key_mode: str,
) -> ReceiptSummary:
    """Classify each WU's receipt-time state on a single host."""
    by_key: Dict[str, List[HostWorkunit]] = defaultdict(list)
    classified_count = 0
    unclassified_count = 0

    for hw in host_wus:
        key = hw.exact_key if key_mode == "exact" else hw.effective_key
        if hw.is_classified and key is not None:
            classified_count += 1
            by_key[key].append(hw)
        else:
            unclassified_count += 1
            if key_mode == "exact":
                hw.receipt_state_exact = "unknown_history"
                hw.receipt_substate_exact = "unclassified"
            else:
                hw.receipt_state_effective = "unknown_history"
                hw.receipt_substate_effective = "unclassified"

    c_prior_succ = 0
    c_outstanding = 0
    c_prior_err = 0
    c_unknown = 0
    c_first_obs = 0
    c_ambig = 0

    for key, members in by_key.items():
        for w in members:
            if w.received_ts is None:
                state = "unknown_history"
                sub = "missing_received_time"
                c_unknown += 1
                c_ambig += 1
            else:
                others = [o for o in members if o.wu_name != w.wu_name]
                has_prior_success = any(
                    o.success_finish_ts is not None and o.success_finish_ts <= w.received_ts
                    for o in others
                )
                has_outstanding = False
                has_prior_error = False
                has_ambiguous_other = False

                if not has_prior_success:
                    for o in others:
                        if o.received_ts is None:
                            has_ambiguous_other = True
                            continue
                        # Break identical-timestamp batch receipts deterministically by wu_name
                        if (o.received_ts, o.wu_name) < (w.received_ts, w.wu_name):
                            if o.terminal_finish_ts is None or o.terminal_finish_ts > w.received_ts:
                                has_outstanding = True
                            elif o.error_finish_ts is not None and o.error_finish_ts <= w.received_ts:
                                has_prior_error = True
                            else:
                                # Finished before receipt without clear success/error timestamp
                                has_ambiguous_other = True

                if has_prior_success:
                    state = "prior_local_success"
                    sub = "prior_local_success"
                    c_prior_succ += 1
                elif has_outstanding:
                    state = "outstanding_match_only"
                    sub = "outstanding_match_only"
                    c_outstanding += 1
                elif has_prior_error:
                    state = "prior_error_only"
                    sub = "prior_error_only"
                    c_prior_err += 1
                elif has_ambiguous_other:
                    state = "unknown_history"
                    sub = "ambiguous_other_timing"
                    c_unknown += 1
                    c_ambig += 1
                else:
                    state = "unknown_history"
                    sub = "first_observed_local"
                    c_unknown += 1
                    c_first_obs += 1

            if key_mode == "exact":
                w.receipt_state_exact = state
                w.receipt_substate_exact = sub
            else:
                w.receipt_state_effective = state
                w.receipt_substate_effective = sub

    return ReceiptSummary(
        host_alias=host_alias,
        key_mode=key_mode,
        total_wus=len(host_wus),
        classified_wus=classified_count,
        unclassified_wus=unclassified_count,
        prior_local_success=c_prior_succ,
        outstanding_match_only=c_outstanding,
        prior_error_only=c_prior_err,
        unknown_history=c_unknown + unclassified_count,
        unknown_first_observed_local=c_first_obs,
        unknown_ambiguous_timing=c_ambig,
    )


def _simulate_cache_for_host_app(
    host_alias: str,
    app_type: str,
    wus: Sequence[HostWorkunit],
    key_mode: str,
    cache_sizes: Sequence[Optional[int]],
) -> List[CacheSimSummary]:
    """Simulate last-K successful result caches at first task start on one host & app type.

    Rules enforced:
    - Only earlier confirmed local successes (outcome == 'success') of a DIFFERENT
      wu_name on the same host and same app type can satisfy a hit.
    - Retries / replicas of the same wu_name never hit against themselves.
    - Missing or ambiguous first-start timing is marked unknown and never counted as a hit.
    - Cache eviction uses LRU by distinct simulation key (most recently completed key kept).
    """
    classified = [w for w in wus if w.is_classified]
    if not classified:
        return []

    def get_key(w: HostWorkunit) -> str:
        k = w.exact_key if key_mode == "exact" else w.effective_key
        assert k is not None
        return k

    def get_receipt_state(w: HostWorkunit) -> str:
        return w.receipt_state_exact if key_mode == "exact" else w.receipt_state_effective

    # Collect all successful finish timestamps by key for ambiguity checks
    success_finishes_by_key: Dict[str, List[Tuple[float, Optional[int], str]]] = defaultdict(list)
    for w in classified:
        if w.success_finish_ts is not None:
            success_finishes_by_key[get_key(w)].append(
                (w.success_finish_ts, w.success_finish_seq, w.wu_name)
            )

    # Build event stream:
    # Tuple layout: (ts, has_seq_priority, seq_val, kind_priority, kind, HostWorkunit)
    # kind_priority: 0 for finish_success, 1 for first_start (only used when seq is both known & equal,
    # because ambiguous same-second ties without seq are excluded upfront).
    events: List[Tuple[float, int, int, str, HostWorkunit]] = []
    eligible_count = 0
    not_yet_started_count = 0
    unknown_timing_count = 0

    for w in classified:
        key = get_key(w)
        if w.success_finish_ts is not None:
            fseq = w.success_finish_seq if w.success_finish_seq is not None else 0
            events.append((w.success_finish_ts, fseq, 0, "finish", w))

        # Check start timing reliability
        if w.first_start_ts is None or w.first_start_source is None:
            if w.outcome == "queued":
                not_yet_started_count += 1
            else:
                unknown_timing_count += 1
            for cs in cache_sizes:
                (w.cache_hits_exact if key_mode == "exact" else w.cache_hits_effective)[cs] = None
            continue

        if w.first_start_source == "client_state_transition":
            lo = w.start_window_lo if w.start_window_lo is not None else w.first_start_ts
            hi = w.start_window_hi if w.start_window_hi is not None else w.first_start_ts
            ambiguous = any(
                other_wu != w.wu_name and lo <= fts <= hi
                for fts, _, other_wu in success_finishes_by_key.get(key, [])
            )
            if ambiguous:
                unknown_timing_count += 1
                for cs in cache_sizes:
                    (w.cache_hits_exact if key_mode == "exact" else w.cache_hits_effective)[cs] = None
                continue
            eligible_count += 1
            events.append((w.first_start_ts, 0, 1, "start", w))
        elif w.first_start_source == "stdoutdae_start":
            # Check for unsequenced same-second tie with a matching key's finish
            ambiguous_tie = False
            for fts, fseq, other_wu in success_finishes_by_key.get(key, []):
                if other_wu == w.wu_name:
                    continue
                if abs(fts - w.first_start_ts) < 1e-6 and (fseq is None or w.first_start_seq is None):
                    ambiguous_tie = True
                    break
            if ambiguous_tie:
                unknown_timing_count += 1
                for cs in cache_sizes:
                    (w.cache_hits_exact if key_mode == "exact" else w.cache_hits_effective)[cs] = None
                continue
            eligible_count += 1
            sseq = w.first_start_seq if w.first_start_seq is not None else 0
            events.append((w.first_start_ts, sseq, 1, "start", w))
        else:
            unknown_timing_count += 1
            for cs in cache_sizes:
                (w.cache_hits_exact if key_mode == "exact" else w.cache_hits_effective)[cs] = None

    events.sort(key=lambda e: (e[0], e[1], e[2]))

    # Track unlimited cache alongside requested sizes to identify capacity evictions
    all_sizes: List[Optional[int]] = list(cache_sizes)
    if None not in all_sizes:
        all_sizes.append(None)

    caches: Dict[Optional[int], "OrderedDict[str, Set[str]]"] = {cs: OrderedDict() for cs in all_sizes}
    hits = {cs: 0 for cs in all_sizes}
    misses = {cs: 0 for cs in all_sizes}
    hits_prior = {cs: 0 for cs in all_sizes}
    hits_outstanding = {cs: 0 for cs in all_sizes}
    hits_other = {cs: 0 for cs in all_sizes}
    evictions = {cs: 0 for cs in all_sizes}
    saved_cpu = {cs: 0.0 for cs in all_sizes}
    saved_el = {cs: 0.0 for cs in all_sizes}

    for _, _, _, kind, w in events:
        key = get_key(w)
        if kind == "finish":
            for cs, cache in caches.items():
                if key in cache:
                    cache[key].add(w.wu_name)
                    cache.move_to_end(key)
                else:
                    cache[key] = {w.wu_name}
                    if cs is not None and len(cache) > cs:
                        cache.popitem(last=False)
        else:
            # First start of w
            rstate = get_receipt_state(w)
            unlim_cache = caches[None]
            unlim_hit = key in unlim_cache and any(ow != w.wu_name for ow in unlim_cache[key])
            for cs in cache_sizes:
                cache = caches[cs]
                is_hit = key in cache and any(ow != w.wu_name for ow in cache[key])
                (w.cache_hits_exact if key_mode == "exact" else w.cache_hits_effective)[cs] = is_hit
                if is_hit:
                    hits[cs] += 1
                    saved_cpu[cs] += w.cpu_time_sec
                    saved_el[cs] += w.elapsed_time_sec
                    if rstate == "prior_local_success":
                        hits_prior[cs] += 1
                    elif rstate == "outstanding_match_only":
                        hits_outstanding[cs] += 1
                    else:
                        hits_other[cs] += 1
                else:
                    misses[cs] += 1
                    if cs is not None and unlim_hit:
                        evictions[cs] += 1

    summaries: List[CacheSimSummary] = []
    for cs in cache_sizes:
        rate = (hits[cs] / eligible_count * 100.0) if eligible_count > 0 else None
        summaries.append(
            CacheSimSummary(
                host_alias=host_alias,
                app_type=app_type,
                key_mode=key_mode,
                cache_size=cs,
                total_classified_wus=len(classified),
                eligible_starts=eligible_count,
                not_yet_started=not_yet_started_count,
                unknown_start_timing=unknown_timing_count,
                hits=hits[cs],
                misses=misses[cs],
                hits_prior_success_at_receipt=hits_prior[cs],
                hits_arrived_while_outstanding=hits_outstanding[cs],
                hits_other_receipt_state=hits_other[cs],
                capacity_evictions=evictions[cs],
                hit_rate_eligible_pct=rate,
                potential_saved_cpu_sec=saved_cpu[cs],
                potential_saved_elapsed_sec=saved_el[cs],
            )
        )
    return summaries


def _compute_coverage_for_host(
    conn: sqlite3.Connection,
    host_alias: str,
    platform_name: Optional[str],
    host_wus: Sequence[HostWorkunit],
) -> CoverageReport:
    sessions = conn.execute(
        "SELECT * FROM watch_sessions WHERE host_alias = ? ORDER BY started_ts ASC",
        (host_alias,),
    ).fetchall()
    task_rows = conn.execute(
        "SELECT task_name FROM tasks WHERE host_alias = ?",
        (host_alias,),
    ).fetchall()
    observed_tasks = {r["task_name"] for r in task_rows}

    mon_start = min((s["started_ts"] for s in sessions), default=None)
    mon_end = max((s["ended_ts"] for s in sessions), default=None)
    session_windows = [(s["started_ts"], s["ended_ts"]) for s in sessions]

    def in_any_session(ts: float) -> bool:
        return any(lo <= ts <= hi for lo, hi in session_windows)

    jl_rows = conn.execute(
        "SELECT task_name, finish_ts, exit_status, cpu_time_sec, elapsed_time_sec FROM job_log_entries WHERE host_alias = ? ORDER BY finish_ts ASC",
        (host_alias,),
    ).fetchall()
    ev_rows = conn.execute(
        "SELECT event_ts, event_type, task_name, task_count FROM event_log_entries WHERE host_alias = ? ORDER BY event_ts ASC",
        (host_alias,),
    ).fetchall()

    host_row = conn.execute(
        "SELECT pre_window_job_log_count FROM hosts WHERE host_alias = ?",
        (host_alias,),
    ).fetchone()
    pre_window_skipped = int(host_row["pre_window_job_log_count"]) if (host_row and host_row["pre_window_job_log_count"]) else 0

    jl_hist = pre_window_skipped
    jl_in_win = 0
    missed_map: Dict[str, Dict[str, Any]] = {}

    for r in jl_rows:
        fts = r["finish_ts"]
        tname = r["task_name"]
        if mon_start is not None and fts < mon_start:
            jl_hist += 1
            continue
        jl_in_win += 1
        if tname not in observed_tasks:
            missed_map[tname] = {
                "host_alias": host_alias,
                "task_name": tname,
                "source": "job_log",
                "event_ts": fts,
                "during_active_session": in_any_session(fts),
                "exit_status": r["exit_status"],
                "cpu_time_sec": r["cpu_time_sec"],
                "elapsed_time_sec": r["elapsed_time_sec"],
            }

    sched_got = 0
    for r in ev_rows:
        ets = r["event_ts"]
        etype = r["event_type"]
        if mon_start is not None and ets < mon_start:
            continue
        if etype == "sched_got_tasks" and r["task_count"] is not None:
            if in_any_session(ets):
                sched_got += int(r["task_count"])
        elif etype in ("start", "finish") and r["task_name"]:
            tname = r["task_name"]
            if tname not in observed_tasks and tname not in missed_map:
                missed_map[tname] = {
                    "host_alias": host_alias,
                    "task_name": tname,
                    "source": f"stdoutdae:{etype}",
                    "event_ts": ets,
                    "during_active_session": in_any_session(ets),
                    "exit_status": None,
                    "cpu_time_sec": None,
                    "elapsed_time_sec": None,
                }

    missed_details = sorted(missed_map.values(), key=lambda d: d["event_ts"])
    missed_active = sum(1 for d in missed_details if d["during_active_session"])
    missed_gap = len(missed_details) - missed_active

    denom = len(observed_tasks) + len(missed_details)
    cov_pct = (len(observed_tasks) / denom * 100.0) if denom > 0 else None

    return CoverageReport(
        host_alias=host_alias,
        platform=platform_name,
        sessions_count=len(sessions),
        monitoring_start_ts=mon_start,
        monitoring_end_ts=mon_end,
        polls_total=sum(s["polls_total"] for s in sessions),
        xml_reads=sum(s["xml_reads"] for s in sessions),
        xml_skipped_unchanged=sum(s["xml_skipped_unchanged"] for s in sessions),
        xml_retries=sum(s["xml_retries"] for s in sessions),
        xml_errors=sum(s["xml_errors"] for s in sessions),
        tasks_observed_client_state=len(observed_tasks),
        distinct_wus_observed=len(host_wus),
        classified_wus=sum(1 for w in host_wus if w.is_classified),
        unclassified_wus=sum(1 for w in host_wus if not w.is_classified),
        job_log_total=len(jl_rows) + pre_window_skipped,
        job_log_historical_before_monitoring=jl_hist,
        job_log_in_window=jl_in_win,
        missed_tasks_in_window=len(missed_details),
        missed_during_active_session=missed_active,
        missed_between_sessions=missed_gap,
        coverage_pct=cov_pct,
        sched_got_tasks_in_window=sched_got,
        missed_task_details=missed_details,
    )


def _extract_top_groups(
    pooled_wus: Sequence[PooledWorkunit],
    key_mode: str,
    limit: int = 25,
) -> List[DuplicateGroupDetail]:
    groups: Dict[str, List[PooledWorkunit]] = defaultdict(list)
    for w in pooled_wus:
        if not w.is_classified:
            continue
        k = w.exact_key if key_mode == "exact" else w.effective_key
        assert k is not None
        groups[k].append(w)

    details: List[DuplicateGroupDetail] = []
    for k, members in groups.items():
        if len(members) < 2:
            continue
        rep = members[0]
        distinct_ex = len({m.exact_key for m in members})
        all_hosts = sorted({h for m in members for h in m.hosts})
        all_seeds = sorted({s for m in members for s in m.original_seeds})
        wu_names = sorted(m.wu_name for m in members)
        details.append(
            DuplicateGroupDetail(
                scope="pooled",
                key_mode=key_mode,
                signature_key=k,
                campaign=rep.campaign,
                app_name=rep.app_name,
                version_num=rep.version_num,
                group_size=len(members),
                additional_copies=len(members) - 1,
                distinct_exact_keys=distinct_ex,
                is_seed_only_group=(key_mode == "effective" and distinct_ex >= 2),
                hosts=all_hosts,
                original_seeds=all_seeds,
                effective_seed=rep.effective_seed,
                sample_wu_names=wu_names[:5],
                total_cpu_sec=sum(m.cpu_time_sec_sum for m in members),
                total_elapsed_sec=sum(m.elapsed_time_sec_sum for m in members),
            )
        )
    details.sort(key=lambda d: (-d.group_size, d.campaign, d.signature_key))
    return details[:limit]


def analyze_database(
    db_path: Path,
    host_filter: Optional[str] = None,
    cache_sizes: Sequence[Optional[int]] = DEFAULT_CACHE_SIZES,
) -> AnalysisReport:
    """Run full offline duplicate, receipt, coverage, and cache analysis on a SQLite DB."""
    conn = open_db(db_path)
    try:
        if host_filter:
            host_rows = conn.execute(
                "SELECT * FROM hosts WHERE host_alias = ? ORDER BY host_alias ASC",
                (host_filter,),
            ).fetchall()
            task_rows = conn.execute(
                "SELECT * FROM tasks WHERE host_alias = ? ORDER BY host_alias, task_name",
                (host_filter,),
            ).fetchall()
        else:
            host_rows = conn.execute(
                "SELECT * FROM hosts ORDER BY host_alias ASC"
            ).fetchall()
            task_rows = conn.execute(
                "SELECT * FROM tasks ORDER BY host_alias, task_name"
            ).fetchall()

        hosts_platform = {r["host_alias"]: r["platform"] for r in host_rows}
        all_hosts = sorted(set(hosts_platform.keys()) | {r["host_alias"] for r in task_rows})

        host_wus = _consolidate_host_workunits(task_rows)
        pooled_wus = _consolidate_pooled_workunits(host_wus)

        # Pooled metrics (collapsed by (project_key, wu_name) first)
        pooled_overall = _compute_duplicate_metrics(
            "pooled", "ALL_HOSTS", "ALL_CAMPAIGNS", pooled_wus, is_pooled=True
        )
        pooled_by_camp_map: Dict[str, List[PooledWorkunit]] = defaultdict(list)
        for pw in pooled_wus:
            pooled_by_camp_map[pw.campaign].append(pw)
        pooled_by_campaign = [
            _compute_duplicate_metrics("pooled_campaign", "ALL_HOSTS", camp, items, is_pooled=True)
            for camp, items in sorted(pooled_by_camp_map.items())
        ]

        # Per-host & per-(host, campaign) metrics + receipt + cache + coverage
        by_host: List[DuplicateMetrics] = []
        by_host_campaign: List[DuplicateMetrics] = []
        coverage_by_host: List[CoverageReport] = []
        receipts: List[ReceiptSummary] = []
        cache_simulations: List[CacheSimSummary] = []

        wus_by_host: Dict[str, List[HostWorkunit]] = defaultdict(list)
        for hw in host_wus:
            wus_by_host[hw.host_alias].append(hw)

        for h in all_hosts:
            hw_list = wus_by_host.get(h, [])
            by_host.append(
                _compute_duplicate_metrics("host", h, "ALL_CAMPAIGNS", hw_list, is_pooled=False)
            )
            by_camp: Dict[str, List[HostWorkunit]] = defaultdict(list)
            for hw in hw_list:
                by_camp[hw.campaign].append(hw)
            for camp, items in sorted(by_camp.items()):
                by_host_campaign.append(
                    _compute_duplicate_metrics("host_campaign", h, camp, items, is_pooled=False)
                )

            coverage_by_host.append(
                _compute_coverage_for_host(conn, h, hosts_platform.get(h), hw_list)
            )

            for km in ("exact", "effective"):
                receipts.append(_classify_receipts_for_host(h, hw_list, km))

                # Group by app type for Link's same-type cache simulation
                by_app_type: Dict[str, List[HostWorkunit]] = defaultdict(list)
                for hw in hw_list:
                    if hw.is_classified:
                        by_app_type[hw.app_type].append(hw)

                per_app_results: List[CacheSimSummary] = []
                for app_type, items in sorted(by_app_type.items()):
                    res = _simulate_cache_for_host_app(h, app_type, items, km, cache_sizes)
                    per_app_results.extend(res)
                    cache_simulations.extend(res)

                # Also add an ALL_TYPES_SUM rollup per host (summing independent same-type caches)
                if len(by_app_type) > 1:
                    for cs in cache_sizes:
                        matching = [r for r in per_app_results if r.cache_size == cs]
                        tot_cls = sum(r.total_classified_wus for r in matching)
                        elig = sum(r.eligible_starts for r in matching)
                        nys = sum(r.not_yet_started for r in matching)
                        unk = sum(r.unknown_start_timing for r in matching)
                        h_cnt = sum(r.hits for r in matching)
                        m_cnt = sum(r.misses for r in matching)
                        hp = sum(r.hits_prior_success_at_receipt for r in matching)
                        ho = sum(r.hits_arrived_while_outstanding for r in matching)
                        hot = sum(r.hits_other_receipt_state for r in matching)
                        ev = sum(r.capacity_evictions for r in matching)
                        scpu = sum(r.potential_saved_cpu_sec for r in matching)
                        sel = sum(r.potential_saved_elapsed_sec for r in matching)
                        rate = (h_cnt / elig * 100.0) if elig > 0 else None
                        cache_simulations.append(
                            CacheSimSummary(
                                host_alias=h,
                                app_type="ALL_TYPES_SUM",
                                key_mode=km,
                                cache_size=cs,
                                total_classified_wus=tot_cls,
                                eligible_starts=elig,
                                not_yet_started=nys,
                                unknown_start_timing=unk,
                                hits=h_cnt,
                                misses=m_cnt,
                                hits_prior_success_at_receipt=hp,
                                hits_arrived_while_outstanding=ho,
                                hits_other_receipt_state=hot,
                                capacity_evictions=ev,
                                hit_rate_eligible_pct=rate,
                                potential_saved_cpu_sec=scpu,
                                potential_saved_elapsed_sec=sel,
                            )
                        )

        # Preserve executable & build metadata breakdown
        build_rows = conn.execute(
            """
            SELECT host_alias, app_name, version_num, campaign, exec_file_name,
                   exec_sha256, build_tag, COUNT(DISTINCT wu_name) AS distinct_wus
            FROM tasks
            GROUP BY host_alias, app_name, version_num, campaign, exec_file_name, exec_sha256, build_tag
            ORDER BY host_alias, app_name, version_num, campaign
            """
        ).fetchall()
        build_meta = [dict(r) for r in build_rows if not host_filter or r["host_alias"] == host_filter]

        return AnalysisReport(
            db_path=str(db_path),
            hosts=all_hosts,
            cache_sizes=tuple(cache_sizes),
            pooled_overall=pooled_overall,
            pooled_by_campaign=pooled_by_campaign,
            by_host=by_host,
            by_host_campaign=by_host_campaign,
            coverage_by_host=coverage_by_host,
            receipts=receipts,
            cache_simulations=cache_simulations,
            top_groups_pooled_exact=_extract_top_groups(pooled_wus, "exact"),
            top_groups_pooled_effective=_extract_top_groups(pooled_wus, "effective"),
            host_workunits=host_wus,
            build_metadata=build_meta,
        )
    finally:
        conn.close()
