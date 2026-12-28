"""Canonical input normalization, three-identity hashing, and Lua seed-override handling."""

from __future__ import annotations

import hashlib
import json
import re
import shlex
from dataclasses import dataclass
from typing import Dict, List, Optional, Sequence, Tuple

from .constants import MILKYWAY_PROJECT_KEY, REVIEWED_FIXED_SEED_LUA


@dataclass(frozen=True)
class InputFileRecord:
    """One resolved (or unresolved) workunit input file mapping."""

    open_name: str
    file_name: str
    sha256: Optional[str]
    status: str  # "ok", "missing", "unsafe_path", "read_error"
    size_bytes: Optional[int] = None

    def to_dict(self) -> Dict[str, object]:
        return {
            "open_name": self.open_name,
            "file_name": self.file_name,
            "sha256": self.sha256,
            "status": self.status,
            "size_bytes": self.size_bytes,
        }


@dataclass(frozen=True)
class IdentityResult:
    """Computed exact and effective simulation identities for a workunit."""

    classification_status: str
    classification_reason: Optional[str]
    campaign: str
    args: Tuple[str, ...]
    original_seed: Optional[str]
    effective_seed: Optional[str]
    seed_override_applied: bool
    lua_logical_name: Optional[str]
    lua_physical_name: Optional[str]
    lua_sha256: Optional[str]
    lua_profile: Optional[str]
    exact_key: Optional[str]
    exact_canonical_json: Optional[str]
    effective_key: Optional[str]
    effective_canonical_json: Optional[str]
    effective_args: Tuple[str, ...]
    inputs_canonical: Tuple[Tuple[str, str], ...]


def normalize_project_key(master_url: Optional[str]) -> str:
    """Normalize a BOINC master_url into a stable project key."""
    if not master_url:
        return MILKYWAY_PROJECT_KEY
    url = master_url.strip().lower()
    for prefix in ("https://", "http://"):
        if url.startswith(prefix):
            url = url[len(prefix) :]
            break
    return url.rstrip("/")


def tokenize_command_line(command_line: str) -> List[str]:
    """Split a BOINC workunit command line into exact ordered tokens.

    Uses POSIX-style splitting to preserve exact numeric text tokens (no float
    parsing, no tolerance matching, exact parameter counts and order).
    """
    stripped = (command_line or "").strip()
    if not stripped:
        return []
    try:
        return shlex.split(stripped, posix=True)
    except ValueError:
        # Fallback if an unusual unmatched quote appears: whitespace split preserves tokens.
        return stripped.split()


def _find_lua_logical_name(tokens: Sequence[str]) -> Optional[str]:
    """Return the logical Lua filename passed to -f / --input-file, if present."""
    i = 0
    n = len(tokens)
    while i < n:
        tok = tokens[i]
        if tok == "--":
            break
        if tok in ("-f", "--input-file"):
            if i + 1 < n:
                return tokens[i + 1]
            return None
        if tok.startswith("--input-file="):
            return tok.split("=", 1)[1]
        if tok.startswith("-f") and len(tok) > 2:
            return tok[2:]
        i += 1
    return None


def _extract_and_substitute_seed(
    tokens: Sequence[str],
    replacement_seed: Optional[str],
) -> Tuple[Optional[str], List[str], bool]:
    """Locate the PRNG seed option (--seed / -e) and optionally substitute its value.

    Returns (original_seed, new_tokens, substituted).
    Does not touch tokens after '--' and never modifies parameter tokens after '-p'
    unless an explicit '--seed' or '-e' flag appears.
    """
    out: List[str] = []
    original_seed: Optional[str] = None
    substituted = False
    i = 0
    n = len(tokens)
    seen_double_dash = False

    while i < n:
        tok = tokens[i]
        if seen_double_dash:
            out.append(tok)
            i += 1
            continue
        if tok == "--":
            seen_double_dash = True
            out.append(tok)
            i += 1
            continue

        if tok in ("--seed", "-e") and i + 1 < n:
            val = tokens[i + 1]
            if original_seed is None:
                original_seed = val
            if replacement_seed is not None:
                # Normalize flag form in effective key so --seed and -e with same fixed seed match.
                out.append("--seed")
                out.append(replacement_seed)
                substituted = True
            else:
                out.append(tok)
                out.append(val)
            i += 2
            continue

        if tok.startswith("--seed="):
            val = tok.split("=", 1)[1]
            if original_seed is None:
                original_seed = val
            if replacement_seed is not None:
                out.append("--seed")
                out.append(replacement_seed)
                substituted = True
            else:
                out.append(tok)
            i += 1
            continue

        if tok.startswith("-e="):
            val = tok.split("=", 1)[1]
            if original_seed is None:
                original_seed = val
            if replacement_seed is not None:
                out.append("--seed")
                out.append(replacement_seed)
                substituted = True
            else:
                out.append(tok)
            i += 1
            continue

        out.append(tok)
        i += 1

    return original_seed, out, substituted


_WU_SUFFIX_RE = re.compile(r"_\d{8,}_\d+(?:_\d+)?$")


def derive_campaign_label(
    app_name: Optional[str],
    version_num: Optional[str],
    wu_name: Optional[str],
    lua_profile: Optional[str],
    lua_physical_name: Optional[str],
) -> str:
    """Derive a stable, human-readable campaign label."""
    if lua_profile:
        return lua_profile
    app = app_name or "unknown_app"
    ver = f"v{version_num}" if version_num else "v?"
    if lua_physical_name:
        return f"{app} {ver} [{lua_physical_name}]"
    if wu_name:
        prefix = _WU_SUFFIX_RE.sub("", wu_name)
        if prefix and prefix != wu_name:
            return f"{app} {ver} [{prefix}]"
    return f"{app} {ver}"


def _canonical_hash(payload: Dict[str, object]) -> Tuple[str, str]:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return digest, canonical


def compute_identities(
    project_key: str,
    app_name: Optional[str],
    version_num: Optional[str],
    wu_name: str,
    command_line: Optional[str],
    input_files: Sequence[InputFileRecord],
) -> IdentityResult:
    """Compute exact and effective simulation identities with strict fail-closed rules.

    Rules enforced:
    1. If command_line, app_name, or version_num is missing, or if ANY input file
       cannot be resolved/hashed inside the MilkyWay project directory, the WU
       remains unclassified (exact_key=None, effective_key=None). Unavailable
       files are NEVER equated with one another.
    2. Exact key includes project_key, app_name, version_num, sorted
       [logical_open_name, sha256] pairs, and exact ordered command-line tokens.
    3. Effective key substitutes the fixed seed ONLY when the Lua input file's
       SHA-256 exactly matches one of the reviewed scripts in REVIEWED_FIXED_SEED_LUA
       and a seed flag is present. Unknown scripts keep their command-line seed.
    """
    tokens = tokenize_command_line(command_line or "")
    lua_logical = _find_lua_logical_name(tokens)

    # Identify the Lua input file record (match -f target, else fallback to single .lua input)
    lua_rec: Optional[InputFileRecord] = None
    if lua_logical:
        for rec in input_files:
            if rec.open_name == lua_logical:
                lua_rec = rec
                break
    if lua_rec is None:
        lua_candidates = [
            rec
            for rec in input_files
            if rec.open_name.lower().endswith(".lua") or rec.file_name.lower().endswith(".lua")
        ]
        if len(lua_candidates) == 1:
            lua_rec = lua_candidates[0]
            lua_logical = lua_rec.open_name

    lua_physical = lua_rec.file_name if lua_rec else None
    lua_sha256 = lua_rec.sha256 if (lua_rec and lua_rec.status == "ok") else None
    lua_profile: Optional[str] = None
    reviewed_effective_seed: Optional[str] = None
    if lua_sha256 and lua_sha256 in REVIEWED_FIXED_SEED_LUA:
        lua_profile, reviewed_effective_seed = REVIEWED_FIXED_SEED_LUA[lua_sha256]

    orig_seed, _, _ = _extract_and_substitute_seed(tokens, replacement_seed=None)
    campaign = derive_campaign_label(app_name, version_num, wu_name, lua_profile, lua_physical)

    # Validate completeness before producing any comparison key
    if not app_name or not version_num or not tokens:
        return IdentityResult(
            classification_status="unclassified_no_cmdline",
            classification_reason="Missing app_name, version_num, or command_line",
            campaign=campaign,
            args=tuple(tokens),
            original_seed=orig_seed,
            effective_seed=orig_seed,
            seed_override_applied=False,
            lua_logical_name=lua_logical,
            lua_physical_name=lua_physical,
            lua_sha256=lua_sha256,
            lua_profile=lua_profile,
            exact_key=None,
            exact_canonical_json=None,
            effective_key=None,
            effective_canonical_json=None,
            effective_args=tuple(tokens),
            inputs_canonical=(),
        )

    if not input_files:
        return IdentityResult(
            classification_status="unclassified_missing_input",
            classification_reason="Workunit lists no input file references",
            campaign=campaign,
            args=tuple(tokens),
            original_seed=orig_seed,
            effective_seed=orig_seed,
            seed_override_applied=False,
            lua_logical_name=lua_logical,
            lua_physical_name=lua_physical,
            lua_sha256=lua_sha256,
            lua_profile=lua_profile,
            exact_key=None,
            exact_canonical_json=None,
            effective_key=None,
            effective_canonical_json=None,
            effective_args=tuple(tokens),
            inputs_canonical=(),
        )

    bad_records = [r for r in input_files if r.status != "ok" or not r.sha256]
    if bad_records:
        statuses = {r.status for r in bad_records}
        if "unsafe_path" in statuses:
            c_status = "unclassified_unsafe_path"
        elif "missing" in statuses:
            c_status = "unclassified_missing_input"
        else:
            c_status = "unclassified_read_error"
        reason = "; ".join(f"{r.open_name}->{r.file_name} ({r.status})" for r in bad_records)
        return IdentityResult(
            classification_status=c_status,
            classification_reason=reason,
            campaign=campaign,
            args=tuple(tokens),
            original_seed=orig_seed,
            effective_seed=orig_seed,
            seed_override_applied=False,
            lua_logical_name=lua_logical,
            lua_physical_name=lua_physical,
            lua_sha256=lua_sha256,
            lua_profile=lua_profile,
            exact_key=None,
            exact_canonical_json=None,
            effective_key=None,
            effective_canonical_json=None,
            effective_args=tuple(tokens),
            inputs_canonical=(),
        )

    # All inputs verified and hashed: sort by (logical_open_name, sha256)
    inputs_pairs = tuple(sorted((r.open_name, r.sha256 or "") for r in input_files))

    exact_payload: Dict[str, object] = {
        "schema": 1,
        "kind": "exact",
        "project": project_key,
        "app_name": app_name,
        "version_num": str(version_num),
        "inputs": [[k, v] for k, v in inputs_pairs],
        "args": list(tokens),
    }
    exact_key, exact_json = _canonical_hash(exact_payload)

    # Effective key: substitute seed ONLY for byte-identical reviewed Lua scripts
    if reviewed_effective_seed is not None and orig_seed is not None:
        _, eff_tokens, substituted = _extract_and_substitute_seed(
            tokens, replacement_seed=reviewed_effective_seed
        )
        effective_seed = reviewed_effective_seed if substituted else orig_seed
        eff_payload: Dict[str, object] = {
            "schema": 1,
            "kind": "effective",
            "project": project_key,
            "app_name": app_name,
            "version_num": str(version_num),
            "inputs": [[k, v] for k, v in inputs_pairs],
            "args": list(eff_tokens),
            "lua_profile": lua_profile,
            "effective_seed": effective_seed,
        }
        effective_key, effective_json = _canonical_hash(eff_payload)
    else:
        substituted = False
        eff_tokens = list(tokens)
        effective_seed = orig_seed
        # For unknown/unreviewed scripts, retain command-line seed in effective key too.
        eff_payload = {
            "schema": 1,
            "kind": "effective",
            "project": project_key,
            "app_name": app_name,
            "version_num": str(version_num),
            "inputs": [[k, v] for k, v in inputs_pairs],
            "args": list(tokens),
            "lua_profile": None,
            "effective_seed": effective_seed,
        }
        effective_key, effective_json = _canonical_hash(eff_payload)

    return IdentityResult(
        classification_status="classified",
        classification_reason=None,
        campaign=campaign,
        args=tuple(tokens),
        original_seed=orig_seed,
        effective_seed=effective_seed,
        seed_override_applied=substituted,
        lua_logical_name=lua_logical,
        lua_physical_name=lua_physical,
        lua_sha256=lua_sha256,
        lua_profile=lua_profile,
        exact_key=exact_key,
        exact_canonical_json=exact_json,
        effective_key=effective_key,
        effective_canonical_json=effective_json,
        effective_args=tuple(eff_tokens),
        inputs_canonical=inputs_pairs,
    )
