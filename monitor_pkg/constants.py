"""Constants, reviewed Lua seed-override allowlist, and BOINC state mappings."""

from __future__ import annotations

from typing import Dict, Optional, Tuple

SCHEMA_VERSION = "1"
DEFAULT_POLL_INTERVAL_SEC = 10.0
DEFAULT_XML_RETRIES = 4
DEFAULT_CACHE_SIZES: Tuple[Optional[int], ...] = (10, 50, 100, 500, None)

# MilkyWay@home project matching
MILKYWAY_MASTER_URL_SUBSTR = "milkyway.cs.rpi.edu/milkyway"
MILKYWAY_PROJECT_KEY = "milkyway.cs.rpi.edu/milkyway"
MILKYWAY_PROJECT_DIR_NAME = "milkyway.cs.rpi.edu_milkyway"
MILKYWAY_JOB_LOG_NAME = "job_log_milkyway.cs.rpi.edu_milkyway.txt"
MILKYWAY_NBODY_APP_PREFIX = "milkyway_nbody"

# Reviewed byte-identical Lua scripts with fixed argSeed overrides.
# Unknown or modified Lua scripts MUST NOT receive seed substitution.
# Maps lowercase SHA-256 hex -> (campaign_label, effective_seed_str).
REVIEWED_FIXED_SEED_LUA: Dict[str, Tuple[str, str]] = {
    "d797cad68d818d72d584b2f8d6d4d970e8185096d63a84283010b29ddf74d1a3": (
        "v1.96 Erkal",
        "34086709",
    ),
    "5d78a653e04e2e8ad7a1cbbecc10e9ccffa9254577262783858d8f847e6d1979": (
        "v1.96 Core 110k",
        "34086709",
    ),
    "9d7956eafc26a0bce71715a33a686e0886aa22dd178228bfb091fbaebb828095": (
        "v1.96 Core 40k",
        "34086709",
    ),
    "012fd9891f2631b1c0e98d9c603ab55a48eeaeeb296b4af70840cc335d74fc63": (
        "v1.97 Orbit Fitting",
        "34086709",
    ),
}

# BOINC result_state enum (lib/common_defs.h)
RESULT_NEW = 0
RESULT_FILES_DOWNLOADING = 1
RESULT_FILES_DOWNLOADED = 2
RESULT_COMPUTE_ERROR = 3
RESULT_FILES_UPLOADING = 4
RESULT_FILES_UPLOADED = 5
RESULT_ABORTED = 6
RESULT_UPLOAD_FAILED = 7

# BOINC active_task_state enum
PROCESS_UNINITIALIZED = 0
PROCESS_EXECUTING = 1
PROCESS_EXITED = 2
PROCESS_WAS_SIGNALED = 3
PROCESS_EXIT_UNKNOWN = 4
PROCESS_ABORT_PENDING = 5
PROCESS_ABORTED = 6
PROCESS_COULDNT_START = 7
PROCESS_QUIT_PENDING = 8
PROCESS_SUSPENDED = 9
PROCESS_COPY_PENDING = 10

CREDITS_TEXT = (
    "Credits: Link (local result-cache proposal), Ian & Steve C. (reporting duplicate WUs), "
    "Pavel Rosicky and ahorek's team (identifying the Lua seed override and proposing "
    "server-side detection), and gimmyk (explaining convergence and stored-best-result checks)."
)
