"""
enrichment/config.py
────────────────────
Single source of truth for all settings.
Values are read from the .env file in the project root.
To change any setting, edit .env — never hardcode here.
"""

from pathlib import Path
from dotenv import load_dotenv
import os

ENV_PATH = Path(".env")

load_dotenv(dotenv_path=ENV_PATH)  # Reads .env from the project root

# ── File Paths ───────────────────────────────────────────────────────────────
INPUT_FILE  = Path(os.getenv("INPUT_FILE",  "input.csv"))
OUTPUT_FILE = Path(os.getenv("OUTPUT_FILE", "output_enriched.csv"))

# Dedicated data directory for runtime files
DATA_DIR         = Path(os.getenv("DATA_DIR", "data"))
LOGS_DIR         = DATA_DIR / "logs"
CACHE_DIR        = DATA_DIR / "cache"
HISTORY_DIR      = DATA_DIR / "history"

# Cache
MEMORY_FILE         = CACHE_DIR / "query_memory.json"

# History / events
SEARCH_HISTORY_FILE = HISTORY_DIR / "search_history.jsonl"
EVENTS_FILE         = HISTORY_DIR / "run_events.jsonl"
DEBUG_LOG_FILE      = HISTORY_DIR / "debug_log.csv"
CHECKPOINT_FILE     = HISTORY_DIR / "progress.json"

# Logs
PIPELINE_RUNTIME_LOG = LOGS_DIR / "pipeline_runtime.log"

# Process control
PIPELINE_PID_FILE   = DATA_DIR / "pipeline.pid"
PIPELINE_PAUSE_FILE = DATA_DIR / "pipeline.pause"

# ── Timing ───────────────────────────────────────────────────────────────────
DELAY_SECONDS      = int(os.getenv("DELAY_SECONDS",      "15"))
BLOCK_WAIT_MINUTES = int(os.getenv("BLOCK_WAIT_MINUTES", "30"))

# ── Behaviour ────────────────────────────────────────────────────────────────
HEADLESS             = os.getenv("HEADLESS", "true").lower() == "true"
MIN_CONFIDENCE_SCORE = int(os.getenv("MIN_CONFIDENCE_SCORE", "60"))

# ── Domain / Industry Filters ────────────────────────────────────────────────
JUNK_DOMAINS: list[str] = [
    "linkedin.com", "facebook.com", "crunchbase.com", "bloomberg.com",
    "zoominfo.com", "glassdoor.com", "yelp.com", "yellowpages.com",
    "rocketreach.co", "upwork.com", "fiverr.com", "clutch.co",
    "goodfirms.co", "trustpilot.com", "g2.com", "capterra.com",
    "indeed.com", "twitter.com", "instagram.com", "youtube.com",
]

GENERIC_INDUSTRIES: list[str] = [
    "other industry", "other industries", "it services",
    "information technology", "business services", "consulting",
    "software", "other",
]

LOCATION_MAP: dict[str, str] = {
    "uk":              "United Kingdom",
    "us":              "United States",
    "uae":             "United Arab Emirates",
    "dr":              "Dominican Republic",
    "nv":              "Nevada",
    "türkiye":         "Turkey",
    "turkiye":         "Turkey",
    "phone interview": "",
    "europe":          "",
    "latin america":   "",
}


# ── Runtime env helpers ─────────────────────────────────────────────────────

def reload_env(path: Path | None = None) -> None:
    target = path or ENV_PATH
    load_dotenv(dotenv_path=target, override=True)


def get_serper_api_key(reload: bool = False) -> str:
    if reload:
        reload_env()
    return os.getenv("SERPER_API_KEY", "")


# ── .env upsert helper ──────────────────────────────────────────────────────
# Used by the dashboard Settings tab to persist runtime-edited settings while
# preserving comments and ordering of the existing .env file.


def update_env_file(updates: dict[str, str], path: Path | None = None) -> Path:
    """
    Upsert keys into a .env file. Existing keys are replaced in place;
    new keys are appended. Comments and blank lines are preserved.

    Returns the path that was written.
    """
    target = path or ENV_PATH
    target = Path(target)

    existing_lines: list[str] = []
    if target.exists():
        existing_lines = target.read_text(encoding="utf-8").splitlines()

    seen: set[str] = set()
    new_lines: list[str] = []

    for line in existing_lines:
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            new_lines.append(line)
            continue
        key = stripped.split("=", 1)[0].strip()
        if key in updates:
            new_lines.append(f"{key}={updates[key]}")
            seen.add(key)
        else:
            new_lines.append(line)

    for key, value in updates.items():
        if key not in seen:
            new_lines.append(f"{key}={value}")

    target.write_text("\n".join(new_lines) + "\n", encoding="utf-8")
    return target
