import json
import logging
import os
import tempfile
from datetime import datetime, UTC
from pathlib import Path
from typing import Any, Dict, Optional

from enrichment import config

logger = logging.getLogger(__name__)

_CACHE_VERSION = 1


def _now_iso() -> str:
    return datetime.now(UTC).isoformat()


def _atomic_write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(text)
        os.replace(tmp_name, path)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def load_cache() -> Dict[str, Dict[str, Any]]:
    """
    Load the query cache from query_memory.json.
    Returns an empty dict on missing or invalid file.
    """
    if not config.MEMORY_FILE.exists():
        return {}

    try:
        with open(config.MEMORY_FILE, encoding="utf-8") as f:
            raw = json.load(f)
    except (OSError, json.JSONDecodeError) as exc:
        logger.warning(f"Cache load failed, starting fresh: {exc}")
        return {}

    if isinstance(raw, dict) and "queries" in raw and isinstance(raw["queries"], dict):
        return raw["queries"]

    logger.info("Cache file format not recognized. Resetting cache.")
    return {}


def save_cache(cache: Dict[str, Dict[str, Any]]) -> None:
    """Persist cache to disk atomically. Never crash caller on save failure."""
    payload = {"version": _CACHE_VERSION, "queries": cache}
    try:
        _atomic_write(config.MEMORY_FILE, json.dumps(payload, indent=2, ensure_ascii=True))
    except OSError as exc:
        logger.warning(f"Cache save failed: {exc}")


def get_cached_result(cache: Dict[str, Dict[str, Any]], query: str) -> Optional[Dict[str, Any]]:
    if not query:
        return None
    return cache.get(query)


def set_cached_result(
    cache: Dict[str, Dict[str, Any]],
    query: str,
    url: str,
    snippet: str,
    confidence: str,
    job_status: str,
) -> None:
    if not query:
        return
    cache[query] = {
        "url": url or "",
        "snippet": snippet or "",
        "confidence": confidence or "NOT_FOUND",
        "job_status": job_status or "UNKNOWN",
        "ts": _now_iso(),
    }
