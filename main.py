"""
main.py
Entry point for the Serper.dev-based LinkedIn enrichment pipeline.

Run:
    python main.py
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import os
import tempfile
import time
from pathlib import Path
from typing import Any, Dict, List

import pandas as pd
from tqdm import tqdm

from enrichment import config
from enrichment.monitor import log_event, log_search_event
from enrichment.query_builder import build_queries
from enrichment.query_cache import get_cached_result, load_cache, save_cache, set_cached_result
from enrichment.result_parser import extract_linkedin, score_confidence, check_job_status
from enrichment.serper_client import SerperAuthError, search

CONFIDENCE_SCORE_MAP = {
    "HIGH": 90,
    "MED": 70,
    "LOW": 40,
    "NOT_FOUND": 0,
}

OUTPUT_COLUMNS = [
    "ID",
    "Name",
    "Company",
    "Industry",
    "Location",
    "Position",
    "LinkedIn_URL",
    "Confidence",
    "Job_Status",
    "Confidence_%",
]

DEBUG_COLUMNS = OUTPUT_COLUMNS + ["Query_Used", "Snippet", "Error", "Cache_Hit"]


def setup_logging() -> None:
    """Setup logging with file + clean console output."""
    file_fmt = "%(asctime)s | %(levelname)-8s | %(name)-18s | %(message)s"
    config.LOGS_DIR.mkdir(parents=True, exist_ok=True)
    file_handler = logging.FileHandler(config.LOGS_DIR / "run.log", encoding="utf-8")
    file_handler.setFormatter(logging.Formatter(file_fmt))
    file_handler.setLevel(logging.DEBUG)

    console_fmt = "%(message)s"
    console_handler = logging.StreamHandler()
    console_handler.setFormatter(logging.Formatter(console_fmt))
    console_handler.setLevel(logging.INFO)

    logging.basicConfig(
        level=logging.DEBUG,
        handlers=[file_handler, console_handler],
    )

    for noisy in ("urllib3", "requests"):
        logging.getLogger(noisy).setLevel(logging.ERROR)


def _clean_value(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, float) and pd.isna(value):
        return ""
    text = str(value).strip()
    return "" if text.lower() == "nan" else text


def _init_csv(file_path: Path, columns: List[str]) -> None:
    if file_path.exists():
        return
    file_path.parent.mkdir(parents=True, exist_ok=True)
    with open(file_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=columns)
        writer.writeheader()


def _append_csv_row(file_path: Path, columns: List[str], row: Dict[str, Any]) -> None:
    with open(file_path, "a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=columns)
        writer.writerow({col: row.get(col, "") for col in columns})


def load_checkpoint() -> Dict[str, Dict[str, Any]]:
    if not config.CHECKPOINT_FILE.exists():
        return {}
    try:
        with open(config.CHECKPOINT_FILE, "r", encoding="utf-8") as f:
            raw = json.load(f)
        return raw if isinstance(raw, dict) else {}
    except (OSError, json.JSONDecodeError):
        return {}


def _rebuild_checkpoint_from_output() -> Dict[str, Dict[str, Any]]:
    """Reconstruct a checkpoint dict from an existing output CSV.

    Self-healing path for when ``progress.json`` is missing/corrupt but
    ``output_enriched.csv`` already has rows. Without this, the pipeline
    would re-process every row and append duplicates to the output CSV.
    """
    if not config.OUTPUT_FILE.exists():
        return {}
    try:
        df = pd.read_csv(config.OUTPUT_FILE, dtype=str).fillna("")
    except Exception:
        return {}
    if "ID" not in df.columns:
        return {}

    checkpoint: Dict[str, Dict[str, Any]] = {}
    # Coerce Confidence_% back to int; later rows for the same ID win.
    for record in df.to_dict(orient="records"):
        row_id = str(record.get("ID", "")).strip()
        if not row_id:
            continue
        try:
            record["Confidence_%"] = int(float(record.get("Confidence_%", 0) or 0))
        except (TypeError, ValueError):
            record["Confidence_%"] = 0
        checkpoint[row_id] = record
    return checkpoint


def _atomic_write_json(path: Path, payload: Any) -> None:
    """Write JSON atomically: temp file in same dir + os.replace.
    Prevents partial/corrupted files on crash mid-write.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=True)
        os.replace(tmp_name, path)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def save_checkpoint(data: Dict[str, Dict[str, Any]]) -> None:
    try:
        _atomic_write_json(config.CHECKPOINT_FILE, data)
    except OSError as exc:
        logging.getLogger("main").warning("Checkpoint save failed: %s", exc)


def _wait_while_paused(logger: logging.Logger, reason: str | None = None) -> None:
    """Block while the pause flag exists. Emits one event when paused/resumed."""
    if not config.PIPELINE_PAUSE_FILE.exists():
        return
    if reason:
        log_event("pipeline_paused", level="info", reason=reason)
        logger.info("Pipeline paused (%s) — waiting for resume signal...", reason)
    else:
        log_event("pipeline_paused", level="info")
        logger.info("Pipeline paused — waiting for resume signal...")
    while config.PIPELINE_PAUSE_FILE.exists():
        time.sleep(2)
    config.reload_env()
    log_event("env_reloaded", level="info", reason="pause_resume")
    log_event("pipeline_resumed", level="info")
    logger.info("Pipeline resumed.")


def _reload_runtime_env() -> None:
    config.reload_env()


def _get_api_key(reload: bool = False) -> str:
    if reload:
        _reload_runtime_env()
    return config.get_serper_api_key()


def _ensure_pause_flag(logger: logging.Logger) -> None:
    try:
        config.PIPELINE_PAUSE_FILE.parent.mkdir(parents=True, exist_ok=True)
        config.PIPELINE_PAUSE_FILE.touch(exist_ok=True)
    except Exception as exc:
        logger.error("Failed to set pause flag: %s", exc)


def _ensure_api_key(logger: logging.Logger, reason: str = "missing_api_key") -> str:
    while True:
        api_key = _get_api_key(reload=True)
        if api_key:
            return api_key
        _ensure_pause_flag(logger)
        _wait_while_paused(logger, reason=reason)


def run_enrichment(
    input_file: Path | str | None = None,
    limit: int | None = None,
) -> pd.DataFrame:
    setup_logging()
    logger = logging.getLogger("main")
    log_event("run_start", level="info")

    _ensure_api_key(logger)

    input_path = Path(input_file) if input_file else config.INPUT_FILE
    try:
        df = pd.read_csv(input_path, encoding="latin-1", dtype=str).fillna("")
    except FileNotFoundError:
        logger.error("Input file not found: %s", input_path)
        log_event("fatal_error", level="error", stage="input_load", error="input file not found")
        return pd.DataFrame(columns=OUTPUT_COLUMNS)
    except Exception as exc:
        logger.error("Error reading input file: %s", exc)
        log_event("fatal_error", level="error", stage="input_load", error=str(exc)[:200])
        return pd.DataFrame(columns=OUTPUT_COLUMNS)

    if limit and limit > 0:
        df = df.head(limit)
        logger.info("Limit applied: processing first %d rows only.", limit)

    # Warn on duplicate IDs (silent overwrite would corrupt the checkpoint).
    if "ID" in df.columns:
        dup_mask = df["ID"].astype(str).str.strip().duplicated(keep=False) & df["ID"].astype(str).str.strip().ne("")
        dup_count = int(dup_mask.sum())
        if dup_count:
            sample = df.loc[dup_mask, "ID"].head(5).tolist()
            logger.warning("Input has %d duplicate ID values (sample: %s). Later rows will overwrite earlier ones.", dup_count, sample)
            log_event("duplicate_ids", level="warning", count=dup_count, sample=sample)

    _init_csv(config.OUTPUT_FILE, OUTPUT_COLUMNS)
    _init_csv(config.DEBUG_LOG_FILE, DEBUG_COLUMNS)

    checkpoint = load_checkpoint()
    # Self-healing: if progress.json was deleted/lost but the output CSV
    # already contains rows, reconstruct the checkpoint so we don't append
    # duplicates on resume.
    if not checkpoint and config.OUTPUT_FILE.exists() and config.OUTPUT_FILE.stat().st_size > 0:
        recovered = _rebuild_checkpoint_from_output()
        if recovered:
            checkpoint = recovered
            save_checkpoint(checkpoint)
            logger.info(
                "Checkpoint rebuilt from existing output CSV (%d rows recovered).",
                len(checkpoint),
            )
            log_event("checkpoint_recovered", level="info", rows=len(checkpoint))

    cache = load_cache()

    results: List[Dict[str, Any]] = []
    processed = 0
    skipped = 0
    errors = 0
    cache_dirty = False
    checkpoint_dirty = False
    FLUSH_EVERY = 10  # rows

    for idx, (_, row) in enumerate(tqdm(df.iterrows(), total=len(df), desc="Enriching"), start=1):
        # Honour pause signal from dashboard.
        _wait_while_paused(logger)

        row_id = _clean_value(row.get("ID", ""))
        if not row_id:
            row_id = str(idx)
            log_event("row_missing_id", level="warning", row_index=idx)

        if row_id in checkpoint:
            results.append(checkpoint[row_id])
            skipped += 1
            continue

        name = _clean_value(row.get("Name", ""))
        company = _clean_value(row.get("Company", ""))
        industry = _clean_value(row.get("Industry", ""))
        position = _clean_value(row.get("Position", ""))
        location = _clean_value(row.get("Location", ""))

        queries = build_queries(name, company, position, location)
        linkedin_url = ""
        snippet = ""
        query_used = ""
        confidence = "NOT_FOUND"
        job_status = "UNKNOWN"
        error = ""
        cache_hit = False

        if not queries:
            error = "No valid queries generated"
            log_event("row_skipped", level="warning", row_id=row_id, reason=error)

        for query in queries:
            cached = get_cached_result(cache, query)
            if cached and cached.get("url"):
                linkedin_url = cached.get("url", "")
                snippet = cached.get("snippet", "")
                query_used = query
                cache_hit = True
                log_search_event(
                    query=query,
                    max_results=5,
                    status="cache",
                    provider="cache",
                    result_count=1,
                )
                confidence = score_confidence(linkedin_url, snippet or "", name, company)
                job_status = check_job_status(snippet or "", company)
                break

            raw = {}
            while True:
                api_key = _ensure_api_key(logger)
                try:
                    raw = search(query, api_key)
                    break
                except SerperAuthError as exc:
                    error = str(exc)
                    log_event("auth_error", level="error", row_id=row_id, query=query, error=error[:200])
                    _ensure_pause_flag(logger)
                    _wait_while_paused(logger, reason="auth_error")
                    continue
                except Exception as exc:
                    error = str(exc)
                    errors += 1
                    logger.error("Row %s | Query: %s | Error: %s", row_id, query, error)
                    log_event("query_error", level="error", row_id=row_id, query=query, error=error[:200])
                    raw = {}
                    break

            linkedin_url, snippet = extract_linkedin(raw)
            query_used = query

            if linkedin_url:
                confidence = score_confidence(linkedin_url, snippet or "", name, company)
                job_status = check_job_status(snippet or "", company)
                set_cached_result(cache, query, linkedin_url, snippet or "", confidence, job_status)
                cache_dirty = True
                error = ""
                break

        confidence_score = CONFIDENCE_SCORE_MAP.get(confidence, 0)

        result_row = {
            "ID": row_id,
            "Name": name,
            "Company": company,
            "Industry": industry,
            "Location": location,
            "Position": position,
            "LinkedIn_URL": linkedin_url or "",
            "Confidence": confidence,
            "Job_Status": job_status,
            "Confidence_%": confidence_score,
        }

        debug_row = {
            **result_row,
            "Query_Used": query_used,
            "Snippet": snippet,
            "Error": error,
            "Cache_Hit": "Y" if cache_hit else "N",
        }

        try:
            _append_csv_row(config.OUTPUT_FILE, OUTPUT_COLUMNS, result_row)
            _append_csv_row(config.DEBUG_LOG_FILE, DEBUG_COLUMNS, debug_row)
        except Exception as exc:
            errors += 1
            logger.error("CSV write failed for ID %s: %s", row_id, exc)
            log_event("row_write_failed", level="error", row_id=row_id, error=str(exc)[:200])

        results.append(result_row)
        checkpoint[row_id] = result_row
        checkpoint_dirty = True
        processed += 1

        # Batch-flush JSON files every FLUSH_EVERY rows (atomic writes prevent
        # corruption mid-write). CSV rows are still written every row above.
        if processed % FLUSH_EVERY == 0:
            if checkpoint_dirty:
                save_checkpoint(checkpoint)
                checkpoint_dirty = False
            if cache_dirty:
                save_cache(cache)
                cache_dirty = False

    # Final flush.
    if checkpoint_dirty:
        save_checkpoint(checkpoint)
    if cache_dirty:
        save_cache(cache)

    log_event(
        "run_complete",
        level="info",
        processed=processed,
        skipped=skipped,
        errors=errors,
    )
    logger.info("Done. Enriched file: %s", config.OUTPUT_FILE)
    logger.info("Debug log: %s", config.DEBUG_LOG_FILE)
    return pd.DataFrame(results)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the Serper-based LinkedIn enrichment pipeline.")
    parser.add_argument("--input", type=str, default=None, help="Input CSV file (overrides INPUT_FILE)")
    parser.add_argument("--limit", type=int, default=None, help="Process only the first N rows (smoke test)")
    args = parser.parse_args()
    run_enrichment(args.input or config.INPUT_FILE, limit=args.limit)


if __name__ == "__main__":
    main()
