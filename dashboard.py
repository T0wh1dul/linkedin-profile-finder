"""
Streamlit dashboard for the Serper LinkedIn enrichment pipeline.

Run with:
    streamlit run dashboard.py

Layout
------
Sidebar           : status badge, pipeline controls, quick stats, refresh control.
Tabs (main area)  : Overview, Search History, Output, Logs & Events,
                    Data Management, Settings.

State preservation
------------------
Active tab and filter selections persist across auto-refreshes via
st.session_state.
"""

from __future__ import annotations

import json
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import streamlit as st

try:
    from streamlit_autorefresh import st_autorefresh
except ImportError:
    st_autorefresh = None

from enrichment import config
from enrichment.pipeline_control import (
    clear_pid,
    is_pid_running,
    is_pipeline_paused,
    pause_pipeline,
    read_pid,
    resume_pipeline,
    start_pipeline,
    stop_pipeline,
)


# ─── Page configuration ────────────────────────────────────────────────────
st.set_page_config(
    page_title="Enrichment Monitor",
    page_icon="🔎",
    layout="wide",
    initial_sidebar_state="expanded",
)

# A small CSS pass: tighter metrics, status-badge colors, button polish.
st.markdown(
    """
    <style>
        .block-container { padding-top: 1.6rem; padding-bottom: 2.2rem; }
        div[data-testid="stMetricValue"] { font-size: 1.6rem; }
        .badge {
            display:inline-block; padding:4px 10px; border-radius:14px;
            font-size:0.82rem; font-weight:600; letter-spacing:0.3px;
        }
        .badge-running { background:#1f7a3a; color:#e8ffe8; }
        .badge-paused  { background:#a36a00; color:#fff7e0; }
        .badge-stopped { background:#555;    color:#eee;    }
        .small-muted   { color:#9aa0a6; font-size:0.82rem; }
        .stButton>button { border-radius:8px; }
    </style>
    """,
    unsafe_allow_html=True,
)


# ─── Session state defaults ────────────────────────────────────────────────
_DEFAULTS = {
    "auto_refresh": True,
    "refresh_seconds": 10,
    "search_status_filter": "all",
    "event_level_filter": "all",
    "output_search": "",
}
for k, v in _DEFAULTS.items():
    st.session_state.setdefault(k, v)


# ─── Data-loading helpers ──────────────────────────────────────────────────
@st.cache_data(ttl=5, show_spinner=False)
def _read_jsonl(path_str: str, mtime: float) -> pd.DataFrame:
    """`mtime` participates in the cache key so we re-read on file change."""
    path = Path(path_str)
    if not path.exists():
        return pd.DataFrame()
    rows: list[dict[str, Any]] = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                rows.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return pd.DataFrame(rows) if rows else pd.DataFrame()


def _read_jsonl_safe(path: Path) -> pd.DataFrame:
    if not path.exists():
        return pd.DataFrame()
    return _read_jsonl(str(path), path.stat().st_mtime)


@st.cache_data(ttl=5, show_spinner=False)
def _read_csv_cached(path_str: str, mtime: float) -> pd.DataFrame:
    path = Path(path_str)
    if not path.exists():
        return pd.DataFrame()
    try:
        return pd.read_csv(path, dtype=str).fillna("")
    except Exception:
        return pd.DataFrame()


@st.cache_data(ttl=5, show_spinner=False)
def _read_bytes_cached(path_str: str, mtime: float) -> bytes:
    path = Path(path_str)
    return path.read_bytes() if path.exists() else b""


def _read_output() -> pd.DataFrame:
    if not config.OUTPUT_FILE.exists():
        return pd.DataFrame()
    return _read_csv_cached(str(config.OUTPUT_FILE), config.OUTPUT_FILE.stat().st_mtime)


def _read_input_count() -> int | None:
    """Return total row count of the input CSV (excluding header)."""
    if not config.INPUT_FILE.exists():
        return None
    try:
        with open(config.INPUT_FILE, encoding="latin-1") as f:
            return max(0, sum(1 for _ in f) - 1)
    except Exception:
        return None


def _read_log_tail(path: Path, max_lines: int = 200) -> str:
    if not path.exists():
        return ""
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            lines = f.readlines()
        return "".join(lines[-max_lines:])
    except Exception:
        return ""


def _file_size(path: Path) -> str:
    if not path.exists():
        return "—"
    size = path.stat().st_size
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024:
            return f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} TB"


def _confidence_scores(df: pd.DataFrame) -> pd.Series:
    if df.empty:
        return pd.Series(dtype=float)
    if "Confidence_%" in df.columns:
        return pd.to_numeric(df["Confidence_%"], errors="coerce").fillna(0)
    if "Confidence" in df.columns:
        mapping = {"HIGH": 90, "MED": 70, "LOW": 40, "NOT_FOUND": 0}
        return df["Confidence"].astype(str).str.upper().map(mapping).fillna(0)
    return pd.Series([0] * len(df))


def _compute_eta(
    events_df: pd.DataFrame,
    search_df: pd.DataFrame,
    processed: int,
    total: int,
) -> str:
    """Estimate time-remaining from the most recent run_start event.

    Uses search-history events (one per row, including cache hits) as the
    in-run progress signal so the rate isn't diluted by previously-checkpointed
    rows when a run is resumed.
    """
    if total <= 0 or processed >= total:
        return "—"
    if events_df.empty or "type" not in events_df.columns or "ts" not in events_df.columns:
        return "—"
    starts = events_df[events_df["type"] == "run_start"]
    if starts.empty:
        return "—"
    try:
        start_ts = pd.to_datetime(starts["ts"].iloc[-1], utc=True, errors="coerce")
        if pd.isna(start_ts):
            return "—"
        start_dt = start_ts.to_pydatetime()
        elapsed = (datetime.now(timezone.utc) - start_dt).total_seconds()
        if elapsed <= 0:
            return "—"

        # Count search/cache events since the last run_start as in-run progress.
        in_run = 0
        if not search_df.empty and "ts" in search_df.columns:
            sd_ts = pd.to_datetime(search_df["ts"], utc=True, errors="coerce")
            in_run = int((sd_ts >= start_dt).sum())
        if in_run <= 0:
            return "—"

        rate = in_run / elapsed  # rows/sec for the current run
        if rate <= 0:
            return "—"
        remaining = (total - processed) / rate
        return _humanise_seconds(remaining)
    except Exception:
        return "—"


def _humanise_seconds(seconds: float) -> str:
    seconds = int(max(0, seconds))
    if seconds < 60:
        return f"{seconds}s"
    if seconds < 3600:
        return f"{seconds // 60}m {seconds % 60}s"
    h = seconds // 3600
    m = (seconds % 3600) // 60
    return f"{h}h {m}m"


def _status_label(running: bool, paused: bool, pid: int | None) -> tuple[str, str]:
    if running and paused:
        return "PAUSED", "badge-paused"
    if running:
        return f"RUNNING (PID {pid})", "badge-running"
    return "STOPPED", "badge-stopped"


# ─── Load all current state in one pass ────────────────────────────────────
pipeline_pid = read_pid()
pipeline_running = is_pid_running(pipeline_pid)
if pipeline_pid and not pipeline_running:
    clear_pid()
    pipeline_pid = None
pipeline_paused = is_pipeline_paused() if pipeline_running else False

output_df = _read_output()
events_df = _read_jsonl_safe(config.EVENTS_FILE)
search_df = _read_jsonl_safe(config.SEARCH_HISTORY_FILE)

processed = len(output_df)
total_rows = _read_input_count() or 0

errors = 0
if not events_df.empty and "level" in events_df.columns:
    errors = int((events_df["level"].astype(str).str.lower() == "error").sum())

high_conf = 0
if not output_df.empty:
    high_conf = int(_confidence_scores(output_df).ge(config.MIN_CONFIDENCE_SCORE).sum())

cache_hits = 0
if not search_df.empty and "status" in search_df.columns:
    cache_hits = int((search_df["status"].astype(str) == "cache").sum())

success_rate = (high_conf / processed * 100) if processed else 0.0
search_calls = int((search_df["status"].astype(str) == "ok").sum()) if not search_df.empty and "status" in search_df.columns else 0
cache_hit_rate = (cache_hits / (cache_hits + search_calls) * 100) if (cache_hits + search_calls) else 0.0


# ─── Sidebar ────────────────────────────────────────────────────────────────
with st.sidebar:
    st.markdown("### 🔎 Enrichment Monitor")

    label, css_cls = _status_label(pipeline_running, pipeline_paused, pipeline_pid)
    st.markdown(f"<span class='badge {css_cls}'>{label}</span>", unsafe_allow_html=True)

    st.markdown("#### Pipeline")
    cs1, cs2 = st.columns(2)
    with cs1:
        if st.button("▶ Start", use_container_width=True, disabled=pipeline_running, key="btn_start"):
            ok, msg = start_pipeline()
            (st.success if ok else st.warning)(msg)
            st.rerun()
        if st.button("⏹ Stop", use_container_width=True, disabled=not pipeline_running, key="btn_stop"):
            ok, msg = stop_pipeline()
            (st.success if ok else st.warning)(msg)
            st.rerun()
    with cs2:
        pause_label = "▶ Resume" if pipeline_paused else "⏸ Pause"
        if st.button(pause_label, use_container_width=True, disabled=not pipeline_running, key="btn_pause"):
            ok, msg = resume_pipeline() if pipeline_paused else pause_pipeline()
            (st.success if ok else st.warning)(msg)
            st.rerun()
        if st.button("↻ Refresh", use_container_width=True, key="btn_refresh"):
            st.rerun()

    st.markdown("#### Quick stats")
    st.metric("Rows processed", f"{processed} / {total_rows or '?'}")
    st.metric("Success rate", f"{success_rate:.1f}%")
    st.metric("Cache hit rate", f"{cache_hit_rate:.1f}%")
    st.metric("Errors", errors)

    st.markdown("#### Auto-refresh")
    st.session_state.auto_refresh = st.checkbox(
        "Enable", value=st.session_state.auto_refresh, key="cb_autorefresh"
    )
    st.session_state.refresh_seconds = st.slider(
        "Interval (s)", min_value=5, max_value=60, value=st.session_state.refresh_seconds, step=5,
        key="sl_refresh",
    )

    st.markdown("<div class='small-muted'>Pipeline starts only when you press ▶ Start.</div>", unsafe_allow_html=True)


# ─── Header ────────────────────────────────────────────────────────────────
hdr_left, hdr_right = st.columns([3, 1])
with hdr_left:
    st.title("Data Enrichment Monitor")
    st.caption("LinkedIn enrichment via Serper.dev — live pipeline telemetry.")
with hdr_right:
    eta = _compute_eta(events_df, search_df, processed, total_rows) if pipeline_running else "—"
    st.metric("ETA", eta if eta != "—" else "—", help="Estimated time to finish, based on current rate")


# ─── Tabs ──────────────────────────────────────────────────────────────────
tab_overview, tab_history, tab_output, tab_logs, tab_data, tab_settings = st.tabs([
    "Overview",
    "Search History",
    "Output",
    "Logs & Events",
    "Data Management",
    "Settings",
])


# ─── Overview tab ──────────────────────────────────────────────────────────
with tab_overview:
    pct = (processed / total_rows) if total_rows else 0.0
    pct = min(1.0, max(0.0, pct))
    st.progress(pct, text=f"{processed} / {total_rows or '?'} rows  ({pct * 100:.1f}%)")

    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Total rows", total_rows or "—")
    m2.metric("Processed", processed)
    m3.metric("High confidence", high_conf, help=f"≥ MIN_CONFIDENCE_SCORE ({config.MIN_CONFIDENCE_SCORE})")
    m4.metric("Errors", errors)

    st.markdown("#### Confidence distribution")
    if output_df.empty:
        st.info("No enriched rows yet. Press ▶ Start to begin.")
    else:
        if "Confidence" in output_df.columns:
            counts = output_df["Confidence"].astype(str).str.upper().value_counts()
            order = ["HIGH", "MED", "LOW", "NOT_FOUND"]
            counts = counts.reindex(order, fill_value=0)
            st.bar_chart(counts, height=240)

    st.markdown("#### Job-status breakdown")
    if not output_df.empty and "Job_Status" in output_df.columns:
        js_counts = output_df["Job_Status"].astype(str).value_counts()
        st.bar_chart(js_counts, height=200)
    else:
        st.caption("No job-status data yet.")


# ─── Search History tab ────────────────────────────────────────────────────
with tab_history:
    if search_df.empty:
        st.info("No search history yet. Start enrichment to see live events.")
    else:
        if "provider" in search_df.columns:
            provider_counts = search_df["provider"].fillna("unknown").value_counts().reset_index()
            provider_counts.columns = ["provider", "count"]
            st.markdown("##### Calls per provider")
            st.bar_chart(provider_counts.set_index("provider"), height=180)

        statuses = ["all"] + (
            sorted(search_df["status"].dropna().unique().tolist())
            if "status" in search_df.columns else []
        )
        current = st.session_state.search_status_filter
        if current not in statuses:
            current = "all"
        st.session_state.search_status_filter = st.selectbox(
            "Filter by status", statuses, index=statuses.index(current), key="sb_search_status",
        )

        show_search = search_df.copy()
        if st.session_state.search_status_filter != "all" and "status" in show_search.columns:
            show_search = show_search[show_search["status"] == st.session_state.search_status_filter]
        st.dataframe(show_search.tail(500), use_container_width=True, hide_index=True)


# ─── Output tab ────────────────────────────────────────────────────────────
with tab_output:
    if output_df.empty:
        st.info("Output file not found yet — pipeline has not produced any rows.")
    else:
        c1, c2, c3 = st.columns([2, 1, 1])
        with c1:
            st.session_state.output_search = st.text_input(
                "Search rows (any column)", value=st.session_state.output_search, placeholder="name, company, ID…",
                key="ti_output_search",
            )
        with c2:
            st.metric("Rows in output", len(output_df))
        with c3:
            csv_bytes = (
                _read_bytes_cached(str(config.OUTPUT_FILE), config.OUTPUT_FILE.stat().st_mtime)
                if config.OUTPUT_FILE.exists() else b""
            )
            st.download_button(
                "⬇ Download CSV",
                data=csv_bytes,
                file_name=config.OUTPUT_FILE.name,
                mime="text/csv",
                use_container_width=True,
            )

        view_df = output_df.copy()
        q = st.session_state.output_search.strip().lower()
        if q:
            mask = view_df.astype(str).apply(lambda c: c.str.lower().str.contains(q, na=False)).any(axis=1)
            view_df = view_df[mask]
            st.caption(f"{len(view_df)} matching rows")

        # ProgressColumn requires numeric data; the CSV is loaded as str.
        if "Confidence_%" in view_df.columns:
            view_df["Confidence_%"] = pd.to_numeric(view_df["Confidence_%"], errors="coerce").fillna(0).astype(int)

        col_cfg = {}
        if "LinkedIn_URL" in view_df.columns:
            col_cfg["LinkedIn_URL"] = st.column_config.LinkColumn("LinkedIn URL", width="medium")
        if "Confidence_%" in view_df.columns:
            col_cfg["Confidence_%"] = st.column_config.ProgressColumn(
                "Confidence_%", min_value=0, max_value=100, format="%d%%",
            )
        st.dataframe(view_df.tail(500), use_container_width=True, hide_index=True, column_config=col_cfg)


# ─── Logs & Events tab ─────────────────────────────────────────────────────
with tab_logs:
    st.markdown("##### Runtime events")
    if events_df.empty:
        st.info("No runtime events logged yet.")
    else:
        levels = ["all"] + (sorted(events_df["level"].dropna().unique().tolist()) if "level" in events_df.columns else [])
        current = st.session_state.event_level_filter
        if current not in levels:
            current = "all"
        st.session_state.event_level_filter = st.selectbox(
            "Filter by level", levels, index=levels.index(current), key="sb_event_level",
        )
        show_events = events_df.copy()
        if st.session_state.event_level_filter != "all" and "level" in show_events.columns:
            show_events = show_events[show_events["level"] == st.session_state.event_level_filter]
        st.dataframe(show_events.tail(500), use_container_width=True, hide_index=True)

    st.markdown("##### Log tail")
    log_path = config.LOGS_DIR / "run.log"
    log_tail = _read_log_tail(log_path, max_lines=300) or _read_log_tail(config.PIPELINE_RUNTIME_LOG, max_lines=300)
    if not log_tail:
        st.info("No log file yet.")
    else:
        st.text_area("Latest 300 lines", log_tail, height=320, label_visibility="collapsed")


# ─── Data Management tab ───────────────────────────────────────────────────
with tab_data:
    st.markdown("##### Data files")
    files = [
        ("Input CSV",          config.INPUT_FILE),
        ("Output CSV",         config.OUTPUT_FILE),
        ("Debug log CSV",      config.DEBUG_LOG_FILE),
        ("Query cache",        config.MEMORY_FILE),
        ("Checkpoint",         config.CHECKPOINT_FILE),
        ("Search history",     config.SEARCH_HISTORY_FILE),
        ("Run events",         config.EVENTS_FILE),
        ("Run log",            config.LOGS_DIR / "run.log"),
        ("Pipeline runtime log", config.PIPELINE_RUNTIME_LOG),
    ]
    file_rows = [
        {"Name": label, "Path": str(path), "Exists": "✅" if path.exists() else "❌", "Size": _file_size(path)}
        for label, path in files
    ]
    st.dataframe(pd.DataFrame(file_rows), use_container_width=True, hide_index=True)

    st.markdown("##### Maintenance")
    danger_disabled = pipeline_running
    if danger_disabled:
        st.caption("⚠ Stop the pipeline first to perform maintenance actions.")

    cma, cmb, cmc = st.columns(3)
    with cma:
        with st.popover("🗑 Clear query cache", use_container_width=True, disabled=danger_disabled):
            st.write(f"Delete `{config.MEMORY_FILE}`? This will force fresh API calls for previously seen queries.")
            if st.button("Confirm clear cache", type="primary", key="confirm_cache"):
                try:
                    if config.MEMORY_FILE.exists():
                        config.MEMORY_FILE.unlink()
                    st.success("Cache cleared.")
                    st.rerun()
                except Exception as exc:
                    st.error(f"Failed: {exc}")
    with cmb:
        with st.popover("♻ Reset checkpoint", use_container_width=True, disabled=danger_disabled):
            st.write(f"Delete `{config.CHECKPOINT_FILE}`? Pipeline will reprocess every row from the beginning on next run.")
            if st.button("Confirm reset checkpoint", type="primary", key="confirm_ckpt"):
                try:
                    if config.CHECKPOINT_FILE.exists():
                        config.CHECKPOINT_FILE.unlink()
                    st.success("Checkpoint reset.")
                    st.rerun()
                except Exception as exc:
                    st.error(f"Failed: {exc}")
    with cmc:
        with st.popover("🧹 Clear history & events", use_container_width=True, disabled=danger_disabled):
            st.write("Delete search history and run events? Output CSV is not affected.")
            if st.button("Confirm clear history", type="primary", key="confirm_hist"):
                removed = []
                for p in (config.SEARCH_HISTORY_FILE, config.EVENTS_FILE, config.DEBUG_LOG_FILE):
                    try:
                        if p.exists():
                            p.unlink()
                            removed.append(p.name)
                    except Exception as exc:
                        st.error(f"Failed to delete {p}: {exc}")
                st.success(f"Removed: {', '.join(removed) or 'nothing'}")
                st.rerun()

    st.markdown("##### Open data folder")
    st.code(str(config.DATA_DIR.resolve()), language="text")


# ─── Settings tab ──────────────────────────────────────────────────────────
with tab_settings:
    st.markdown("##### Pipeline settings")
    st.caption("Save `SERPER_API_KEY` while the pipeline is paused to apply immediately on resume. Other changes apply on next start.")

    has_api_key = bool(os.getenv("SERPER_API_KEY"))
    st.write(f"**API key:** {'configured ✅' if has_api_key else 'missing ❌ — required'}")

    with st.form("settings_form"):
        col_a, col_b = st.columns(2)
        with col_a:
            input_file = st.text_input("INPUT_FILE", value=str(config.INPUT_FILE))
            output_file = st.text_input("OUTPUT_FILE", value=str(config.OUTPUT_FILE))
            data_dir = st.text_input("DATA_DIR", value=str(config.DATA_DIR))
        with col_b:
            delay_seconds = st.number_input(
                "DELAY_SECONDS", min_value=0, max_value=300, value=int(config.DELAY_SECONDS), step=1,
                help="Delay between Serper calls (seconds).",
            )
            min_conf = st.number_input(
                "MIN_CONFIDENCE_SCORE", min_value=0, max_value=100, value=int(config.MIN_CONFIDENCE_SCORE), step=5,
                help="Threshold for the 'high confidence' metric.",
            )
            block_wait = st.number_input(
                "BLOCK_WAIT_MINUTES", min_value=0, max_value=240, value=int(config.BLOCK_WAIT_MINUTES), step=1,
                help="Wait period after a hard rate-limit block.",
            )

        api_key_new = st.text_input(
            "SERPER_API_KEY (leave blank to keep current)",
            value="",
            type="password",
        )

        # Allow saving API key while paused (pipeline_running and pipeline_paused)
        disable_save = pipeline_running and not pipeline_paused
        save_clicked = st.form_submit_button("💾 Save settings", type="primary", disabled=disable_save)
        if pipeline_running and not pipeline_paused:
            st.caption("Stop the pipeline or pause it to save the API key.")

    if save_clicked:
        updates = {
            "INPUT_FILE": input_file,
            "OUTPUT_FILE": output_file,
            "DATA_DIR": data_dir,
            "DELAY_SECONDS": str(int(delay_seconds)),
            "MIN_CONFIDENCE_SCORE": str(int(min_conf)),
            "BLOCK_WAIT_MINUTES": str(int(block_wait)),
        }
        if api_key_new.strip():
            updates["SERPER_API_KEY"] = api_key_new.strip()
        try:
            written = config.update_env_file(updates)
            # If pipeline is paused, inform user the key takes effect on resume.
            if pipeline_paused:
                st.success(f"Saved to {written}. Resume the pipeline to apply the new API key.")
            else:
                st.success(f"Saved to {written}. Restart the pipeline to apply changes.")
        except Exception as exc:
            st.error(f"Failed to save: {exc}")

    with st.expander("View current .env (read-only)"):
        env_path = Path(".env")
        if env_path.exists():
            content = env_path.read_text(encoding="utf-8", errors="replace")
            # Mask secrets for display.
            masked_lines = []
            for line in content.splitlines():
                if "=" in line and not line.strip().startswith("#"):
                    k, _, v = line.partition("=")
                    if "KEY" in k.upper() or "PASSWORD" in k.upper() or "SECRET" in k.upper():
                        v = "********" if v.strip() else ""
                    masked_lines.append(f"{k}={v}")
                else:
                    masked_lines.append(line)
            st.code("\n".join(masked_lines), language="env")
        else:
            st.info("No .env file found. Save settings above to create one.")


# ─── Auto-refresh tick ─────────────────────────────────────────────────────
if st.session_state.auto_refresh:
    st.caption(f"Auto-refresh every {st.session_state.refresh_seconds}s")
    if st_autorefresh:
        st_autorefresh(interval=st.session_state.refresh_seconds * 1000, key="dashboard_autorefresh")
    else:
        st.warning("Install `streamlit-autorefresh` for smooth auto-refresh: `pip install streamlit-autorefresh`")
