import logging
import time
from typing import Any, Dict

import requests

from enrichment.monitor import log_search_event

SERPER_URL = "https://google.serper.dev/search"


class SerperAuthError(RuntimeError):
    pass


def search(query: str, api_key: str, retries: int = 3, retry_delay: float = 2.0) -> Dict[str, Any]:
    """
    Send a search query to Serper.dev.
    Returns the raw JSON response dict (or {} on permanent failure).

    Retries up to `retries` times on network error or HTTP 429.
    `retry_delay` is the base back-off between retries; doubled each attempt.
    """
    if not query or not isinstance(query, str):
        raise ValueError("Query must be a non-empty string")
    if not api_key:
        raise ValueError("SERPER_API_KEY is missing")

    headers = {
        "X-API-KEY": api_key,
        "Content-Type": "application/json",
    }
    payload = {"q": query, "num": 5}

    for attempt in range(1, retries + 1):
        try:
            response = requests.post(SERPER_URL, json=payload, headers=headers, timeout=10)

            if response.status_code == 429:
                wait = 10 * attempt
                logging.warning(f"Rate limited (attempt {attempt}/{retries}). Waiting {wait}s before retry...")
                log_search_event(
                    query=query,
                    max_results=payload["num"],
                    status="rate_limited",
                    provider="serper",
                )
                time.sleep(wait)
                continue

            if response.status_code in (401, 403):
                status = response.status_code
                msg = f"Serper auth failed (HTTP {status})."
                logging.error(msg)
                log_search_event(
                    query=query,
                    max_results=payload["num"],
                    status="auth_error",
                    provider="serper",
                    error=f"http_{status}",
                )
                raise SerperAuthError(msg)

            response.raise_for_status()
            data = response.json()
            log_search_event(
                query=query,
                max_results=payload["num"],
                status="ok",
                provider="serper",
                result_count=len(data.get("organic", [])),
            )
            return data

        except SerperAuthError:
            raise  # a wrong key must pause the run, not count as "not found"
        except requests.exceptions.Timeout:
            logging.warning(f"Timeout on attempt {attempt}/{retries} for query: {query}")
            log_search_event(
                query=query,
                max_results=payload["num"],
                status="timeout",
                provider="serper",
                error="timeout",
            )
        except requests.exceptions.ConnectionError:
            logging.warning(f"Connection error on attempt {attempt}/{retries}")
            log_search_event(
                query=query,
                max_results=payload["num"],
                status="error",
                provider="serper",
                error="connection_error",
            )
        except Exception as exc:
            logging.error(f"Unexpected error on attempt {attempt}/{retries}: {exc}")
            log_search_event(
                query=query,
                max_results=payload["num"],
                status="error",
                provider="serper",
                error=str(exc)[:200],
            )

        # Back off between retries (skip after the final failed attempt).
        if attempt < retries:
            time.sleep(retry_delay * attempt)

    return {}
