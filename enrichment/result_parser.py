from typing import Optional, Tuple

from thefuzz import fuzz


def extract_linkedin(results: dict) -> Tuple[Optional[str], Optional[str]]:
    """
    Scan organic results for a linkedin.com/in/ URL.
    Returns (url, snippet) or (None, None).
    """
    for item in results.get("organic", []):
        link = item.get("link", "")
        snippet = item.get("snippet", "")
        if "linkedin.com/in/" in link:
            return link, snippet
    return None, None


def score_confidence(url: Optional[str], snippet: str, name: str, company: str) -> str:
    """
    Returns 'HIGH', 'MED', 'LOW', or 'NOT_FOUND'.

    HIGH: URL found + name AND company both appear in snippet
    MED:  URL found + name appears in snippet
    LOW:  URL found but snippet is empty or unrelated
    NOT_FOUND: No LinkedIn URL in results
    """
    if not url:
        return "NOT_FOUND"

    snippet_text = snippet or ""
    name_in = name.lower() in snippet_text.lower() if name else False
    company_in = company.lower() in snippet_text.lower() if company else False

    if name_in and company_in:
        return "HIGH"
    if name_in:
        return "MED"
    return "LOW"


def check_job_status(snippet: str, original_company: str) -> str:
    """
    Fuzzy-match the snippet against the original company name.
    Returns 'SAME', 'MOVED', or 'UNKNOWN'.

    NOTE: This is ~70-80% reliable. Snippets are Google-generated
    summaries and may be outdated. Cannot guarantee accuracy without
    visiting the actual LinkedIn page.
    """
    if not snippet or not original_company:
        return "UNKNOWN"

    ratio = fuzz.partial_ratio(original_company.lower(), snippet.lower())

    if ratio >= 65:
        return "SAME"
    return "MOVED"
