from typing import List


def build_queries(name: str, company: str, position: str, location: str) -> List[str]:
    """
    Returns a list of up to 3 search queries, ordered from most to least precise.
    """
    queries: List[str] = []

    # Tier 1: Name + Company (most specific)
    if name and company:
        queries.append(f'site:linkedin.com/in "{name}" "{company}"')

    # Tier 2: Name + Position (fallback if company not on profile)
    if name and position:
        queries.append(f'site:linkedin.com/in "{name}" "{position}"')

    # Tier 3: Name + Location (last resort)
    if name and location:
        queries.append(f'site:linkedin.com/in "{name}" {location}')

    return queries
