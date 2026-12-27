"""
Run this before the full job to catch errors early.
Usage: python -m enrichment.test_runner
"""
import os

import pandas as pd
from dotenv import load_dotenv

from enrichment import config
from enrichment.serper_client import search
from enrichment.query_builder import build_queries
from enrichment.result_parser import extract_linkedin, score_confidence, check_job_status

load_dotenv()
API_KEY = os.getenv("SERPER_API_KEY")

# Test 1: API key is loaded
assert API_KEY, "SERPER_API_KEY missing from .env -- check your .env file"
print("OK: API key loaded")

# Test 2: Serper API responds
test_result = search('site:linkedin.com/in "Bill Gates" "Microsoft"', API_KEY)
assert "organic" in test_result, f"Serper response unexpected: {test_result}"
print("OK: Serper API reachable")

# Test 3: Query builder output
queries = build_queries("Bill Gates", "Microsoft", "CEO", "United States")
assert len(queries) >= 1
assert "linkedin.com/in" in queries[0]
print("OK: Query builder works")

# Test 4: Parser on real data
url, snippet = extract_linkedin(test_result)
print(f"OK: Parser URL={url}, snippet_length={len(snippet or '')}")

# Test 5: Run on 5 rows of real data
input_file = config.INPUT_FILE
print(f"\nRunning test on first 5 rows from {input_file}...")

df = pd.read_csv(input_file, encoding="latin-1", nrows=5, dtype=str).fillna("")
for _, row in df.iterrows():
    q = build_queries(
        str(row.get("Name", "")),
        str(row.get("Company", "")),
        str(row.get("Position", "")),
        str(row.get("Location", "")),
    )
    if not q:
        print(f"  {row.get('Name', '')} -> NO QUERY")
        continue
    r = search(q[0], API_KEY)
    url, snippet = extract_linkedin(r)
    conf = score_confidence(url, snippet or "", str(row.get("Name", "")), str(row.get("Company", "")))
    status = check_job_status(snippet or "", str(row.get("Company", "")))
    print(f"  {row.get('Name', '')} -> {url or 'NOT FOUND'} | {conf} | {status}")

print("\nAll tests passed. Safe to run full enrichment.")
