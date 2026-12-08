# fault-tolerant-async-scraper

Production template for resilient asynchronous data collection, adaptive rate limiting, and SHA-256 content deduplication backed by SQLite in Write-Ahead Logging (WAL) mode.

## Key Engineering Patterns

- **Exponential Backoff with Full Jitter:** Handles `429 Too Many Requests` and transient `5xx` upstream errors without synchronized retry storms.
- **SQLite WAL Persistence:** Concurrent reads and atomic writes without `database is locked` errors under multi-worker load.
- **Deterministic Content Fingerprinting:** Deduplicates records by normalized SHA-256 digest before downstream LLM enrichment or webhook dispatch.

## Usage

    python3.12 -m venv .venv
    source .venv/bin/activate
    pip install -r requirements.txt
    python3 worker.py