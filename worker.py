import asyncio
import hashlib
import logging
import random
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("async-scraper")

DB_PATH = Path("collector_state.db")
USER_AGENT = "Mozilla/5.0 (X11; Linux x86_64; rv:133.0) Gecko/20100101 Firefox/133.0"


@dataclass(frozen=True)
class CollectedItem:
    source: str
    external_id: str
    title: str
    url: str
    body: str


class DeduplicationStore:
    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=15.0)
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        return conn

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS seen_items (
                    fingerprint TEXT PRIMARY KEY,
                    source TEXT NOT NULL,
                    external_id TEXT NOT NULL,
                    title TEXT NOT NULL,
                    url TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                """
            )

    @staticmethod
    def compute_fingerprint(item: CollectedItem) -> str:
        normalized = f"{item.source}|{item.external_id}|{item.title.strip().lower()}"
        return hashlib.sha256(normalized.encode("utf-8")).hexdigest()

    def insert_if_new(self, item: CollectedItem) -> bool:
        fingerprint = self.compute_fingerprint(item)
        now_iso = datetime.now(timezone.utc).isoformat()
        with self._connect() as conn:
            cursor = conn.execute(
                """
                INSERT OR IGNORE INTO seen_items
                (fingerprint, source, external_id, title, url, created_at)
                VALUES (?, ?, ?, ?, ?, ?);
                """,
                (fingerprint, item.source, item.external_id, item.title, item.url, now_iso),
            )
            return cursor.rowcount == 1


async def fetch_json_with_backoff(
    client: httpx.AsyncClient,
    url: str,
    max_attempts: int = 4,
    base_delay: float = 1.5,
) -> dict[str, Any]:
    for attempt in range(1, max_attempts + 1):
        try:
            response = await client.get(url, timeout=20.0)
            if response.status_code == 429 or response.status_code >= 500:
                raise httpx.HTTPStatusError(
                    f"Retryable status {response.status_code}",
                    request=response.request,
                    response=response,
                )
            response.raise_for_status()
            return response.json()
        except (httpx.RequestError, httpx.HTTPStatusError) as exc:
            if attempt == max_attempts:
                logger.error("Exhausted retries for %s: %s", url, exc)
                raise
            sleep_seconds = base_delay * (2 ** (attempt - 1)) + random.uniform(0.1, 0.9)
            logger.warning(
                "Attempt %d/%d failed for %s (%s). Retrying in %.2fs",
                attempt,
                max_attempts,
                url,
                exc,
                sleep_seconds,
            )
            await asyncio.sleep(sleep_seconds)
    return {}


async def run_collection_cycle(store: DeduplicationStore) -> int:
    targets = [
        ("reddit_pythonjobs", "https://www.reddit.com/r/PythonJobs/new.json?limit=15"),
        ("reddit_forhire", "https://www.reddit.com/r/forhire/new.json?limit=15"),
    ]
    new_count = 0

    async with httpx.AsyncClient(
        headers={"User-Agent": USER_AGENT},
        follow_redirects=True,
    ) as client:
        for source_name, endpoint in targets:
            try:
                payload = await fetch_json_with_backoff(client, endpoint)
                children = payload.get("data", {}).get("children", [])
                for child in children:
                    data = child.get("data", {})
                    item = CollectedItem(
                        source=source_name,
                        external_id=str(data.get("id", "")),
                        title=str(data.get("title", "")),
                        url=f"https://www.reddit.com{data.get('permalink', '')}",
                        body=str(data.get("selftext", "")),
                    )
                    if item.external_id and store.insert_if_new(item):
                        new_count += 1
                        logger.info("New item [%s]: %s", source_name, item.title)
            except Exception as exc:
                logger.error("Source %s skipped due to error: %s", source_name, exc)

            await asyncio.sleep(random.uniform(1.2, 2.5))

    return new_count


async def main() -> None:
    store = DeduplicationStore(DB_PATH)
    inserted = await run_collection_cycle(store)
    logger.info("Cycle complete. New unique records persisted: %d", inserted)


if __name__ == "__main__":
    asyncio.run(main())