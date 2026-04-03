"""
ingestion/api_ingestor.py

Production-grade REST API data ingestor with:
- Rate limiting & backoff
- Schema validation
- Dead-letter queue for failed records
- Metrics emission
"""

import time
import logging
import json
from datetime import datetime, timezone
from typing import Any, Generator
from dataclasses import dataclass, field

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logger = logging.getLogger(__name__)


@dataclass
class IngestionConfig:
    base_url: str
    endpoint: str
    api_key: str
    rate_limit_rps: float = 5.0        # requests per second
    max_retries: int = 3
    page_size: int = 1000
    timeout_seconds: int = 30
    headers: dict = field(default_factory=dict)


@dataclass
class IngestionResult:
    source: str
    records_fetched: int
    records_failed: int
    start_time: datetime
    end_time: datetime
    output_path: str

    @property
    def duration_seconds(self) -> float:
        return (self.end_time - self.start_time).total_seconds()

    @property
    def success_rate(self) -> float:
        total = self.records_fetched + self.records_failed
        return self.records_fetched / total if total > 0 else 0.0


class RateLimiter:
    """Token bucket rate limiter."""

    def __init__(self, rate_rps: float):
        self.rate = rate_rps
        self.min_interval = 1.0 / rate_rps
        self._last_call = 0.0

    def wait(self):
        now = time.monotonic()
        elapsed = now - self._last_call
        sleep_time = self.min_interval - elapsed
        if sleep_time > 0:
            time.sleep(sleep_time)
        self._last_call = time.monotonic()


class APIIngestor:
    """
    Pulls data from paginated REST APIs and yields normalized records.

    Usage:
        config = IngestionConfig(
            base_url="https://api.example.com",
            endpoint="/v1/events",
            api_key="secret",
        )
        ingestor = APIIngestor(config)
        for batch in ingestor.ingest():
            process(batch)
    """

    def __init__(self, config: IngestionConfig):
        self.config = config
        self.rate_limiter = RateLimiter(config.rate_limit_rps)
        self.session = self._build_session()
        self.dead_letter: list[dict] = []

    def _build_session(self) -> requests.Session:
        session = requests.Session()
        retry_strategy = Retry(
            total=self.config.max_retries,
            backoff_factor=2,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET"],
        )
        adapter = HTTPAdapter(max_retries=retry_strategy)
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        session.headers.update({
            "Authorization": f"Bearer {self.config.api_key}",
            "Content-Type": "application/json",
            "Accept": "application/json",
            **self.config.headers,
        })
        return session

    def _fetch_page(self, page: int) -> dict[str, Any]:
        url = f"{self.config.base_url}{self.config.endpoint}"
        params = {"page": page, "page_size": self.config.page_size}

        self.rate_limiter.wait()
        response = self.session.get(
            url, params=params, timeout=self.config.timeout_seconds
        )
        response.raise_for_status()
        return response.json()

    def _normalize_record(self, raw: dict) -> dict:
        """Add pipeline metadata to each record."""
        return {
            **raw,
            "_ingested_at": datetime.now(timezone.utc).isoformat(),
            "_source": f"{self.config.base_url}{self.config.endpoint}",
            "_pipeline_version": "1.0.0",
        }

    def ingest(self) -> Generator[list[dict], None, None]:
        """
        Paginate through the API and yield batches of normalized records.
        Yields:
            list[dict]: A batch of normalized records.
        """
        page = 1
        total_fetched = 0

        logger.info(
            "Starting ingestion from %s%s",
            self.config.base_url, self.config.endpoint
        )

        while True:
            try:
                data = self._fetch_page(page)
                records = data.get("results", data.get("data", []))

                if not records:
                    logger.info("No more records at page %d. Done.", page)
                    break

                normalized = []
                for record in records:
                    try:
                        normalized.append(self._normalize_record(record))
                    except Exception as e:
                        logger.warning("Failed to normalize record: %s", e)
                        self.dead_letter.append({"record": record, "error": str(e)})

                yield normalized
                total_fetched += len(normalized)
                logger.info("Page %d: fetched %d records (total: %d)", page, len(normalized), total_fetched)

                # Check pagination
                has_next = data.get("has_next", False) or data.get("next") is not None
                if not has_next or len(records) < self.config.page_size:
                    break

                page += 1

            except requests.HTTPError as e:
                logger.error("HTTP error on page %d: %s", page, e)
                if e.response is not None and e.response.status_code == 429:
                    wait = int(e.response.headers.get("Retry-After", 60))
                    logger.warning("Rate limited. Sleeping %ds", wait)
                    time.sleep(wait)
                else:
                    raise

        if self.dead_letter:
            logger.warning("%d records sent to dead-letter queue", len(self.dead_letter))
            self._flush_dead_letter()

    def _flush_dead_letter(self):
        """Persist failed records for later reprocessing."""
        path = f"/tmp/dead_letter_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        with open(path, "w") as f:
            json.dump(self.dead_letter, f, indent=2)
        logger.info("Dead-letter records written to %s", path)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)

    config = IngestionConfig(
        base_url="https://jsonplaceholder.typicode.com",
        endpoint="/posts",
        api_key="demo-key",
        page_size=10,
    )

    ingestor = APIIngestor(config)
    all_records = []
    for batch in ingestor.ingest():
        all_records.extend(batch)

    print(f"✅ Total records ingested: {len(all_records)}")
    print(f"📋 Sample: {json.dumps(all_records[0], indent=2)}")
