"""
tests/test_ingestion.py

Unit tests for the ingestion layer.
Run with: pytest tests/ -v --cov=ingestion
"""

import json
import pytest
from unittest.mock import MagicMock, patch, call
from datetime import datetime, timezone

import requests
import responses

# Add project root to path
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from ingestion.api_ingestor import APIIngestor, IngestionConfig, RateLimiter


# ─── Fixtures ─────────────────────────────────────────────────────────────────

@pytest.fixture
def basic_config():
    return IngestionConfig(
        base_url="https://api.test.com",
        endpoint="/v1/orders",
        api_key="test-key",
        page_size=10,
        rate_limit_rps=100.0,  # Fast for tests
        max_retries=1,
    )


@pytest.fixture
def sample_records():
    return [
        {"id": str(i), "user_id": f"u{i}", "amount": float(i * 10), "status": "confirmed"}
        for i in range(1, 6)
    ]


# ─── RateLimiter Tests ────────────────────────────────────────────────────────

class TestRateLimiter:

    def test_does_not_sleep_on_first_call(self):
        limiter = RateLimiter(rate_rps=10.0)
        import time
        start = time.monotonic()
        limiter.wait()
        elapsed = time.monotonic() - start
        assert elapsed < 0.05, "First call should not sleep"

    def test_enforces_min_interval(self):
        limiter = RateLimiter(rate_rps=5.0)  # 200ms between calls
        import time
        limiter.wait()
        start = time.monotonic()
        limiter.wait()
        elapsed = time.monotonic() - start
        assert elapsed >= 0.18, "Should sleep ≈200ms between calls"


# ─── APIIngestor Tests ────────────────────────────────────────────────────────

class TestAPIIngestor:

    @responses.activate
    def test_ingests_single_page(self, basic_config, sample_records):
        responses.add(
            responses.GET,
            "https://api.test.com/v1/orders",
            json={"results": sample_records, "has_next": False},
            status=200,
        )

        ingestor = APIIngestor(basic_config)
        batches = list(ingestor.ingest())

        assert len(batches) == 1
        assert len(batches[0]) == len(sample_records)

    @responses.activate
    def test_metadata_fields_added(self, basic_config, sample_records):
        responses.add(
            responses.GET,
            "https://api.test.com/v1/orders",
            json={"results": sample_records, "has_next": False},
            status=200,
        )

        ingestor = APIIngestor(basic_config)
        batches = list(ingestor.ingest())
        record = batches[0][0]

        assert "_ingested_at" in record
        assert "_source" in record
        assert "_pipeline_version" in record

    @responses.activate
    def test_paginates_multiple_pages(self, basic_config, sample_records):
        # Page 1
        responses.add(
            responses.GET,
            "https://api.test.com/v1/orders",
            json={"results": sample_records, "has_next": True},
            status=200,
        )
        # Page 2
        responses.add(
            responses.GET,
            "https://api.test.com/v1/orders",
            json={"results": sample_records[:2], "has_next": False},
            status=200,
        )

        ingestor = APIIngestor(basic_config)
        batches = list(ingestor.ingest())

        assert len(batches) == 2
        assert len(batches[0]) == 5
        assert len(batches[1]) == 2

    @responses.activate
    def test_stops_on_empty_results(self, basic_config):
        responses.add(
            responses.GET,
            "https://api.test.com/v1/orders",
            json={"results": []},
            status=200,
        )

        ingestor = APIIngestor(basic_config)
        batches = list(ingestor.ingest())

        assert batches == []

    @responses.activate
    def test_raises_on_500_after_retries(self, basic_config):
        for _ in range(basic_config.max_retries + 1):
            responses.add(
                responses.GET,
                "https://api.test.com/v1/orders",
                json={"error": "Internal Server Error"},
                status=500,
            )

        ingestor = APIIngestor(basic_config)
        with pytest.raises(requests.HTTPError):
            list(ingestor.ingest())

    @responses.activate
    def test_dead_letter_on_bad_record(self, basic_config):
        """Records that fail normalization go to dead-letter queue."""
        bad_records = [None, {"id": "1", "user_id": "u1"}]  # None will fail

        with patch.object(
            APIIngestor, "_normalize_record",
            side_effect=lambda r: (_ for _ in ()).throw(ValueError("bad!")) if r is None else r
        ):
            responses.add(
                responses.GET,
                "https://api.test.com/v1/orders",
                json={"results": bad_records, "has_next": False},
                status=200,
            )
            ingestor = APIIngestor(basic_config)
            batches = list(ingestor.ingest())

        # One record succeeded
        assert len(batches[0]) == 1
        assert ingestor.failed_count() == 1

    @responses.activate
    def test_auth_header_sent(self, basic_config):
        responses.add(
            responses.GET,
            "https://api.test.com/v1/orders",
            json={"results": [], "has_next": False},
            status=200,
        )

        ingestor = APIIngestor(basic_config)
        list(ingestor.ingest())

        auth_header = responses.calls[0].request.headers.get("Authorization")
        assert auth_header == f"Bearer {basic_config.api_key}"


# ─── Integration-style Tests ──────────────────────────────────────────────────

class TestIngestionIntegration:

    @responses.activate
    def test_full_pagination_flow(self, basic_config):
        """Simulate a 3-page API with 5 records each."""
        for page_num in range(1, 4):
            has_next = page_num < 3
            records = [
                {"id": str(page_num * 100 + i), "user_id": f"u{i}", "amount": 9.99}
                for i in range(5)
            ]
            responses.add(
                responses.GET,
                "https://api.test.com/v1/orders",
                json={"results": records, "has_next": has_next},
                status=200,
            )

        ingestor = APIIngestor(basic_config)
        all_records = [rec for batch in ingestor.ingest() for rec in batch]

        assert len(all_records) == 15
        assert all("_ingested_at" in r for r in all_records)
