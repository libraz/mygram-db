"""Test document count consistency across endpoints."""

import time

import pytest

pytestmark = pytest.mark.statistics


class TestDocumentCount:
    """Verify document counts are consistent across INFO, health, and metrics."""

    def test_info_health_consistency(self, mygramdb, seed_data):
        """INFO doc_count and health/detail should agree."""
        # INFO reads a snapshot up to one second old; /health/detail counts live.
        deadline = time.monotonic() + 10.0
        while True:
            info_count = mygramdb.info()["total_documents"]
            detail_count = mygramdb.health_detail()["components"]["index"]["total_documents"]
            if info_count == detail_count or time.monotonic() >= deadline:
                break
            time.sleep(0.5)

        assert info_count > 0
        assert info_count == detail_count
