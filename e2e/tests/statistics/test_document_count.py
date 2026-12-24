"""Test document count consistency across endpoints."""

import pytest

pytestmark = pytest.mark.statistics


class TestDocumentCount:
    """Verify document counts are consistent across INFO, health, and metrics."""

    def test_info_health_consistency(self, mygramdb, seed_data):
        """INFO doc_count and health/detail should agree."""
        info_count = mygramdb.info()["total_documents"]
        detail_count = mygramdb.health_detail()["components"]["index"]["total_documents"]

        assert info_count > 0
        assert info_count == detail_count
