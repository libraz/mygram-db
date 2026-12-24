"""Test memory reporting consistency."""

import pytest

from lib.metrics import MetricsSnapshot

pytestmark = pytest.mark.statistics


class TestMemoryConsistency:
    """Verify memory values are consistent across endpoints."""

    def test_metrics_info_memory_match(self, mygramdb, seed_data):
        """/metrics and INFO report the same memory for an idle server."""
        metrics = MetricsSnapshot.capture(mygramdb)
        used = int(mygramdb.info()["used_memory_bytes"])

        total = metrics.get('mygramdb_memory_used_bytes{type="total"}')
        parts = metrics.get('mygramdb_memory_used_bytes{type="index"}') + metrics.get(
            'mygramdb_memory_used_bytes{type="documents"}'
        )
        assert used > 0
        assert total == pytest.approx(used, rel=0.05)
        assert parts == pytest.approx(total, rel=0.05)
