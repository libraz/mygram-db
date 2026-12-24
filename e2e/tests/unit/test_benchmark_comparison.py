"""Unit tests for comparing two engines on the same work."""

from __future__ import annotations

import pytest

from lib.benchmark.comparison import _average_results
from lib.stats import BenchmarkResult


def test_two_rounds_report_the_rate_of_one() -> None:
    one_round = BenchmarkResult(
        total_queries=100, successful=100, total_time_ms=1000.0, times=[10.0] * 100
    )

    assert _average_results(one_round, one_round).qps == pytest.approx(one_round.qps)
