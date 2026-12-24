"""Unit tests for reading benchmark results back from a saved report."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from lib.benchmark.anomaly import AnomalyDetector
from lib.benchmark.report import generate_json_report
from lib.stats import BenchmarkResult


@pytest.fixture
def detector(tmp_path: Path) -> AnomalyDetector:
    thresholds = tmp_path / "thresholds.json"
    thresholds.write_text(json.dumps({"absolute": {"basic": {"p50_ms": 1.0, "p99_ms": 1.0}}}))
    return AnomalyDetector(str(thresholds))


def _bench(concurrency: int, latency_ms: float) -> dict:
    result = BenchmarkResult(
        total_queries=10,
        successful=10,
        total_time_ms=latency_ms * 10,
        times=[latency_ms] * 10,
    )
    return {"scenario": "basic", "concurrency": concurrency, **result.summary()}


def test_saved_report_is_checked_like_the_run_that_wrote_it(detector: AnomalyDetector) -> None:
    results = {"benchmarks": [_bench(1, 50.0)]}

    in_memory = detector.check_from_report(results)

    assert in_memory
    assert detector.check_from_report(generate_json_report(results)) == in_memory


def test_regression_is_judged_against_the_same_concurrency(
    detector: AnomalyDetector, tmp_path: Path
) -> None:
    baseline = tmp_path / "baseline.json"
    baseline.write_text(
        json.dumps(generate_json_report({"benchmarks": [_bench(1, 10.0), _bench(8, 100.0)]}))
    )

    slower = detector.check_regression_from_files({"benchmarks": [_bench(1, 100.0)]}, str(baseline))
    unchanged = detector.check_regression_from_files(
        {"benchmarks": [_bench(1, 10.0), _bench(8, 100.0)]}, str(baseline)
    )

    assert slower
    assert unchanged == []
