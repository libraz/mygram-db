"""Unit tests for what the benchmark suite measures."""

from __future__ import annotations

import argparse
import time

import pytest

import benchmark_suite
from lib.mygramdb_client import MygramdbClient


def test_connection_cost_includes_the_connect() -> None:
    class SlowConnect(MygramdbClient):
        def __init__(self) -> None: ...

        def tcp_command_timed(self, cmd: str, timeout: float = 30.0) -> tuple[bool, float, str]:
            time.sleep(0.002)
            return True, 0.0, "OK INFO"

    report = benchmark_suite._run_connection_cost(
        argparse.Namespace(transport="tcp"), SlowConnect()
    )

    assert report["connection_cost"]["p50_ms"] >= 2.0


def test_mysql_alone_is_not_a_measurable_target(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("sys.argv", ["benchmark_suite.py", "--target", "mysql"])

    with pytest.raises(SystemExit) as exit_info:
        benchmark_suite.main()

    assert exit_info.value.code == 2
