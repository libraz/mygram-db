"""Unit tests for what the benchmark suite measures."""

from __future__ import annotations

import argparse
import time
from typing import Any

import pytest

import benchmark_suite
from lib.mygramdb_client import MygramdbClient
from lib.mysql_client import MysqlClient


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


class _Table(MysqlClient):
    """An articles table that only accepts inserts."""

    def __init__(self, english_rows: int) -> None:
        self.rows: list[dict[str, Any]] = [{"title": "English"}] * english_rows

    def count(self, table: str, where: str | None = None) -> int:
        if where and where.startswith("title LIKE"):
            prefix = where.split("'")[1].rstrip("%")
            return sum(row["title"].startswith(prefix) for row in self.rows)
        return len(self.rows)

    def insert_rows(self, table: str, rows: list[dict[str, Any]]) -> int:
        self.rows = self.rows + rows
        return len(rows)

    def execute(self, sql: str, params: tuple | None = None) -> list[dict[str, Any]]:
        raise AssertionError(f"seeding ran a statement of its own: {sql}")


class _Replica(MygramdbClient):
    def __init__(self, table: _Table) -> None:
        self.table = table

    def sync(self, table: str | None = None, timeout: float = 30.0) -> bool:
        return True

    def info(self) -> dict[str, Any]:
        return {"total_documents": len(self.table.rows)}

    def count(self, table: str, query: str, *, filters: dict[str, Any] | None = None) -> int:
        return len(self.table.rows)


def test_japanese_rows_are_added_to_a_table_already_full_of_english_ones() -> None:
    mysql = _Table(english_rows=50)
    mygramdb = _Replica(mysql)

    benchmark_suite._ensure_data(mysql, mygramdb, 20, mixed=True)
    added = mysql.rows[50:]
    benchmark_suite._ensure_data(mysql, mygramdb, 20, mixed=True)

    assert len(added) == 20
    assert any(not row["content"].isascii() for row in added)
    assert mysql.rows[:50] == [{"title": "English"}] * 50
    assert len(mysql.rows) == 70, "the second run must find the rows of the first"
