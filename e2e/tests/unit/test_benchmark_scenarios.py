"""Unit tests for the statements a benchmark scenario sends to each engine."""

from __future__ import annotations

import pytest

from lib.benchmark.scenarios import Scenario, build_mysql_query


def test_mysql_query_pages_like_the_mygramdb_command() -> None:
    scenario = Scenario("page", 100, ["test"], "search", limit=20, offset=50)

    sql, _ = build_mysql_query(scenario, "test")

    assert sql.endswith(" LIMIT 50, 20")


@pytest.mark.parametrize("query_type", ["search", "count"])
def test_mysql_query_covers_the_rows_mygramdb_indexes(query_type: str) -> None:
    # The e2e configuration filters articles on enabled only.
    sql, _ = build_mysql_query(Scenario("rows", 100, ["test"], query_type), "test")

    assert "enabled = 1" in sql
    assert "deleted_at" not in sql
