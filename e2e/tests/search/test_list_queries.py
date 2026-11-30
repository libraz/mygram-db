"""Text-less SEARCH and COUNT checked against MySQL.

A query with no search text lists the rows that pass required_filters and its
FILTER clauses, newest primary key first. Every expectation here is the
equivalent SQL over the same rows: COUNT(*), ORDER BY id DESC LIMIT/OFFSET,
IS NULL, and a required_filters column flipped between 1 and 0.
"""

from __future__ import annotations

import uuid

import pytest

from lib.protocol import parse_count, parse_search_results
from lib.raw_socket import raw_tcp_exchange
from lib.wait import wait_until_value

pytestmark = pytest.mark.search

TABLE = "testdb.articles"
PAGE = 60
# Rows inserted per test; DISABLED_EVERY and NULL_EVERY spread disabled and NULL
# rows across every page boundary below.
ROWS = 150
DISABLED_EVERY = 7
NULL_EVERY = 3
SYNC_TIMEOUT = 15


def _exchange(mygramdb, command: str) -> bytes:
    return raw_tcp_exchange(
        mygramdb.host, mygramdb.tcp_port, (command + "\r\n").encode("utf-8"), timeout=10.0
    )


def _command(*parts: str) -> str:
    return " ".join(part for part in parts if part)


def _count(mygramdb, clauses: str = "") -> int:
    return parse_count(_exchange(mygramdb, _command("COUNT", TABLE, clauses)))


def _page(mygramdb, clauses: str, offset: int, limit: int = PAGE):
    command = _command("SEARCH", TABLE, clauses, f"LIMIT {offset},{limit}")
    return parse_search_results(_exchange(mygramdb, command))


def _mysql_count(mysql, where: str) -> int:
    return mysql.count("articles", f"enabled = 1 AND {where}")


def _mysql_ids(mysql, where: str, offset: int = 0, limit: int = 1000) -> list[int]:
    rows = mysql.execute(
        f"SELECT id FROM articles WHERE enabled = 1 AND {where} "
        f"ORDER BY id DESC LIMIT {limit} OFFSET {offset}"
    )
    return [int(row["id"]) for row in rows]


@pytest.fixture
def status(mysql, mygramdb, seed_data) -> int:
    """Insert ROWS rows under a status value no other test uses; return it.

    Every DISABLED_EVERY-th row has enabled = 0 and every NULL_EVERY-th row has
    a NULL category, so the listing has gaps and NULLs throughout.
    """
    value = 1_000_000_000 + uuid.uuid4().int % 1_000_000_000
    mysql.insert_rows(
        "articles",
        [
            {
                "title": f"List {i}",
                "content": f"list query row {i}",
                "status": value,
                "category": None if i % NULL_EVERY == 0 else "listing",
                "enabled": 0 if i % DISABLED_EVERY == 0 else 1,
            }
            for i in range(ROWS)
        ],
    )
    expected = _mysql_count(mysql, f"status = {value}")
    wait_until_value(
        lambda: _count(mygramdb, f"FILTER status={value}"),
        expected,
        timeout=SYNC_TIMEOUT,
        interval=0.5,
        description="list query rows replicated",
    )
    return value


class TestListQueries:
    """Text-less listing and counting agree with the equivalent SQL."""

    def test_count_matches_mysql(self, mysql, mygramdb, status):
        """COUNT with no search text is SELECT COUNT(*) over the enabled rows."""
        assert _count(mygramdb, f"FILTER status={status}") == _mysql_count(
            mysql, f"status = {status}"
        )
        # The whole table, once replication has caught up with every earlier test.
        wait_until_value(
            lambda: _count(mygramdb),
            mysql.count("articles", "enabled = 1"),
            timeout=SYNC_TIMEOUT,
            interval=0.5,
            description="unfiltered COUNT",
        )

    def test_unfiltered_first_page_matches_mysql(self, mysql, mygramdb, status):
        """SEARCH with no text and no FILTER pages the whole table by id DESC."""
        expected_total = mysql.count("articles", "enabled = 1")
        wait_until_value(
            lambda: _count(mygramdb),
            expected_total,
            timeout=SYNC_TIMEOUT,
            interval=0.5,
            description="unfiltered COUNT",
        )
        page = _page(mygramdb, "", 0)
        assert page.total == expected_total
        assert page.ids == _mysql_ids(mysql, "1 = 1", 0, PAGE)

    def test_pages_match_order_by_id_desc(self, mysql, mygramdb, status):
        """First, middle and last pages are ORDER BY id DESC LIMIT/OFFSET."""
        where = f"status = {status}"
        total = _mysql_count(mysql, where)
        assert total > 2 * PAGE, "fixture must span at least three pages"
        for offset in (0, PAGE, 2 * PAGE, total - 1):
            page = _page(mygramdb, f"FILTER status={status}", offset)
            assert page.total == total, f"total at offset {offset}"
            assert page.ids == _mysql_ids(mysql, where, offset, PAGE), f"ids at offset {offset}"

    @pytest.mark.parametrize("past_end", [0, 1, 1000])
    def test_offset_at_or_past_the_end_is_empty(self, mysql, mygramdb, status, past_end):
        """An offset of the match count or beyond returns no ids but the full total."""
        total = _mysql_count(mysql, f"status = {status}")
        page = _page(mygramdb, f"FILTER status={status}", total + past_end)
        assert page.ids == []
        assert page.total == total

    def test_is_null_matches_only_null_rows(self, mysql, mygramdb, status):
        """IS NULL lists exactly the NULL rows and IS NOT NULL exactly the others."""
        for clause, sql in (("IS NULL", "IS NULL"), ("IS NOT NULL", "IS NOT NULL")):
            where = f"status = {status} AND category {sql}"
            clauses = f"FILTER status={status} FILTER category {clause}"
            expected = _mysql_ids(mysql, where)
            assert expected, f"fixture has no rows for category {sql}"
            assert _count(mygramdb, clauses) == len(expected), clause
            page = _page(mygramdb, clauses, 0, 1000)
            assert page.total == len(expected), clause
            assert page.ids == expected, clause

    def test_required_filter_flip_is_followed(self, mysql, mygramdb, status):
        """Rows leave the listing when enabled goes to 0 and return when it goes back to 1."""
        where = f"status = {status}"
        clauses = f"FILTER status={status}"
        before = _mysql_ids(mysql, where)
        flipped = before[::2]
        id_list = ", ".join(str(row_id) for row_id in flipped)

        mysql.update("articles", "enabled = 0", f"id IN ({id_list})")
        wait_until_value(
            lambda: _count(mygramdb, clauses),
            len(before) - len(flipped),
            timeout=SYNC_TIMEOUT,
            interval=0.5,
            description="rows disabled",
        )
        page = _page(mygramdb, clauses, 0, 1000)
        assert page.ids == _mysql_ids(mysql, where)
        assert not set(page.ids) & set(flipped)

        mysql.update("articles", "enabled = 1", f"id IN ({id_list})")
        wait_until_value(
            lambda: _count(mygramdb, clauses),
            len(before),
            timeout=SYNC_TIMEOUT,
            interval=0.5,
            description="rows re-enabled",
        )
        assert _page(mygramdb, clauses, 0, 1000).ids == before
