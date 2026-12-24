"""Smoke tests for sync and info commands."""

import pytest

from lib.wait import wait_until_value

pytestmark = pytest.mark.smoke


class TestSyncAndInfo:
    """Test basic sync and info functionality."""

    def test_info_command(self, mygramdb, seed_data):
        """INFO should return valid data."""
        info = mygramdb.info()
        assert isinstance(info, dict)
        assert len(info) > 0

    def test_doc_count_matches_mysql(self, mysql, mygramdb, seed_data):
        """MygramDB holds exactly the articles its required filter admits."""
        wait_until_value(
            lambda: mygramdb.count("testdb.articles", ""),
            expected=mysql.count("articles", "enabled = 1"),
            timeout=30,
            interval=0.5,
            description="the indexed articles to match the enabled MySQL rows",
        )

    def test_tcp_ping(self, mygramdb):
        """TCP connection should work."""
        assert mygramdb.ping()
