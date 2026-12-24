"""Test MySQL/MariaDB restart recovery."""

import os
import subprocess
import uuid

import pytest

from lib.wait import wait_until

pytestmark = pytest.mark.resilience

_DB_FLAVOR = os.environ.get("DB_FLAVOR", "mysql")
MYSQL_CONTAINER = "inttest_mariadb" if _DB_FLAVOR == "mariadb" else "inttest_mysql"


class TestMySQLRestart:
    """Test MygramDB recovery after MySQL restart."""

    def test_reconnect_after_restart(self, mysql, mygramdb, seed_data):
        """MygramDB should reconnect after MySQL restart."""
        # Verify initial state
        assert mygramdb.ping(), "MygramDB should be running"

        # Restart MySQL
        subprocess.run(
            ["docker", "restart", MYSQL_CONTAINER],
            check=True,
            capture_output=True,
        )

        # Wait for MySQL to come back
        wait_until(
            lambda: mysql.ping(),
            timeout=60,
            interval=2,
            description="MySQL to restart",
        )

        # The server answers throughout, so only a new row proves the reconnect.
        marker = f"rstconn_{uuid.uuid4().hex[:8]}"
        mysql.insert_rows(
            "articles",
            [
                {
                    "title": "After Restart",
                    "content": f"Content with {marker}",
                    "status": 1,
                    "category": "tech",
                    "enabled": 1,
                }
            ],
        )
        wait_until(
            lambda: mygramdb.count("testdb.articles", marker) == 1,
            timeout=60,
            interval=1,
            description="a row written after the restart",
        )

    def test_data_preserved_after_restart(self, mysql, mygramdb, seed_data):
        """Data should be preserved after MySQL restart."""
        from lib.wait import wait_until_gte

        marker = f"rstprsv_{uuid.uuid4().hex[:8]}"
        mysql.insert_rows(
            "articles",
            [
                {
                    "title": "Restart Test",
                    "content": f"Content with {marker}",
                    "status": 1,
                    "category": "tech",
                    "enabled": 1,
                }
            ],
        )

        wait_until_gte(
            lambda: mygramdb.count("testdb.articles", marker),
            minimum=1,
            timeout=30,
            interval=1,
            description="restart test data",
        )

        # Restart MySQL
        subprocess.run(
            ["docker", "restart", MYSQL_CONTAINER],
            check=True,
            capture_output=True,
        )

        # Wait for recovery
        wait_until(
            lambda: mysql.ping(),
            timeout=60,
            interval=2,
            description="MySQL recovery",
        )
        wait_until(
            lambda: mygramdb.ping(),
            timeout=60,
            interval=2,
            description="MygramDB recovery",
        )

        # Data should still be searchable
        count = mygramdb.count("testdb.articles", marker)
        assert count >= 1, "Data should be preserved after MySQL restart"
