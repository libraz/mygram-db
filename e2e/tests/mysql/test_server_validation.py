"""MySQL server configuration validation tests.

Replaces C++ ConnectionValidatorIntegrationTest with Python e2e tests.
Verifies that the MySQL server is configured correctly for binlog replication.
"""

from __future__ import annotations

import json
import os
import re
import socket
import subprocess
import time
from pathlib import Path

import pytest

from lib.mysql_client import MysqlClient

pytestmark = [pytest.mark.mysql, pytest.mark.usefixtures("mygramdb")]

PROJECT_ROOT = Path(__file__).parents[3]
E2E_ROOT = PROJECT_ROOT / "e2e"
MYGRAMDB_BINARY = Path(
    os.environ.get("MYGRAMDB_BINARY", PROJECT_ROOT / "build" / "bin" / "mygramdb")
)
MYSQL_PORT = int(os.environ.get("MYSQL_PORT", "23306"))
SOURCE_DATABASE = "testdb"
SOURCE_TABLE = "articles"
EXIT_CONFIG = 78
EXIT_FAILURE = 1
# One line per error: "[<code description> (<code>)] <message>"; the description contains spaces.
ERROR_LINE = re.compile(r"^\[[^\[\]]+ \(\d+\)\] ")


class TestServerValidation:
    """Verify MySQL server settings required for binlog replication."""

    def test_gtid_mode_enabled(self, mysql: MysqlClient, db_flavor: str) -> None:
        """GTID mode must be ON for replication (MySQL) or always-on (MariaDB)."""
        if db_flavor == "mariadb":
            # MariaDB doesn't have gtid_mode variable; GTID is always enabled
            result = mysql.execute("SELECT @@gtid_current_pos AS pos")
            assert len(result) == 1
        else:
            result = mysql.execute("SHOW VARIABLES LIKE 'gtid_mode'")
            assert len(result) == 1
            assert result[0]["Value"] == "ON"

    def test_binlog_format_row(self, mysql: MysqlClient) -> None:
        """binlog_format must be ROW."""
        result = mysql.execute("SHOW VARIABLES LIKE 'binlog_format'")
        assert len(result) == 1
        assert result[0]["Value"].upper() == "ROW"

    def test_binlog_row_image_full(self, mysql: MysqlClient) -> None:
        """binlog_row_image must be FULL."""
        result = mysql.execute("SHOW VARIABLES LIKE 'binlog_row_image'")
        assert len(result) == 1
        assert result[0]["Value"].upper() == "FULL"

    def test_binlog_row_metadata_full(self, mysql: MysqlClient) -> None:
        """binlog_row_metadata must be FULL so TABLE_MAP events carry column names."""
        result = mysql.execute("SHOW VARIABLES LIKE 'binlog_row_metadata'")
        assert len(result) == 1
        assert result[0]["Value"].upper() == "FULL"

    def test_startup_rejects_binlog_row_metadata_minimal(self, mysql: MysqlClient) -> None:
        """A source without full row metadata must stop startup before any snapshot."""
        config_path = Path(
            os.environ.get("MYGRAMDB_CONFIG", E2E_ROOT / "docker" / "mygramdb-test.yaml")
        )
        binary = Path(
            os.environ.get("MYGRAMDB_BINARY", PROJECT_ROOT / "build" / "bin" / "mygramdb")
        )

        try:
            mysql.execute("SET GLOBAL binlog_row_metadata = MINIMAL")
            result = subprocess.run(
                [str(binary), "-c", str(config_path)],
                cwd=PROJECT_ROOT,
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )
            output = result.stdout + result.stderr
            assert result.returncode != 0, output
            assert "binlog_row_metadata" in output and "FULL" in output, output
        finally:
            mysql.execute("SET GLOBAL binlog_row_metadata = FULL")

    def test_server_uuid_valid(self, mysql: MysqlClient, db_flavor: str) -> None:
        """Server UUID (MySQL) or server_id (MariaDB) must be valid."""
        if db_flavor == "mariadb":
            result = mysql.execute("SELECT @@server_id AS id")
            assert len(result) == 1
            assert int(result[0]["id"]) > 0
        else:
            result = mysql.execute("SHOW VARIABLES LIKE 'server_uuid'")
            assert len(result) == 1
            uuid_pattern = r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
            assert re.match(uuid_pattern, result[0]["Value"])

    def test_required_tables_exist(self, mysql: MysqlClient) -> None:
        """Test database must have the articles table."""
        result = mysql.execute("SHOW TABLES LIKE 'articles'")
        assert len(result) > 0

    def test_missing_table_detected(self, mysql: MysqlClient) -> None:
        """Non-existent table should return empty result."""
        result = mysql.execute("SHOW TABLES LIKE 'nonexistent_xyz'")
        assert len(result) == 0


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _write_config(
    tmp_path: Path,
    *,
    replication: bool,
    auto_snapshot: bool,
    load_on_startup: bool,
    source: str,
) -> Path:
    """Config for one source condition.

    The condition is ok, server_refused, table_refused, auth_refused or unreachable.
    table_refused declares a string column as an int filter; server_refused relies on the
    caller lowering binlog_row_metadata; auth_refused sets a wrong password; unreachable
    points at a port nothing listens on.
    """
    port = _free_port() if source == "unreachable" else MYSQL_PORT
    password = "wrong_password" if source == "auth_refused" else "test_password"
    filter_type = "int" if source == "table_refused" else "string"
    config = f"""mysql:
  host: "127.0.0.1"
  port: {port}
  user: "repl_user"
  password: "{password}"
  database: "{SOURCE_DATABASE}"
  use_gtid: true
  connect_timeout_ms: 5000
  datetime_timezone: "+00:00"

tables:
  - name: "{SOURCE_TABLE}"
    primary_key: "id"
    text_source:
      column: "content"
    filters:
      - name: "category"
        type: "{filter_type}"
    ngram_size: 2
    kanji_ngram_size: 1

replication:
  enable: {str(replication).lower()}
  auto_initial_snapshot: {str(auto_snapshot).lower()}
  server_id: 199994
  start_from: "snapshot"

dump:
  dir: "{tmp_path}"
  interval_sec: 0
  load_on_startup: {str(load_on_startup).lower()}

api:
  tcp:
    bind: "127.0.0.1"
    port: {_free_port()}
  http:
    enable: false

network:
  allow_cidrs:
    - "0.0.0.0/0"

logging:
  level: "info"
  format: "json"
  file: ""
"""
    path = tmp_path / "check-source.yaml"
    path.write_text(config, encoding="utf-8")
    return path


def _env() -> dict[str, str]:
    env = os.environ.copy()
    for name in list(env):
        if name.startswith("MYGRAM_MYSQL_"):
            del env[name]
    return env


def _run(args: list[str], timeout: float) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [str(MYGRAMDB_BINARY), *args],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
        env=_env(),
    )


def _error_lines(stderr: str) -> list[str]:
    return [line for line in stderr.splitlines() if ERROR_LINE.match(line)]


def _startup_error(output: str) -> str:
    """The error startup logged before exiting."""
    for line in output.splitlines():
        if '"initialization_failed"' not in line:
            continue
        return str(json.loads(line[line.index("{") :])["error"])
    raise AssertionError(f"startup logged no initialization failure:\n{output}")


def _expected_check_source_exit(
    replication: bool, auto_snapshot: bool, load_on_startup: bool, source: str
) -> int:
    if not (replication or auto_snapshot or load_on_startup):
        return 0
    if source == "unreachable":
        return EXIT_FAILURE
    if not replication or source == "ok":
        return 0
    return EXIT_CONFIG


# Pairwise over (replication, auto_initial_snapshot, load_on_startup, source condition).
CHECK_SOURCE_ROWS = [
    (False, True, True, "server_refused"),
    (True, False, False, "unreachable"),
    (True, False, True, "ok"),
    (False, False, False, "server_refused"),
    (False, True, False, "ok"),
    (True, True, False, "table_refused"),
    (True, False, True, "server_refused"),
    (False, True, True, "unreachable"),
    (False, False, True, "table_refused"),
]


class TestCheckSource:
    """`--check-source` reports what startup would refuse, with startup's exit status and line."""

    @pytest.mark.timeout(240)
    @pytest.mark.parametrize(
        ("replication", "auto_snapshot", "load_on_startup", "source"), CHECK_SOURCE_ROWS
    )
    def test_check_source_matches_startup(
        self,
        tmp_path: Path,
        mysql: MysqlClient,
        replication: bool,
        auto_snapshot: bool,
        load_on_startup: bool,
        source: str,
    ) -> None:
        config_path = _write_config(
            tmp_path,
            replication=replication,
            auto_snapshot=auto_snapshot,
            load_on_startup=load_on_startup,
            source=source,
        )
        expected = _expected_check_source_exit(replication, auto_snapshot, load_on_startup, source)
        connects = replication or auto_snapshot or load_on_startup
        try:
            if source == "server_refused":
                mysql.execute("SET GLOBAL binlog_row_metadata = MINIMAL")
            checked = _run(["--check-source", "-c", str(config_path)], timeout=60)
            check_output = checked.stdout + checked.stderr
            assert checked.returncode == expected, check_output
            if not connects:
                assert "does not connect to MySQL" in checked.stdout, check_output
                return
            if expected == 0:
                assert _error_lines(checked.stderr) == [], check_output
                return
            errors = _error_lines(checked.stderr)
            assert errors, check_output

            started = _run(["-c", str(config_path)], timeout=120)
            start_output = started.stdout + started.stderr
            assert started.returncode == expected, start_output
            assert _startup_error(start_output) == errors[0]
        finally:
            if source == "server_refused":
                mysql.execute("SET GLOBAL binlog_row_metadata = FULL")

    def test_check_source_prefixes_the_table_refusal(self, tmp_path: Path) -> None:
        config_path = _write_config(
            tmp_path,
            replication=True,
            auto_snapshot=False,
            load_on_startup=False,
            source="table_refused",
        )
        checked = _run(["--check-source", "-c", str(config_path)], timeout=60)
        output = checked.stdout + checked.stderr
        assert checked.returncode == EXIT_CONFIG, output
        errors = _error_lines(checked.stderr)
        assert len(errors) == 1, output
        qualified = f"{SOURCE_DATABASE}.{SOURCE_TABLE}"
        assert f"Table '{qualified}' does not meet the table requirements: " in errors[0]
        assert "category" in errors[0]

    @pytest.mark.timeout(120)
    def test_check_source_refused_credentials_exit_78_and_startup_stops_at_once(
        self, tmp_path: Path
    ) -> None:
        config_path = _write_config(
            tmp_path,
            replication=True,
            auto_snapshot=False,
            load_on_startup=False,
            source="auth_refused",
        )
        checked = _run(["--check-source", "-c", str(config_path)], timeout=60)
        check_output = checked.stdout + checked.stderr
        assert checked.returncode == EXIT_CONFIG, check_output
        errors = _error_lines(checked.stderr)
        assert len(errors) == 1, check_output

        began = time.monotonic()
        started = _run(["-c", str(config_path)], timeout=60)
        elapsed = time.monotonic() - began
        start_output = started.stdout + started.stderr
        assert started.returncode == EXIT_CONFIG, start_output
        assert _startup_error(start_output) == errors[0]
        # Retrying refused credentials would take over 30 s of backoff.
        assert elapsed < 15, f"startup took {elapsed:.1f} s"
