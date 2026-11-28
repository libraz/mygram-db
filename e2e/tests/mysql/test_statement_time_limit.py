"""A source-wide statement time limit must not cut off the initial load.

With @@GLOBAL.max_execution_time (MySQL) or @@GLOBAL.max_statement_time (MariaDB)
set low, a plain client session's full SELECT of the table is aborted. MygramDB
lifts the limit for each of its own sessions, so the same table loads in full
under the non-privileged replication account.
"""

from __future__ import annotations

import os
import socket
import subprocess
from pathlib import Path

import mysql.connector
import pytest

from lib.mygramdb_client import MygramdbClient
from lib.mysql_client import MysqlClient
from lib.wait import wait_until

pytestmark = [pytest.mark.mysql, pytest.mark.dedicated_process]

E2E_ROOT = Path(__file__).resolve().parents[2]
PROJECT_ROOT = E2E_ROOT.parent
MYGRAMDB_BINARY = Path(os.environ.get("MYGRAMDB_BINARY", PROJECT_ROOT / "build/bin/mygramdb"))
MYSQL_HOST = "127.0.0.1"
MYSQL_PORT = int(os.environ.get("MYSQL_PORT", "23306"))
REPL_USER = "repl_user"
REPL_PASSWORD = "test_password"

DATABASE = "testdb"
TABLE = "_e2e_statement_time_limit"
TERM = "stlrow"
# 2^18 rows of ~210 bytes: a full read takes well over the 50 ms limit.
DOUBLINGS = 18
# Errors a statement cut off by the execution time limit reports.
STATEMENT_TIMEOUT_ERRNOS = {3024, 1969}


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _limit_variable(db_flavor: str) -> tuple[str, str]:
    """Variable name and the 50 ms value in that variable's unit."""
    if db_flavor == "mariadb":
        return "max_statement_time", "0.05"
    return "max_execution_time", "50"


def _config(tcp_port: int, http_port: int, dump_dir: Path) -> str:
    return f"""mysql:
  host: "{MYSQL_HOST}"
  port: {MYSQL_PORT}
  user: "{REPL_USER}"
  password: "{REPL_PASSWORD}"
  database: "{DATABASE}"
  use_gtid: true
  connect_timeout_ms: 5000
  datetime_timezone: "+00:00"

tables:
  - name: "{TABLE}"
    primary_key: "id"
    text_source:
      column: "content"
    ngram_size: 2
    kanji_ngram_size: 1

build:
  batch_size: 5000
  parallelism: 1

replication:
  enable: true
  server_id: 199995
  start_from: "snapshot"

dump:
  dir: "{dump_dir}"
  interval_sec: 0

api:
  tcp:
    bind: "127.0.0.1"
    port: {tcp_port}
  http:
    enable: true
    bind: "127.0.0.1"
    port: {http_port}

network:
  allow_cidrs:
    - "0.0.0.0/0"

logging:
  level: "info"
  format: "json"
  file: ""
"""


def _seed(mysql: MysqlClient) -> int:
    mysql.execute(f"DROP TABLE IF EXISTS {TABLE}")
    mysql.execute(
        f"CREATE TABLE {TABLE} (id INT AUTO_INCREMENT PRIMARY KEY, content VARCHAR(255) NOT NULL)"
    )
    mysql.execute(
        f"INSERT INTO {TABLE} (content) VALUES (CONCAT('{TERM} ', REPEAT('abcdefghij', 20)))"
    )
    for _ in range(DOUBLINGS):
        mysql.execute(f"INSERT INTO {TABLE} (content) SELECT content FROM {TABLE}")
    return mysql.count(TABLE)


def _plain_session_full_select_errno() -> int | None:
    """Run the full SELECT from a fresh replication-account session; return its errno."""
    conn = mysql.connector.connect(
        host=MYSQL_HOST,
        port=MYSQL_PORT,
        user=REPL_USER,
        password=REPL_PASSWORD,
        database=DATABASE,
    )
    try:
        cursor = conn.cursor()
        try:
            cursor.execute(f"SELECT id, content FROM {TABLE}")
            cursor.fetchall()
        except mysql.connector.Error as exc:
            return int(exc.errno)
        finally:
            cursor.close()
    finally:
        conn.close()
    return None


@pytest.mark.timeout(300)
def test_initial_load_completes_under_a_source_statement_time_limit(
    tmp_path: Path, mysql: MysqlClient, db_flavor: str
) -> None:
    variable, limit = _limit_variable(db_flavor)
    expected_rows = _seed(mysql)
    original = mysql.execute(f"SELECT @@GLOBAL.{variable} AS value")[0]["value"]
    log_path = tmp_path / "statement-time-limit.log"
    process = None
    try:
        mysql.execute(f"SET GLOBAL {variable} = {limit}")

        errno = _plain_session_full_select_errno()
        assert errno in STATEMENT_TIMEOUT_ERRNOS, (
            f"control SELECT was not cut off by {variable}={limit} (errno {errno}); "
            "the table is too small to prove anything"
        )

        tcp_port = _free_port()
        http_port = _free_port()
        config_path = tmp_path / "statement-time-limit.yaml"
        config_path.write_text(_config(tcp_port, http_port, tmp_path), encoding="utf-8")
        env = os.environ.copy()
        for name in (
            "MYGRAM_MYSQL_HOST",
            "MYGRAM_MYSQL_PORT",
            "MYGRAM_MYSQL_USER",
            "MYGRAM_MYSQL_PASSWORD",
            "MYGRAM_MYSQL_DATABASE",
        ):
            env.pop(name, None)

        with log_path.open("w", encoding="utf-8") as log_file:
            process = subprocess.Popen(
                [str(MYGRAMDB_BINARY), "-c", str(config_path)],
                stdout=log_file,
                stderr=subprocess.STDOUT,
                cwd=PROJECT_ROOT,
                env=env,
            )
            client = MygramdbClient("127.0.0.1", tcp_port=tcp_port, http_port=http_port)
            wait_until(client.ping, timeout=90, interval=0.5, description="server")
            assert client.sync(f"{DATABASE}.{TABLE}", timeout=180), "initial SYNC did not complete"
            wait_until(client.health_ready, timeout=180, interval=0.5, description="initial load")

            assert client.count(TABLE, TERM) == expected_rows

        log_text = log_path.read_text(encoding="utf-8")
        assert "session_statement_limit_not_lifted" not in log_text
    finally:
        mysql.execute(f"SET GLOBAL {variable} = {original}")
        if process is not None and process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        mysql.execute(f"DROP TABLE IF EXISTS {TABLE}")
