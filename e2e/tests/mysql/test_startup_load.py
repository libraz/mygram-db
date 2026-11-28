"""The server listens first; the startup loader fills each table in the background.

The MySQL endpoint is a fault proxy so the snapshot SELECT can be held or
reset while the server's readiness and its refusals are observed.
"""

from __future__ import annotations

import os
import signal
import socket
import subprocess
from collections.abc import Callable, Generator
from contextlib import contextmanager
from pathlib import Path

import pytest

from lib.mygramdb_client import MygramdbClient
from lib.mysql_client import MysqlClient
from lib.mysql_fault_proxy import MySQLFaultProxy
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
TERM = "startupload"
SEED_ROWS = 50
INFO_TERMINATOR = b"END\r\n"

REASON_IN_PROGRESS = "Initial load is in progress"
REASON_RETRY = "Initial load failed and will be retried"

TABLE_A = "_e2e_startup_load_a"
TABLE_B = "_e2e_startup_load_b"


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _identity(table: str) -> str:
    return f"{DATABASE}.{table}"


def _snapshot_select(table: str) -> bytes:
    """A fragment that matches the table's snapshot SELECT and no other statement."""
    return f"FROM `{DATABASE}`.`{table}` ORDER BY".encode()


def _config(
    proxy_port: int,
    tcp_port: int,
    http_port: int,
    dump_dir: Path,
    tables: list[str],
    *,
    replication: bool = True,
) -> str:
    table_blocks = "".join(
        f"""  - name: "{table}"
    primary_key: "id"
    text_source:
      column: "content"
    ngram_size: 2
    kanji_ngram_size: 1
"""
        for table in tables
    )
    return f"""mysql:
  host: "{MYSQL_HOST}"
  port: {proxy_port}
  user: "{REPL_USER}"
  password: "{REPL_PASSWORD}"
  database: "{DATABASE}"
  use_gtid: true
  connect_timeout_ms: 5000
  read_timeout_ms: 120000
  datetime_timezone: "+00:00"

tables:
{table_blocks}
build:
  batch_size: 5000
  parallelism: 1

replication:
  enable: {str(replication).lower()}
  auto_initial_snapshot: true
  server_id: 199990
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
    - "127.0.0.0/8"

logging:
  level: "info"
  format: "json"
  file: ""
"""


def _info(client: MygramdbClient) -> str:
    return client.tcp_command_multiline("INFO", timeout=5.0, terminator=INFO_TERMINATOR)


def _reason(client: MygramdbClient) -> str | None:
    for line in _info(client).splitlines():
        line = line.strip()
        if line.startswith("readiness_reason:"):
            return line.split(":", 1)[1].strip()
    return None


def _wait_reason(client: MygramdbClient, expected: str, timeout: float = 30.0) -> None:
    wait_until(
        lambda: _reason(client) == expected,
        timeout=timeout,
        interval=0.2,
        description=f"readiness reason {expected!r}",
    )


def _wait_ready(client: MygramdbClient, timeout: float = 90.0) -> None:
    wait_until(client.health_ready, timeout=timeout, interval=0.25, description="readiness")


def _wait_listening(client: MygramdbClient, description: str) -> None:
    wait_until(client.ping, timeout=30, interval=0.25, description=description)


def _wait_count(
    client: MygramdbClient, mysql: MysqlClient, table: str, timeout: float = 30.0
) -> None:
    wait_until(
        lambda: client.count(_identity(table), TERM) == mysql.count(table),
        timeout=timeout,
        interval=0.25,
        description=f"{table} count to match MySQL",
    )


def _search(client: MygramdbClient, table: str) -> str:
    return client.tcp_command(f"SEARCH {_identity(table)} {TERM}")


def _insert(mysql: MysqlClient, table: str, label: str, rows: int = 3) -> None:
    mysql.insert_rows(table, [{"content": f"{TERM} {label} {i}"} for i in range(rows)])


@pytest.fixture
def proxy() -> Generator[MySQLFaultProxy, None, None]:
    with MySQLFaultProxy(MYSQL_HOST, MYSQL_PORT) as fault_proxy:
        yield fault_proxy


@pytest.fixture
def seed_tables(mysql: MysqlClient) -> Generator[Callable[..., None], None, None]:
    created: list[str] = []

    def seed(*tables: str) -> None:
        for table in tables:
            mysql.execute(f"DROP TABLE IF EXISTS {table}")
            mysql.execute(
                f"CREATE TABLE {table} "
                "(id INT AUTO_INCREMENT PRIMARY KEY, content VARCHAR(255) NOT NULL)"
            )
            created.append(table)
            _insert(mysql, table, "seed", SEED_ROWS)

    yield seed
    for table in created:
        mysql.execute(f"DROP TABLE IF EXISTS {table}")


@contextmanager
def _server(
    tmp_path: Path,
    proxy: MySQLFaultProxy,
    tables: list[str],
    *,
    replication: bool = True,
) -> Generator[tuple[MygramdbClient, subprocess.Popen[str], Path], None, None]:
    """Launch a dedicated server whose MySQL endpoint is the fault proxy."""
    tcp_port = _free_port()
    http_port = _free_port()
    config_path = tmp_path / "startup-load.yaml"
    config_path.write_text(
        _config(
            proxy.port, tcp_port, http_port, tmp_path / "dumps", tables, replication=replication
        ),
        encoding="utf-8",
    )
    log_path = tmp_path / "startup-load.log"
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
            text=True,
        )
        client = MygramdbClient("127.0.0.1", tcp_port=tcp_port, http_port=http_port)
        try:
            yield client, process, log_path
        finally:
            proxy.release_hold()
            if process.poll() is None:
                process.send_signal(signal.SIGTERM)
                try:
                    process.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)


@pytest.mark.timeout(180)
def test_held_snapshot_select_serves_not_ready_until_released(
    tmp_path: Path, mysql: MysqlClient, proxy: MySQLFaultProxy, seed_tables: Callable[..., None]
) -> None:
    seed_tables(TABLE_A)
    proxy.arm_query_hold(_snapshot_select(TABLE_A))

    with _server(tmp_path, proxy, [TABLE_A]) as (client, process, _log):
        _wait_listening(client, "TCP accept while loading")
        assert proxy.wait_for_hold(30), "snapshot SELECT never reached the proxy"
        assert process.poll() is None

        info = _info(client)
        assert "readiness: not_ready" in info, info
        _wait_reason(client, REASON_IN_PROGRESS)

        resp = _search(client, TABLE_A)
        assert "ERROR 6029" in resp and "is synchronizing" in resp, resp
        status, _body = client.http_get_with_status("/health/ready")
        assert status == 503

        proxy.release_hold()
        _wait_ready(client)
        assert client.count(_identity(TABLE_A), TERM) == mysql.count(TABLE_A)


@pytest.mark.timeout(180)
def test_reset_snapshot_connection_is_retried_after_backoff(
    tmp_path: Path, mysql: MysqlClient, proxy: MySQLFaultProxy, seed_tables: Callable[..., None]
) -> None:
    seed_tables(TABLE_A)
    proxy.arm_query_reset_once(_snapshot_select(TABLE_A))

    with _server(tmp_path, proxy, [TABLE_A]) as (client, process, _log):
        _wait_listening(client, "TCP accept while loading")
        assert proxy.wait_for_fault(30), "snapshot SELECT was never reset"

        _wait_reason(client, REASON_RETRY)
        assert process.poll() is None
        assert "readiness: not_ready" in _info(client)

        resp = _search(client, TABLE_A)
        assert "ERROR 6029" in resp and "has no initial data yet" in resp, resp

        _wait_ready(client)
        assert process.poll() is None
        assert client.count(_identity(TABLE_A), TERM) == mysql.count(TABLE_A)


@pytest.mark.timeout(180)
def test_two_tables_load_in_order_and_replicate(
    tmp_path: Path, mysql: MysqlClient, proxy: MySQLFaultProxy, seed_tables: Callable[..., None]
) -> None:
    seed_tables(TABLE_A, TABLE_B)
    proxy.arm_query_hold(_snapshot_select(TABLE_A))

    with _server(tmp_path, proxy, [TABLE_A, TABLE_B]) as (client, _process, _log):
        assert proxy.wait_for_hold(30), "snapshot SELECT never reached the proxy"

        # Rows committed after the snapshot started must arrive through replication.
        _insert(mysql, TABLE_A, "during-load")
        _insert(mysql, TABLE_B, "during-load")

        proxy.release_hold()
        _wait_ready(client)
        _wait_count(client, mysql, TABLE_A)
        _wait_count(client, mysql, TABLE_B)

        _insert(mysql, TABLE_A, "after-ready")
        _insert(mysql, TABLE_B, "after-ready")
        _wait_count(client, mysql, TABLE_A)
        _wait_count(client, mysql, TABLE_B)


@pytest.mark.timeout(180)
def test_startup_load_without_replication_becomes_ready(
    tmp_path: Path, mysql: MysqlClient, proxy: MySQLFaultProxy, seed_tables: Callable[..., None]
) -> None:
    seed_tables(TABLE_A)

    with _server(tmp_path, proxy, [TABLE_A], replication=False) as (client, process, _log):
        _wait_listening(client, "TCP accept")
        _wait_ready(client)
        assert process.poll() is None
        assert client.count(_identity(TABLE_A), TERM) == mysql.count(TABLE_A)


@pytest.mark.timeout(180)
def test_server_ready_is_logged_once_after_listening(
    tmp_path: Path, mysql: MysqlClient, proxy: MySQLFaultProxy, seed_tables: Callable[..., None]
) -> None:
    seed_tables(TABLE_A, TABLE_B)

    with _server(tmp_path, proxy, [TABLE_A, TABLE_B]) as (client, _process, log_path):
        _wait_listening(client, "TCP accept")
        _wait_ready(client)
        _wait_count(client, mysql, TABLE_A)
        _wait_count(client, mysql, TABLE_B)
        # Further traffic must not emit a second readiness event.
        _insert(mysql, TABLE_A, "after-ready")
        _wait_count(client, mysql, TABLE_A)

    log_text = log_path.read_text(encoding="utf-8")
    listening = '"event":"server_listening"'
    ready = '"event":"server_ready"'
    assert log_text.count(ready) == 1, log_text
    assert listening in log_text, log_text
    assert log_text.index(listening) < log_text.index(ready)
    # Readiness follows the last table's load, not the listen.
    assert log_text.rindex('"event":"sync_completed"') < log_text.index(ready), log_text
