"""Recover with SYNC from replication stops that a replay cannot get past.

Every test writes events that stop any reader of the source, removes binlogs or
resets the source, so the module runs its own database container instead of the
shared one.
"""

from __future__ import annotations

import os
import re
import secrets
import socket
import subprocess
import time
import uuid
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

import mysql.connector
import pytest

from lib.mygramdb_client import MygramdbClient
from lib.mysql_client import MysqlClient
from lib.wait import wait_until

pytestmark = [
    pytest.mark.replication,
    pytest.mark.dedicated_process,
    pytest.mark.timeout(300),
]

E2E_ROOT = Path(__file__).resolve().parents[2]
PROJECT_ROOT = E2E_ROOT.parent
MYGRAMDB_BINARY = Path(os.environ.get("MYGRAMDB_BINARY", PROJECT_ROOT / "build/bin/mygramdb"))
FLAVOR = os.environ.get("DB_FLAVOR", "mysql")

UNDECODABLE = "2017"
SCHEMA = "2012"


def _free_port() -> int:
    """Return an ephemeral loopback port."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _start_container(name: str, port: int, password: str) -> None:
    """Start the database of the active matrix flavor, giving it the password by environment."""
    version = os.environ.get("MYSQL_VERSION", "8.4")
    environment = {
        "MYSQL_ROOT_PASSWORD": password,
        "MYSQL_DATABASE": "testdb",
        "MYSQL_USER": "repl_user",
        "MYSQL_PASSWORD": password,
    }
    server_args = [
        "--server-id=301",
        f"--log-bin={FLAVOR}-bin",
        "--binlog-row-image=FULL",
        "--binlog-row-metadata=FULL",
        "--character-set-server=utf8mb4",
        "--collation-server=utf8mb4_unicode_ci",
    ]
    if FLAVOR == "mariadb":
        server_args.append("--binlog-format=ROW")
    else:
        server_args += ["--gtid-mode=ON", "--enforce-gtid-consistency=ON"]
    command = [
        "docker",
        "run",
        "--detach",
        "--name",
        name,
        "--publish",
        f"127.0.0.1:{port}:3306",
        *(arg for key in environment for arg in ("-e", key)),
        "--volume",
        f"{E2E_ROOT / f'docker/{FLAVOR}-init'}:/docker-entrypoint-initdb.d:ro",
        f"{FLAVOR}:{version}",
        *server_args,
    ]
    subprocess.run(
        command,
        check=True,
        capture_output=True,
        text=True,
        timeout=120,
        env={**os.environ, **environment},
    )


@pytest.fixture(scope="module")
def source() -> Generator[MysqlClient, None, None]:
    """A database of this module's own, removed with its data afterwards."""
    name = f"mygramdb-sync-recovery-{uuid.uuid4().hex[:12]}"
    port = _free_port()
    password = secrets.token_hex(16)
    _start_container(name, port, password)
    client = MysqlClient(host="127.0.0.1", port=port, password=password)
    try:
        wait_until(client.ping, timeout=90, interval=1, description="source database to accept")
        yield client
    finally:
        subprocess.run(
            ["docker", "rm", "--force", "--volumes", name],
            check=False,
            capture_output=True,
            text=True,
            timeout=30,
        )


@dataclass
class Replica:
    """A MygramDB process following three tables of the source."""

    source: MysqlClient
    client: MygramdbClient
    a: str
    b: str
    c: str

    def create(self, *tables: str) -> None:
        """Create tables in the shape the config expects."""
        for table in tables:
            self.source.execute(
                f"CREATE TABLE {table} (id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY, "
                "content TEXT NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
            )

    def insert(self, table: str) -> str:
        """Commit one row with a unique searchable marker and return the marker."""
        marker = f"m{uuid.uuid4().hex}"
        self.source.insert_rows(table, [{"content": marker}])
        return marker

    def has(self, table: str, marker: str) -> bool:
        """Whether the row carrying the marker is searchable."""
        return self.client.count(f"testdb.{table}", marker) == 1

    def wait_applied(self, table: str) -> None:
        """Commit a row and wait for replication to deliver it."""
        marker = self.insert(table)
        wait_until(
            lambda: self.has(table, marker),
            timeout=30,
            interval=0.2,
            description=f"replication to deliver a row of {table}",
        )

    def wait_stopped(self, code: str) -> None:
        """Wait for replication to stop on the given error code."""
        wait_until(
            lambda: self.client.replication_field("status") == "failed",
            timeout=60,
            interval=0.2,
            description="replication to stop",
        )
        assert self.client.replication_field("last_error_code") == code, (
            self.client.replication_status()
        )

    def start_sync(self, table: str) -> None:
        """Start a SYNC once the previous one has released the operation slot."""
        deadline = time.monotonic() + 30
        while True:
            response = self.client.tcp_command(f"SYNC testdb.{table}")
            if not response.startswith("ERROR 4011") or time.monotonic() > deadline:
                break
            time.sleep(0.1)
        assert response.startswith("OK SYNC STARTED"), response

    def sync_result(self, table: str) -> str:
        """Wait for the running SYNC to end and return its SYNC STATUS line."""
        prefix = f"table=testdb.{table} status="
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            status = self.client.tcp_command_multiline(
                "SYNC STATUS", timeout=5.0, terminator=b"END\r\n\r\n"
            )
            for line in status.splitlines():
                if line.startswith(prefix):
                    state = line.removeprefix(prefix).split()[0]
                    if state in ("COMPLETED", "FAILED", "CANCELLED"):
                        return line.removeprefix(prefix)
            time.sleep(0.2)
        raise AssertionError(f"SYNC of {table} did not end:\n{status}")

    def sync(self, table: str) -> str:
        """Run one SYNC and return its result."""
        self.start_sync(table)
        return self.sync_result(table)

    def assert_sync_completes(self, table: str) -> None:
        """Run one SYNC, require success on this attempt and live replication after it."""
        result = self.sync(table)
        assert result.startswith("COMPLETED"), result
        assert self.client.replication_is_running(), self.client.replication_status()


@contextmanager
def _mygramdb(config: Path, client: MygramdbClient, log: Path) -> Generator[None, None, None]:
    """Run the dedicated MygramDB process."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("MYGRAM_MYSQL_")}
    with log.open("wb") as log_file:
        process = subprocess.Popen(
            [str(MYGRAMDB_BINARY), "-c", str(config)],
            stdout=log_file,
            stderr=subprocess.STDOUT,
            cwd=PROJECT_ROOT,
            env=env,
        )
        try:
            wait_until(client.ping, timeout=60, interval=0.5, description="MygramDB to accept")
            wait_until(client.health_ready, timeout=60, interval=0.5, description="MygramDB ready")
            yield
        finally:
            process.terminate()
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)


@pytest.fixture
def replica(source: MysqlClient, tmp_path: Path) -> Generator[Replica, None, None]:
    """A running replica of three fresh tables, each holding one row."""
    tcp_port, http_port = _free_port(), _free_port()
    client = MygramdbClient("127.0.0.1", tcp_port=tcp_port, http_port=http_port)
    suffix = uuid.uuid4().hex[:8]
    replica = Replica(source, client, f"a_{suffix}", f"b_{suffix}", f"c_{suffix}")
    tables = (replica.a, replica.b, replica.c)
    replica.create(*tables)
    for table in tables:
        replica.insert(table)

    (tmp_path / "dumps").mkdir()
    table_config = "".join(
        f"""
  - name: "{table}"
    primary_key: "id"
    text_source:
      column: "content"
    ngram_size: 2
    kanji_ngram_size: 1
"""
        for table in tables
    )
    config = tmp_path / "mygramdb.yaml"
    config.write_text(
        f"""mysql:
  host: "127.0.0.1"
  port: {source.config["port"]}
  user: "repl_user"
  password: "{source.config["password"]}"
  database: "testdb"
  use_gtid: true
  connect_timeout_ms: 5000
  datetime_timezone: "+00:00"
tables:{table_config}
replication:
  enable: true
  auto_initial_snapshot: true
  server_id: 399999
  start_from: "snapshot"
dump:
  dir: "{tmp_path / "dumps"}"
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
  level: "debug"
  format: "json"
  file: ""
""",
        encoding="utf-8",
    )
    with _mygramdb(config, client, tmp_path / "mygramdb.log"):
        replica.wait_applied(replica.a)
        yield replica
    for table in tables:
        source.execute(f"DROP TABLE IF EXISTS {table}")


def _commit_through_xa(source: MysqlClient, table: str) -> str:
    """Commit a row with a two-phase transaction, whose rows a reader cannot apply."""
    marker = f"m{uuid.uuid4().hex}"
    xid = f"'{uuid.uuid4().hex}'"
    conn = source._connect()
    try:
        cursor = conn.cursor()
        cursor.execute(f"XA START {xid}")
        cursor.execute(f"INSERT INTO {table} (content) VALUES (%s)", (marker,))
        for statement in ("XA END", "XA PREPARE", "XA COMMIT"):
            cursor.execute(f"{statement} {xid}")
        cursor.close()
    finally:
        conn.close()
    return marker


def _purge_past(source: MysqlClient) -> None:
    """Rotate the binlog and remove every file before the new one."""
    if source.execute("SHOW GLOBAL VARIABLES LIKE 'slave_connections_needed_for_purge'"):
        source.execute("SET GLOBAL slave_connections_needed_for_purge = 0")
    source.execute("FLUSH BINARY LOGS")
    current = source.execute("SHOW BINARY LOGS")[-1]["Log_name"]

    def only_current_remains() -> bool:
        # A dump thread of the stopped replica holds its file until it notices the disconnect.
        source.execute(f"PURGE BINARY LOGS TO '{current}'")
        return source.execute("SHOW BINARY LOGS")[0]["Log_name"] == current

    wait_until(only_current_remains, timeout=60, interval=1, description="old binlogs to be purged")


def test_first_sync_recovers_from_a_reported_purge(replica: Replica) -> None:
    """Replication that already stopped on a purged position needs one SYNC."""
    assert replica.client.replication_stop()
    marker = replica.insert(replica.a)
    _purge_past(replica.source)
    replica.client.tcp_command("REPLICATION START")
    wait_until(
        lambda: replica.client.replication_field("status") == "failed",
        timeout=60,
        interval=0.2,
        description="replication to report the purged position",
    )

    replica.assert_sync_completes(replica.a)

    assert replica.has(replica.a, marker)
    replica.wait_applied(replica.b)


def test_second_sync_recovers_from_a_purge_found_by_the_first(replica: Replica) -> None:
    """A stop by hand records nothing, so the first SYNC finds the purge and the next one passes."""
    assert replica.client.replication_stop()
    marker = replica.insert(replica.a)
    _purge_past(replica.source)

    first = replica.sync(replica.a)
    assert first.startswith("FAILED"), first

    replica.assert_sync_completes(replica.a)
    assert replica.has(replica.a, marker)
    replica.wait_applied(replica.b)


def test_cancelled_sync_does_not_lose_the_way_past_an_undecodable_event(replica: Replica) -> None:
    """A cancelled SYNC clears the reported error, but the next SYNC still recovers."""
    marker = _commit_through_xa(replica.source, replica.a)
    replica.wait_stopped(UNDECODABLE)

    # The lock keeps the snapshot query waiting, so the SYNC cannot end before it is cancelled.
    blocker = replica.source._connect()
    try:
        cursor = blocker.cursor()
        cursor.execute(f"LOCK TABLES {replica.a} WRITE")
        replica.start_sync(replica.a)
        response = replica.client.tcp_command("SYNC STOP")
        assert response.startswith("OK SYNC CANCELLATION REQUESTED"), response
        cursor.execute("UNLOCK TABLES")
        cursor.close()
    finally:
        blocker.close()
    cancelled = replica.sync_result(replica.a)
    assert cancelled.startswith("CANCELLED"), cancelled

    replica.assert_sync_completes(replica.a)
    assert replica.has(replica.a, marker)
    replica.wait_applied(replica.b)


@pytest.mark.parametrize("stopped_by_hand", [False, True], ids=["live", "stopped"])
@pytest.mark.parametrize("statements", [1, 2], ids=["one-statement", "two-statements"])
@pytest.mark.parametrize("first", ["a", "b"])
def test_dropped_tables_recover_by_syncing_the_table_named(
    replica: Replica, stopped_by_hand: bool, statements: int, first: str
) -> None:
    """Following the table each failure names recovers both dropped tables."""
    a, b = replica.a, replica.b
    if stopped_by_hand:
        assert replica.client.replication_stop()
    if statements == 1:
        replica.source.execute(f"DROP TABLE {a}, {b}")
    else:
        replica.source.execute(f"DROP TABLE {a}")
        replica.source.execute(f"DROP TABLE {b}")
    if not stopped_by_hand:
        replica.wait_stopped(SCHEMA)
    replica.create(a, b)
    rows = {table: replica.insert(table) for table in (a, b)}

    target = a if first == "a" else b
    named: list[str] = []
    while True:
        result = replica.sync(target)
        if result.startswith("COMPLETED"):
            break
        match = re.search(r"\(table (?:testdb\.)?(\w+)", result)
        assert match, f"the failure must name the table to SYNC: {result}"
        target = match.group(1)
        named.append(target)
        assert len(named) <= 2, f"recovery did not converge: {named}"

    # A replay from the stop runs into the drop of whichever table it does not suppress.
    other = b if first == "a" else a
    if statements == 1:
        expected = [other] if stopped_by_hand else []
    elif first == "a" and not stopped_by_hand:
        expected = [b]
    else:
        expected = [other, a if first == "a" else b]
    assert named == expected

    replica.assert_sync_completes(b if target == a else a)
    for table, marker in rows.items():
        assert replica.has(table, marker)
        replica.wait_applied(table)


def test_unrelated_table_keeps_failing_and_names_the_dropped_one(replica: Replica) -> None:
    """A SYNC of a table the drop did not touch cannot get past it."""
    replica.source.execute(f"DROP TABLE {replica.a}")
    replica.wait_stopped(SCHEMA)
    replica.create(replica.a)

    for _ in range(2):
        result = replica.sync(replica.c)
        assert result.startswith("FAILED"), result
        assert replica.a in result, result

    replica.assert_sync_completes(replica.a)


def test_replayable_stop_keeps_the_commits_of_other_tables(replica: Replica) -> None:
    """A drop of only the synced table can be replayed, so no other table loses a row."""
    replica.source.execute(f"DROP TABLE {replica.a}")
    replica.wait_stopped(SCHEMA)
    replica.create(replica.a)
    synced = replica.insert(replica.a)
    untouched = replica.insert(replica.c)

    replica.assert_sync_completes(replica.a)

    assert replica.has(replica.a, synced)
    wait_until(
        lambda: replica.has(replica.c, untouched),
        timeout=30,
        interval=0.2,
        description="the row written to the other table while replication was stopped",
    )


def test_sync_recovers_after_loading_a_dump_from_before_the_event(replica: Replica) -> None:
    """Loading an older dump puts the undecodable event ahead again."""
    client = replica.client
    assert client.dump_save()

    def saved() -> bool:
        status = client.tcp_command_multiline("DUMP STATUS", timeout=5.0, terminator=b"END\r\n")
        assert "status: FAILED" not in status, status
        return "status: COMPLETED" in status and "save_in_progress: false" in status

    wait_until(saved, timeout=60, interval=0.25, description="DUMP SAVE")

    marker = _commit_through_xa(replica.source, replica.a)
    replica.wait_stopped(UNDECODABLE)
    replica.assert_sync_completes(replica.a)

    assert client.dump_load(), "the dump must load while replication runs"
    replica.wait_stopped(UNDECODABLE)
    assert not replica.has(replica.a, marker)

    replica.assert_sync_completes(replica.a)
    assert replica.has(replica.a, marker)
    replica.wait_applied(replica.b)


@pytest.mark.mysql_only
def test_sync_recovers_after_the_source_reset_its_gtid_history(replica: Replica) -> None:
    """The same server with a shorter history is recognized and needs one SYNC."""
    assert replica.client.replication_stop()
    replica.source.execute("RESET BINARY LOGS AND GTIDS")
    marker = replica.insert(replica.a)
    replica.client.tcp_command("REPLICATION START")
    wait_until(
        lambda: replica.client.replication_field("status") == "failed",
        timeout=60,
        interval=0.2,
        description="replication to report the reset history",
    )

    replica.assert_sync_completes(replica.a)
    assert replica.has(replica.a, marker)
    replica.wait_applied(replica.b)


def _run_in_one_session(source: MysqlClient, statements: list[str]) -> None:
    """Run the statements on one connection, so they share a transaction."""
    conn = source._connect()
    try:
        cursor = conn.cursor()
        for statement in statements:
            cursor.execute(statement)
        cursor.close()
    finally:
        conn.close()


@pytest.fixture
def non_transactional_table(source: MysqlClient) -> Generator[str, None, None]:
    """A table that no config names and that cannot roll back."""
    table = f"log_{uuid.uuid4().hex[:8]}"
    source.execute(f"CREATE TABLE {table} (id INT) ENGINE=MyISAM")
    yield table
    source.execute(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.mariadb_only
@pytest.mark.parametrize("case", ["savepoint", "temporary-table"])
def test_logged_rollback_of_applied_rows_stops_until_a_sync(
    replica: Replica, non_transactional_table: str, case: str
) -> None:
    """The source logs these rolled-back rows, and the replica has already applied them."""
    discarded = f"m{uuid.uuid4().hex}"
    insert = f"INSERT INTO {replica.a} (content) VALUES ('{discarded}')"
    if case == "savepoint":
        body = [
            f"INSERT INTO {non_transactional_table} VALUES (1)",
            "SAVEPOINT sp",
            insert,
            "ROLLBACK TO SAVEPOINT sp",
            "COMMIT",
        ]
    else:
        body = ["CREATE TEMPORARY TABLE scratch (id INT)", insert, "ROLLBACK"]
    _run_in_one_session(replica.source, ["START TRANSACTION", *body])

    replica.wait_stopped(UNDECODABLE)

    replica.assert_sync_completes(replica.a)
    assert not replica.has(replica.a, discarded)
    replica.wait_applied(replica.a)
    replica.wait_applied(replica.b)


@pytest.mark.parametrize("partial", [False, True], ids=["whole", "savepoint"])
def test_rollback_on_transactional_tables_alone_does_not_stop(
    replica: Replica, partial: bool
) -> None:
    """The source discards these rows without logging them."""
    kept, discarded = (f"m{uuid.uuid4().hex}" for _ in range(2))
    insert = f"INSERT INTO {replica.a} (content) VALUES ('{{}}')"
    if partial:
        body = [
            insert.format(kept),
            "SAVEPOINT sp",
            insert.format(discarded),
            "ROLLBACK TO SAVEPOINT sp",
            "COMMIT",
        ]
    else:
        body = [insert.format(discarded), "ROLLBACK"]
    _run_in_one_session(replica.source, ["START TRANSACTION", *body])

    replica.wait_applied(replica.a)
    assert replica.client.replication_is_running(), replica.client.replication_status()
    assert not replica.has(replica.a, discarded)
    if partial:
        assert replica.has(replica.a, kept)


@pytest.mark.mysql_only
def test_source_refuses_to_mix_engines_in_a_transaction(
    replica: Replica, non_transactional_table: str
) -> None:
    """With GTID consistency enforced MySQL never logs the mixed transaction."""
    with pytest.raises(mysql.connector.Error) as refused:
        _run_in_one_session(
            replica.source,
            [
                "START TRANSACTION",
                f"INSERT INTO {replica.a} (content) VALUES ('x')",
                f"INSERT INTO {non_transactional_table} VALUES (1)",
            ],
        )
    assert refused.value.errno == 1785  # ER_GTID_UNSAFE_NON_TRANSACTIONAL_TABLE

    replica.wait_applied(replica.a)
    assert replica.client.replication_is_running(), replica.client.replication_status()
