"""Global pytest fixtures for MygramDB e2e tests."""

from __future__ import annotations

import itertools
import os
import signal
import subprocess
import time
from collections.abc import Generator
from pathlib import Path

import pytest

from lib.metrics import MetricsSnapshot
from lib.mygramdb_client import MygramdbClient
from lib.mysql_client import MysqlClient
from lib.wait import wait_until

# Constants
DB_FLAVOR = os.environ.get("DB_FLAVOR", "mysql")  # "mysql" or "mariadb"
MYSQL_CONTAINER = "inttest_mariadb" if DB_FLAVOR == "mariadb" else "inttest_mysql"
MYSQL_HOST = "127.0.0.1"
MYSQL_PORT = int(os.environ.get("MYSQL_PORT", "23306"))
MYGRAMDB_HOST = "127.0.0.1"
MYGRAMDB_TCP_PORT = int(os.environ.get("MYGRAMDB_TCP_PORT", "11016"))
MYGRAMDB_HTTP_PORT = int(os.environ.get("MYGRAMDB_HTTP_PORT", "20080"))

PROJECT_ROOT = Path(__file__).parent.parent
MYGRAMDB_BINARY = Path(
    os.environ.get("MYGRAMDB_BINARY", PROJECT_ROOT / "build" / "bin" / "mygramdb")
)
MYGRAMDB_CONFIG = Path(
    os.environ.get("MYGRAMDB_CONFIG", Path(__file__).parent / "docker" / "mygramdb-test.yaml")
)
MYGRAMDB_LOG = Path(os.environ.get("MYGRAMDB_LOG", "/tmp/mygramdb-e2e.log"))
MYGRAMDB_DUMP_DIR = Path(
    os.environ.get("MYGRAMDB_DUMP_DIR", PROJECT_ROOT / "e2e" / "results" / "dumps")
)


def _mysql_major_minor(version_str: str) -> tuple[int, int]:
    """Parse a server version string (e.g. '26.10.0', '11.8.9-MariaDB') into (major, minor)."""
    major, minor = (version_str.split(".") + ["0"])[:2]
    return int(major), int("".join(itertools.takewhile(str.isdigit, minor)) or 0)


@pytest.fixture(scope="session")
def db_flavor() -> str:
    """Database flavor: 'mysql' or 'mariadb'."""
    return DB_FLAVOR


def pytest_collection_modifyitems(config, items):
    """Apply environment-dependent skips for specialized database fixtures."""
    skip_mysql_only = pytest.mark.skip(reason="MySQL-only test (requires ngram FULLTEXT)")
    skip_mariadb_only = pytest.mark.skip(reason="MariaDB-only test")
    for item in items:
        if DB_FLAVOR == "mariadb" and "mysql_only" in item.keywords:
            item.add_marker(skip_mysql_only)
        if DB_FLAVOR != "mariadb" and "mariadb_only" in item.keywords:
            item.add_marker(skip_mariadb_only)


@pytest.fixture(scope="session")
def mysql() -> MysqlClient:
    """Session-scoped MySQL client connected to the test database."""
    client = MysqlClient(
        host=MYSQL_HOST,
        port=MYSQL_PORT,
        user="root",
        password=os.environ.get("MYSQL_TEST_PASSWORD", "test_root_password"),
        database="testdb",
    )
    wait_until(
        lambda: client.ping(),
        timeout=60,
        interval=2,
        description="MySQL to be ready",
    )
    return client


@pytest.fixture(scope="session")
def mysql_version(mysql: MysqlClient) -> tuple[int, int]:
    """Running server's (major, minor); MYSQL_VERSION is an image tag, not a version."""
    return _mysql_major_minor(mysql.execute("SELECT VERSION() AS v")[0]["v"])


STALE_SERVER_TERM_TIMEOUT = 10.0
STALE_SERVER_KILL_TIMEOUT = 5.0


def _tcp_listener_pids(port: int) -> list[int]:
    """Return the pids holding a TCP LISTEN socket on the given port."""
    try:
        result = subprocess.run(
            ["lsof", "-nP", "-t", f"-iTCP:{port}", "-sTCP:LISTEN"],
            capture_output=True,
            text=True,
            timeout=5,
        )
    except FileNotFoundError:
        pytest.fail("lsof not found; it is required to check the MygramDB ports before startup")
    # lsof exits 1 when nothing matches.
    if result.returncode not in (0, 1):
        pytest.fail(
            f"lsof failed for port {port} (exit {result.returncode}): {result.stderr.strip()}"
        )
    return sorted({int(line) for line in result.stdout.split()})


def _process_executable(pid: int) -> Path | None:
    """Return the resolved executable path of pid, or None if it has exited."""
    proc_exe = Path(f"/proc/{pid}/exe")
    if proc_exe.parent.is_dir():
        try:
            # Linux keeps the link valid after a rebuild but appends " (deleted)".
            return Path(os.readlink(proc_exe).removesuffix(" (deleted)"))
        except FileNotFoundError:
            return None
        except PermissionError:
            # Another user's process; never the suite's own server.
            return proc_exe
    # macOS ps prints the full path as executed for comm.
    result = subprocess.run(
        ["ps", "-o", "comm=", "-p", str(pid)], capture_output=True, text=True, timeout=5
    )
    comm = result.stdout.strip()
    if not comm:
        return None
    # A relative path was resolved against the fixture's cwd when the server was spawned.
    return (PROJECT_ROOT / comm).resolve()


def _process_command(pid: int) -> str:
    """Return the full command line of pid for diagnostics."""
    result = subprocess.run(
        ["ps", "-o", "command=", "-p", str(pid)], capture_output=True, text=True, timeout=5
    )
    return result.stdout.strip() or "<exited>"


def _wait_for_exit(pid: int, timeout: float) -> bool:
    """Poll until pid no longer exists; return False on timeout."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True
        time.sleep(0.2)
    return False


def _terminate_stale_mygramdb_on_port(port: int, env_var: str, config_key: str) -> None:
    """Stop a MygramDB server left listening on port by a previous run.

    Only the suite's own binary may be signalled: anything else listening on the port
    (another project's container, the Docker engine) belongs to someone else, so the
    fixture fails instead.
    """
    binary = MYGRAMDB_BINARY.resolve()
    for pid in _tcp_listener_pids(port):
        exe = _process_executable(pid)
        if exe is None:
            continue
        if exe != binary:
            pytest.fail(
                f"Port {port} is held by pid {pid} ({_process_command(pid)}), "
                f"which is not {binary}. Free the port, or change it by setting {env_var} "
                f"and {config_key} in {MYGRAMDB_CONFIG} to the same free port."
            )
        try:
            os.kill(pid, signal.SIGTERM)
            if _wait_for_exit(pid, STALE_SERVER_TERM_TIMEOUT):
                continue
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            continue
        if not _wait_for_exit(pid, STALE_SERVER_KILL_TIMEOUT):
            pytest.fail(f"Stale MygramDB pid {pid} on port {port} survived SIGKILL")


@pytest.fixture(scope="session")
def mygramdb_process() -> Generator[subprocess.Popen, None, None]:
    """Start MygramDB binary and yield the process. Teardown sends SIGTERM."""
    if not MYGRAMDB_BINARY.exists():
        pytest.fail(
            f"MygramDB binary not found at {MYGRAMDB_BINARY}. "
            f"Run 'cmake --build build --parallel' first."
        )
    if not MYGRAMDB_CONFIG.exists():
        pytest.fail(f"MygramDB config not found at {MYGRAMDB_CONFIG}")

    _terminate_stale_mygramdb_on_port(MYGRAMDB_TCP_PORT, "MYGRAMDB_TCP_PORT", "api.tcp.port")
    _terminate_stale_mygramdb_on_port(MYGRAMDB_HTTP_PORT, "MYGRAMDB_HTTP_PORT", "api.http.port")

    MYGRAMDB_DUMP_DIR.mkdir(parents=True, exist_ok=True)

    log_file = open(MYGRAMDB_LOG, "w")  # noqa: SIM115
    proc = subprocess.Popen(
        [str(MYGRAMDB_BINARY), "-c", str(MYGRAMDB_CONFIG)],
        stdout=log_file,
        stderr=subprocess.STDOUT,
        cwd=str(PROJECT_ROOT),
    )

    yield proc

    # Teardown: graceful shutdown
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
    log_file.close()


@pytest.fixture(scope="session")
def mygramdb(mygramdb_process: subprocess.Popen) -> MygramdbClient:
    """Session-scoped MygramDB client."""
    client = MygramdbClient(
        host=MYGRAMDB_HOST,
        tcp_port=MYGRAMDB_TCP_PORT,
        http_port=MYGRAMDB_HTTP_PORT,
    )
    wait_until(
        lambda: client.ping(),
        timeout=90,
        interval=2,
        description="MygramDB to accept connections",
    )
    return client


@pytest.fixture(scope="session")
def setup_vector_table(mysql: MysqlClient, mysql_version: tuple[int, int], db_flavor: str) -> bool:
    """Create VECTOR table if MySQL >= 9.0. Returns True if created."""
    if db_flavor == "mariadb" or mysql_version[0] < 9:
        return False
    mysql.execute(
        "CREATE TABLE IF NOT EXISTS vec_articles ("
        "  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,"
        "  title VARCHAR(255) NOT NULL,"
        "  content TEXT NOT NULL,"
        "  embedding VECTOR(3) NOT NULL,"
        "  status INT NOT NULL DEFAULT 1,"
        "  enabled TINYINT NOT NULL DEFAULT 1,"
        "  PRIMARY KEY (id)"
        ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"
    )
    return True


@pytest.fixture(scope="session")
def seed_data(mysql: MysqlClient, mygramdb: MygramdbClient) -> None:
    """Seed test data and wait for sync to complete."""
    from lib.data_generator import DataGenerator

    gen = DataGenerator(seed=42)

    # Seed articles
    rows = gen.generate_articles(count=100)
    mysql.insert_rows("articles", rows)
    mygramdb.sync("testdb.articles")

    # Seed products
    product_rows = gen.generate_products(count=50)
    mysql.insert_rows("products", product_rows)
    mygramdb.sync("testdb.products")

    # Readiness is intentionally all-table: initialize the configured
    # post-filter table as well, even though its fixture-specific rows are
    # populated by later tests.
    mygramdb.sync("testdb.post_filter_docs")

    def _doc_count() -> bool:
        info = mygramdb.info()
        count = info.get("total_documents", info.get("doc_count", info.get("documents", 0)))
        return count >= 130  # ~100 articles + ~50 products (some filtered by enabled=1)

    wait_until(
        _doc_count,
        timeout=30,
        interval=1,
        description="MygramDB to sync seed data (articles + products)",
    )


@pytest.fixture
def clear_cache(mygramdb: MygramdbClient) -> None:
    """Clear MygramDB query cache before the test."""
    mygramdb.cache_clear()


@pytest.fixture
def metrics_snapshot(mygramdb: MygramdbClient) -> Generator[dict, None, None]:
    """Capture metrics before and after a test. Yields the 'before' snapshot."""
    before = MetricsSnapshot.capture(mygramdb)
    yield {"before": before, "after_fn": lambda: MetricsSnapshot.capture(mygramdb)}


@pytest.fixture(autouse=True)
def ensure_replication(request: pytest.FixtureRequest) -> None:
    """Ensure replication is running before each test.

    Some tests (e.g., resilience) stop/start replication and may leave it
    in a stopped state. This fixture automatically restarts it.
    After MySQL restart, REPLICATION START may fail with stale connections,
    so we fall back to SYNC which creates fresh connections.
    """
    if request.node.get_closest_marker("dedicated_process") is not None:
        return

    mygramdb = request.getfixturevalue("mygramdb")
    status = mygramdb.replication_status()
    if "running" in status.lower():
        return

    # Try REPLICATION START first (fast path)
    for _ in range(5):
        resp = mygramdb.tcp_command("REPLICATION START", timeout=10.0)
        if resp and ("STARTED" in resp or "already" in resp.lower() or "running" in resp.lower()):
            time.sleep(1)
            return
        if resp and "stopping" in resp.lower():
            time.sleep(3)
            continue
        time.sleep(1)

    # REPLICATION START failed (likely stale MySQL connection after restart).
    # SYNC creates a fresh connection and restarts replication.
    mygramdb.sync("testdb.articles", timeout=30)
