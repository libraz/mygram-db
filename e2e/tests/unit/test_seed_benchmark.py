"""Unit tests for the seeded-dataset benchmark client."""

from __future__ import annotations

import importlib.util
import socket
import threading
from collections.abc import Iterator
from pathlib import Path
from types import ModuleType

import pytest

SEED_BENCHMARK = Path(__file__).resolve().parents[3] / "support" / "seed" / "benchmark.py"


@pytest.fixture
def seed_benchmark() -> ModuleType:
    spec = importlib.util.spec_from_file_location("seed_benchmark", SEED_BENCHMARK)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def recording_server() -> Iterator[tuple[int, list[str], list[bytes]]]:
    """Answer each connection with the next canned reply and record its request."""
    requests: list[str] = []
    replies: list[bytes] = []
    with socket.create_server(("127.0.0.1", 0)) as listener:

        def serve() -> None:
            while True:
                try:
                    conn, _ = listener.accept()
                except OSError:
                    return
                with conn:
                    requests.append(conn.recv(4096).decode())
                    conn.sendall(replies.pop(0))

        threading.Thread(target=serve, daemon=True).start()
        yield listener.getsockname()[1], requests, replies


def test_seed_search_orders_like_the_mysql_statement(
    seed_benchmark: ModuleType, recording_server: tuple[int, list[str], list[bytes]]
) -> None:
    port, requests, replies = recording_server
    replies.append(b"OK RESULTS 1 7\r\n")

    rows, _ = seed_benchmark.MygramDBClient("127.0.0.1", port).search("articles", "quantum")

    assert rows == 1
    assert requests == ["SEARCH articles quantum SORT id ASC LIMIT 100\r\n"]


@pytest.mark.parametrize("call", ["search", "count"])
def test_seed_benchmark_does_not_time_a_refusal(
    seed_benchmark: ModuleType, recording_server: tuple[int, list[str], list[bytes]], call: str
) -> None:
    port, _, replies = recording_server
    replies.append(b"ERROR 6000 Server is loading\r\n")
    client = seed_benchmark.MygramDBClient("127.0.0.1", port)

    with pytest.raises(RuntimeError, match="Server is loading"):
        getattr(client, call)("articles", "quantum")


@pytest.mark.parametrize("name", ["benchmark_mysql_search", "benchmark_mysql_count"])
def test_seed_benchmark_does_not_time_a_failed_mysql_query(
    seed_benchmark: ModuleType, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    class Cursor:
        def execute(self, _sql: str, _params: tuple) -> None:
            raise RuntimeError("table is gone")

        def close(self) -> None: ...

    class Connection:
        def cursor(self) -> Cursor:
            return Cursor()

        def close(self) -> None: ...

    monkeypatch.setattr(seed_benchmark, "_mysql_connect", lambda *_: Connection())

    stats = getattr(seed_benchmark, name)("h", 1, "u", "p", "d", "quantum", warmup=0)

    assert stats["n"] == 0
    assert "table is gone" in stats["error"]


def test_seed_benchmark_gives_mysql_the_phrase_mygramdb_searches(
    seed_benchmark: ModuleType,
) -> None:
    assert seed_benchmark.mysql_search_text("quantum physics") == '"quantum physics"'
    assert seed_benchmark.mysql_search_text("quantum") == "quantum"
