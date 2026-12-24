"""Unit tests for the e2e entry-point scripts.

Each script runs from a copy of the tree in a temporary directory, with docker,
lsof and the server replaced by stand-ins, so no container or port is touched.
"""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import pytest

E2E = Path(__file__).resolve().parents[2]


@pytest.fixture
def tree(tmp_path: Path) -> Path:
    """A project copy holding the scripts, their configs and recording stand-ins."""
    e2e = tmp_path / "e2e"
    e2e.mkdir()
    for script in E2E.glob("*.sh"):
        shutil.copy(script, e2e)
    shutil.copytree(E2E / "docker", e2e / "docker")
    _stub(tmp_path / "build/bin/mygramdb", 'echo "server ${MYGRAM_MYSQL_PORT:-unset}" >> "$CALLS"')
    _stub(tmp_path / "build/bin/mygram-cli", ":")
    _stub(tmp_path / "python", 'echo "pytest ${MYGRAM_MYSQL_PORT:-unset}" >> "$CALLS"')
    _stub(tmp_path / "stubs/docker", 'echo "docker $*" >> "$CALLS"')
    _stub(tmp_path / "stubs/mysql", "echo MariaDB")
    _stub(tmp_path / "stubs/lsof", ":")
    return tmp_path


def _stub(path: Path, body: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"#!/bin/bash\n{body}\n")
    path.chmod(0o755)


def _run(tree: Path, script: str, **overrides: str) -> tuple[subprocess.CompletedProcess[str], str]:
    calls = tree / "calls"
    env = {k: v for k, v in os.environ.items() if not k.startswith(("MYSQL", "MYGRAM", "MARIADB"))}
    env.update(
        PATH=f"{tree / 'stubs'}:/usr/bin:/bin:/usr/sbin",
        TMPDIR=str(tree),
        CALLS=str(calls),
        E2E_PYTHON=str(tree / "python"),
    )
    env.update(overrides)
    result = subprocess.run(
        ["/bin/bash", str(tree / "e2e" / script)],
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=20,
    )
    return result, calls.read_text() if calls.exists() else ""


@pytest.mark.parametrize(
    ("script", "process"),
    [("run-all.sh", "pytest"), ("test_mariadb_replication.sh", "server")],
)
def test_server_reads_the_database_port_the_container_publishes(
    tree: Path, script: str, process: str
) -> None:
    _, calls = _run(tree, script, MYSQL_PORT="24000")

    assert f"{process} 24000\n" in calls


def test_mariadb_script_stops_when_a_port_is_taken(tree: Path) -> None:
    _stub(tree / "stubs/lsof", "echo COMMAND PID; echo other-server 1")

    result, calls = _run(tree, "test_mariadb_replication.sh")

    assert result.returncode != 0
    assert "already listening" in result.stdout
    assert "docker" not in calls


def test_matrix_stops_when_the_python_environment_cannot_be_synced(tree: Path) -> None:
    _stub(tree / "stubs/rye", "exit 1")

    result, calls = _run(tree, "run-matrix.sh", E2E_PYTHON="")

    assert result.returncode != 0
    assert "docker" not in calls


def test_mariadb_uses_the_root_password_the_tests_connect_with() -> None:
    for compose in ("docker-compose.yml", "docker-compose.mariadb.yml"):
        text = (E2E / "docker" / compose).read_text()
        assert "ROOT_PASSWORD: ${MYSQL_TEST_PASSWORD:-test_root_password}" in text, compose
