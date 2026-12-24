"""Check that the container health check probes the endpoint the server was given."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).resolve().parents[3] / "support/docker"


@pytest.fixture
def container(tmp_path: Path) -> dict[str, str]:
    """Environment with a stand-in server and a CLI that records its arguments."""
    server = tmp_path / "bin/mygramdb"
    server.parent.mkdir()
    server.write_text(
        "#!/bin/sh\n"
        f'case " $* " in *" -t "*) ;; *) echo "$*" > {tmp_path}/started; '
        f"cat > {tmp_path}/stdin; exit 0 ;; esac\n"
        'cat > /dev/null\nprintf "%s\\n" "$CONFIG_TEST_OUTPUT"\nexit "${CONFIG_TEST_STATUS:-0}"\n'
    )
    cli = tmp_path / "cli"
    cli.write_text(f'#!/bin/sh\necho "$*" > {tmp_path}/probe\nexit "${{CLI_STATUS:-0}}"\n')
    for script in (server, cli):
        script.chmod(0o755)
    (tmp_path / "config.yaml").write_text("# operator-owned\n")
    return {
        "PATH": f"{server.parent}:{os.environ['PATH']}",
        "MYGRAMDB_BINARY": str(server),
        "MYGRAM_CLI": str(cli),
        "MYGRAMDB_ENDPOINT_FILE": str(tmp_path / "endpoint"),
        "CONFIG_FILE": str(tmp_path / "config.yaml"),
        "DUMP_DIR": str(tmp_path / "dumps"),
    }


def run(
    script: str, env: dict[str, str], *args: str, stdin: Path = Path(os.devnull)
) -> subprocess.CompletedProcess[str]:
    with stdin.open() as source:
        return subprocess.run(
            ["sh", str(SCRIPTS / script), *args],
            env=env,
            stdin=source,
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )


@pytest.mark.parametrize(
    ("line", "probe"),
    [
        ("  API TCP: 127.0.0.1:11016", "-h 127.0.0.1 -p 11016 INFO"),
        ("  API TCP: 0.0.0.0:12000", "-h 127.0.0.1 -p 12000 INFO"),
        ("  API TCP: :::12000", "-h 127.0.0.1 -p 12000 INFO"),
        ("  API TCP: 172.20.0.5:11016", "-h 172.20.0.5 -p 11016 INFO"),
        ("  API Unix socket: /run/my gram.sock", "-s /run/my gram.sock INFO"),
    ],
)
def test_probes_the_configured_endpoint(
    container: dict[str, str], tmp_path: Path, line: str, probe: str
) -> None:
    container["CONFIG_TEST_OUTPUT"] = f"Configuration details:\n{line}\n  Replication: enabled"
    started = run("entrypoint.sh", container, "mygramdb")
    assert started.returncode == 0, started.stderr

    assert run("healthcheck.sh", container).returncode == 0
    assert (tmp_path / "probe").read_text().strip() == probe


@pytest.mark.parametrize(
    ("line", "probe"),
    [
        ("  API TCP: 0.0.0.0:12000", "-h 127.0.0.1 -p 12000 INFO"),
        ("  API TCP: :::12000", "-h 127.0.0.1 -p 12000 INFO"),
        ("  API TCP: 172.20.0.5:11016", "-h 172.20.0.5 -p 11016 INFO"),
        ("  API Unix socket: /run/my gram.sock", "-s /run/my gram.sock INFO"),
    ],
)
def test_probes_the_configured_endpoint_when_generation_is_skipped(
    container: dict[str, str], tmp_path: Path, line: str, probe: str
) -> None:
    container |= {"SKIP_CONFIG_GEN": "true", "CONFIG_TEST_OUTPUT": line}
    started = run("entrypoint.sh", container, "mygramdb", "-c", "mounted.yaml")
    assert (started.returncode, started.stdout, started.stderr) == (0, "", "")
    assert (tmp_path / "started").read_text() == "-c mounted.yaml\n"

    assert run("healthcheck.sh", container).returncode == 0
    assert (tmp_path / "probe").read_text().strip() == probe


def test_a_refused_configuration_still_starts_when_generation_is_skipped(
    container: dict[str, str], tmp_path: Path
) -> None:
    container |= {"SKIP_CONFIG_GEN": "true", "CONFIG_TEST_STATUS": "78"}
    (tmp_path / "endpoint").write_text("unix /run/earlier.sock\n")
    assert run("entrypoint.sh", container, "mygramdb", "-c", "mounted.yaml").returncode == 0
    assert (tmp_path / "started").read_text() == "-c mounted.yaml\n"

    assert run("healthcheck.sh", container).returncode == 0
    assert (tmp_path / "probe").read_text().strip() == "-h 127.0.0.1 -p 11016 INFO"


def test_the_server_receives_stdin_when_generation_is_skipped(
    container: dict[str, str], tmp_path: Path
) -> None:
    container["SKIP_CONFIG_GEN"] = "true"
    config = tmp_path / "config.yaml"
    result = run("entrypoint.sh", container, "mygramdb", "-c", "/dev/stdin", stdin=config)
    assert result.returncode == 0
    assert (tmp_path / "stdin").read_text() == config.read_text()


def test_another_command_runs_unchanged_when_generation_is_skipped(
    container: dict[str, str], tmp_path: Path
) -> None:
    container["SKIP_CONFIG_GEN"] = "true"
    command = f"echo wrapped >> {tmp_path}/started; exit 7"
    assert run("entrypoint.sh", container, "sh", "-c", command).returncode == 7
    assert (tmp_path / "started").read_text() == "wrapped\n"
    assert not (tmp_path / "endpoint").exists()


def test_probes_the_default_endpoint_without_a_record(
    container: dict[str, str], tmp_path: Path
) -> None:
    assert run("healthcheck.sh", container).returncode == 0
    assert (tmp_path / "probe").read_text().strip() == "-h 127.0.0.1 -p 11016 INFO"


@pytest.mark.parametrize("record", ["", "unknown", "tcp", "tcp 127.0.0.1", "tcp h 1x", "unix "])
def test_an_unusable_record_is_unhealthy(
    container: dict[str, str], tmp_path: Path, record: str
) -> None:
    (tmp_path / "endpoint").write_text(record + "\n")
    result = run("healthcheck.sh", container)
    assert result.returncode == 1
    assert "does not name an endpoint" in result.stderr
    assert not (tmp_path / "probe").exists()


def test_a_configuration_test_without_an_endpoint_is_unhealthy(container: dict[str, str]) -> None:
    container["CONFIG_TEST_OUTPUT"] = "Configuration details:"
    assert run("entrypoint.sh", container, "mygramdb").returncode == 0
    assert run("healthcheck.sh", container).returncode == 1


def test_no_answer_is_unhealthy(container: dict[str, str]) -> None:
    container["CLI_STATUS"] = "1"
    result = run("healthcheck.sh", container)
    assert result.returncode == 1
    assert "no answer on tcp 127.0.0.1 11016" in result.stderr
