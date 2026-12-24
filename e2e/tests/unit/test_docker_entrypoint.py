"""Unit tests for the container entrypoint.

The script is executed directly with /bin/sh, so these need no image and no
running service. Every run is pointed at a temporary directory and ends in a
stand-in for the server binary.
"""

from __future__ import annotations

import os
import stat
import subprocess
from pathlib import Path

import pytest

ENTRYPOINT = Path(__file__).resolve().parents[3] / "support" / "docker" / "entrypoint.sh"


def run_entrypoint(tmp_path: Path, **overrides: str) -> subprocess.CompletedProcess[str]:
    """Run the entrypoint with everything writable pointed inside tmp_path."""
    env = dict(os.environ)
    env.pop("MYSQL_PASSWORD", None)
    env.update(
        {
            "CONFIG_FILE": str(tmp_path / "config.yaml"),
            "DUMP_DIR": str(tmp_path / "dumps"),
            "MYGRAMDB_BINARY": "/usr/bin/true",
        }
    )
    env.update(overrides)
    return subprocess.run(
        ["/bin/sh", str(ENTRYPOINT), "true"],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


def test_missing_mysql_password_refuses_to_generate_a_configuration(tmp_path: Path) -> None:
    result = run_entrypoint(tmp_path)

    assert result.returncode != 0
    assert "MYSQL_PASSWORD must be set" in result.stderr
    assert not (tmp_path / "config.yaml").exists(), (
        "a configuration was written despite the missing password"
    )


def test_generated_configuration_is_not_readable_by_other_accounts(tmp_path: Path) -> None:
    result = run_entrypoint(tmp_path, MYSQL_PASSWORD="s3cret-from-the-environment")

    assert result.returncode == 0, result.stderr
    config = tmp_path / "config.yaml"
    mode = stat.S_IMODE(config.stat().st_mode)
    # The password is in the file from its first write, so the mode has to be
    # right at creation rather than tightened afterwards.
    assert mode & (stat.S_IRWXG | stat.S_IRWXO) == 0, f"config.yaml was created with mode {mode:o}"
    assert 'password: "s3cret-from-the-environment"' in config.read_text()


@pytest.mark.parametrize(
    "hostile_value",
    [
        '"\napi:\n  admin_token: ""',  # close the scalar and add a key
        "line-one\nline-two",  # a bare newline
        'quote"inside',
        "back\\slash",
    ],
)
def test_environment_values_cannot_introduce_configuration_keys(
    tmp_path: Path, hostile_value: str
) -> None:
    result = run_entrypoint(tmp_path, MYSQL_PASSWORD="placeholder", MYSQL_USER=hostile_value)

    assert result.returncode == 0, result.stderr
    text = (tmp_path / "config.yaml").read_text()
    user_lines = [line for line in text.splitlines() if line.startswith("  user:")]
    assert len(user_lines) == 1
    # Whatever the value contained, it stays inside one double-quoted scalar on
    # one line, so it cannot become a sibling key.
    assert user_lines[0].startswith('  user: "')
    assert user_lines[0].endswith('"')
    assert 'admin_token: ""' not in text.replace('  admin_token: ""', "")


def test_an_existing_configuration_is_left_alone(tmp_path: Path) -> None:
    config = tmp_path / "config.yaml"
    config.write_text("# operator supplied\n")

    result = run_entrypoint(tmp_path)

    # No password is required on this path: nothing is generated.
    assert result.returncode == 0, result.stderr
    assert config.read_text() == "# operator supplied\n"


def test_rejected_numeric_and_boolean_values_stop_before_writing(tmp_path: Path) -> None:
    port = run_entrypoint(tmp_path, MYSQL_PASSWORD="placeholder", MYSQL_PORT="3306; rm -rf /")
    assert port.returncode != 0
    assert "MYSQL_PORT must be an unsigned integer" in port.stderr

    flag = run_entrypoint(tmp_path, MYSQL_PASSWORD="placeholder", MYSQL_SSL_ENABLE="yes")
    assert flag.returncode != 0
    assert "MYSQL_SSL_ENABLE must be true or false" in flag.stderr

    assert not (tmp_path / "config.yaml").exists()


@pytest.mark.parametrize("value", ["1.2", "-1", "1e-3", "1E+2", "2.5e1"])
def test_every_number_the_configuration_accepts_passes(tmp_path: Path, value: str) -> None:
    result = run_entrypoint(tmp_path, MYSQL_PASSWORD="placeholder", BM25_K1=value)

    assert result.returncode == 0, result.stderr
    assert f"k1: {value}\n" in (tmp_path / "config.yaml").read_text()


@pytest.mark.parametrize("value", ["1e", "e3", "1.e3", "0x10", "1e3 2"])
def test_other_text_is_refused_as_a_number(tmp_path: Path, value: str) -> None:
    result = run_entrypoint(tmp_path, MYSQL_PASSWORD="placeholder", BM25_K1=value)

    assert result.returncode != 0
    assert "BM25_K1 must be a number" in result.stderr


SUMMARY = "MySQL: repl_user@mysql:3306/mydb"
CHECK_OUTPUT = "output of the configuration check"


def run_with_server(tmp_path: Path, check_status: int, *args: str, existing: bool):
    """Run the entrypoint over a server whose configuration check ends with check_status."""
    server = tmp_path / "server"
    server.write_text(
        f'#!/bin/sh\n[ "$1" = "-t" ] || {{ echo "server line"; exit 0; }}\n'
        f'echo "{CHECK_OUTPUT}"\nexit {check_status}\n'
    )
    server.chmod(0o755)
    config = tmp_path / "config.yaml"
    if existing:
        config.write_text("# operator-owned\n")
    env = {
        "PATH": os.environ["PATH"],
        "MYGRAMDB_BINARY": str(server),
        "MYSQL_PASSWORD": "placeholder",
        "CONFIG_FILE": str(config),
        "MYGRAMDB_ENDPOINT_FILE": str(tmp_path / "endpoint"),
        "DUMP_DIR": str(tmp_path / "dumps"),
    }
    return subprocess.run(
        ["sh", str(ENTRYPOINT), *args],
        env=env,
        check=False,
        capture_output=True,
        text=True,
        timeout=20,
    )


@pytest.mark.parametrize("existing", [True, False], ids=["existing", "generated"])
@pytest.mark.parametrize("args", [(), ("mygramdb",)], ids=["bare", "mygramdb"])
def test_a_started_container_logs_only_the_server(
    tmp_path: Path, existing: bool, args: tuple[str, ...]
) -> None:
    result = run_with_server(tmp_path, 0, *args, existing=existing)
    assert result.returncode == 0
    assert result.stdout == "server line\n"
    assert result.stderr == ""


@pytest.mark.parametrize("existing", [True, False], ids=["existing", "generated"])
def test_a_refused_configuration_is_named_with_the_check_output(
    tmp_path: Path, existing: bool
) -> None:
    result = run_with_server(tmp_path, 78, "mygramdb", existing=existing)
    assert result.returncode == 78
    lines = result.stdout.splitlines()
    config = tmp_path / "config.yaml"
    origin = "Using existing configuration file" if existing else "Configuration file generated at"
    assert lines[0] == f"{origin}: {config}"
    assert lines[-2:] == [CHECK_OUTPUT, "ERROR: Configuration validation failed!"]
    # The environment does not describe a file that was already there.
    assert (SUMMARY in lines) == (not existing)
    assert "server line" not in lines


@pytest.mark.parametrize("existing", [True, False], ids=["existing", "generated"])
def test_config_test_prints_its_output(tmp_path: Path, existing: bool) -> None:
    result = run_with_server(tmp_path, 0, "test-config", existing=existing)
    assert result.returncode == 0
    lines = result.stdout.splitlines()
    assert str(tmp_path / "config.yaml") in lines[0]
    assert lines[-1] == CHECK_OUTPUT
    assert (SUMMARY in lines) == (not existing)


def test_another_command_prints_only_its_own_output(tmp_path: Path) -> None:
    result = run_with_server(tmp_path, 0, "echo", "own output", existing=True)
    assert (result.stdout, result.stderr) == ("own output\n", "")


def recorded_server_calls(tmp_path: Path, *args: str) -> list[list[str]]:
    """Run the entrypoint over a recording server and return each invocation's argv."""
    calls = tmp_path / "calls"
    server = tmp_path / "server"
    server.write_text(
        f'#!/bin/sh\nfor a in "$@"; do printf "%s\\t" "$a"; done >> {calls}\necho >> {calls}\n'
    )
    server.chmod(0o755)
    config = tmp_path / "config.yaml"
    config.write_text("# operator-owned\n")
    env = {
        "PATH": os.environ["PATH"],
        "MYGRAMDB_BINARY": str(server),
        "CONFIG_FILE": str(config),
        "MYGRAMDB_ENDPOINT_FILE": str(tmp_path / "endpoint"),
        "DUMP_DIR": str(tmp_path / "dumps"),
    }
    subprocess.run(
        ["sh", str(ENTRYPOINT), *args], env=env, check=True, capture_output=True, timeout=20
    )
    return [line.split("\t")[:-1] for line in calls.read_text().splitlines()]


@pytest.mark.parametrize(
    "extra", ([], ["--schema", "/etc/my schema.json"]), ids=("bare", "options")
)
def test_server_command_forwards_its_arguments(tmp_path: Path, extra: list[str]) -> None:
    config = str(tmp_path / "config.yaml")
    assert recorded_server_calls(tmp_path, "mygramdb", *extra) == [
        ["-t", "-c", config, *extra],
        ["-c", config, *extra],
    ]


def test_no_command_starts_the_server(tmp_path: Path) -> None:
    config = str(tmp_path / "config.yaml")
    assert recorded_server_calls(tmp_path) == [["-t", "-c", config], ["-c", config]]


def test_config_test_forwards_its_arguments(tmp_path: Path) -> None:
    config = str(tmp_path / "config.yaml")
    assert recorded_server_calls(tmp_path, "test-config", "--check-source") == [
        ["-t", "-c", config, "--check-source"]
    ]
