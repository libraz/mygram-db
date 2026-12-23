"""Check which tests support/dev/test-diff.sh runs for a changed file."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[3] / "support/dev/test-diff.sh"

pytestmark = pytest.mark.skipif(
    not (shutil.which("ctest") and shutil.which("jq")), reason="needs ctest and jq"
)

# The suite name differs from the executable's in case, as it does for the client.
CTEST_FILE = """
add_test(SlowFirst.Case "{bin}/mygramclient_test")
set_tests_properties(SlowFirst.Case PROPERTIES LABELS "SLOW")
add_test(Other.Case "{bin}/other_test")
add_test(MygramClientTest.Case "{bin}/mygramclient_test")
add_test(StressOnly.Case "{bin}/stress_test")
set_tests_properties(StressOnly.Case PROPERTIES LABELS "LOAD")
"""


def run_for_change(tmp_path: Path, changed: str, exit_status: int = 0) -> tuple[int, set[str]]:
    """Commit a change to one file and return the exit code and the tests that ran."""
    binaries = tmp_path / "build/bin"
    binaries.mkdir(parents=True)
    for name in ("mygramclient_test", "other_test", "stress_test"):
        (binaries / name).write_text(f"#!/bin/sh\nexit {exit_status}\n")
        (binaries / name).chmod(0o755)
    (tmp_path / "build/CTestTestfile.cmake").write_text(CTEST_FILE.format(bin=binaries))
    script = tmp_path / "support/dev/test-diff.sh"
    script.parent.mkdir(parents=True)
    shutil.copy(SCRIPT, script)

    git = ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "core.hooksPath="]
    subprocess.run([*git, "init", "-q"], cwd=tmp_path, check=True)
    subprocess.run([*git, "commit", "-qm", "base", "--allow-empty"], cwd=tmp_path, check=True)
    source = tmp_path / changed
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_text("// changed\n")
    subprocess.run([*git, "add", changed], cwd=tmp_path, check=True)
    subprocess.run([*git, "commit", "-qm", "change"], cwd=tmp_path, check=True)

    result = subprocess.run(
        ["bash", str(script), "HEAD~1", "HEAD"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    ran = {line.split()[3] for line in result.stdout.splitlines() if " Test #" in line}
    return result.returncode, ran


def test_runs_the_fast_tests_of_the_matching_executable(tmp_path: Path) -> None:
    changed = "src/client/mygramclient.cpp"
    assert run_for_change(tmp_path, changed) == (0, {"MygramClientTest.Case"})


def test_runs_everything_when_no_executable_matches(tmp_path: Path) -> None:
    changed = "src/client/mygramclient_part.cpp"
    assert run_for_change(tmp_path, changed) == (0, {"Other.Case", "MygramClientTest.Case"})


def test_reports_a_failing_test(tmp_path: Path) -> None:
    status, ran = run_for_change(tmp_path, "src/client/mygramclient.cpp", exit_status=1)
    assert status != 0
    assert ran == {"MygramClientTest.Case"}


def test_an_executable_with_only_excluded_tests_is_not_an_error(tmp_path: Path) -> None:
    assert run_for_change(tmp_path, "tests/index/stress_test.cpp") == (0, set())
