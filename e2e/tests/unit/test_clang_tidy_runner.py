"""Unit tests for how the clang-tidy runner reports a failed analysis."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

RUNNER = Path(__file__).resolve().parents[3] / "support" / "dev" / "run-clang-tidy.sh"
WARNING = 'echo "$PWD/src/a.cpp:1:1: warning: finding"'
ERROR = 'echo "/usr/include/x.h:1:1: error: cannot compile"; exit 1'


def _run(tmp_path: Path, tool: str, *args: str) -> subprocess.CompletedProcess[str]:
    """Run the runner over a one-file project whose clang-tidy is the given shell body."""
    project = tmp_path / "project"
    (project / "src").mkdir(parents=True)
    (project / "build").mkdir()
    (project / "build" / "compile_commands.json").write_text("[]")
    source = project / "src" / "a.cpp"
    source.write_text("int a;\n")
    git = ["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-C", str(project)]
    subprocess.run([*git, "init", "-q"], check=True)
    subprocess.run([*git, "add", "src"], check=True)
    subprocess.run([*git, "commit", "-q", "--no-verify", "-m", "a"], check=True)
    source.write_text("int b;\n")
    stubs = tmp_path / "stubs"
    stubs.mkdir()
    for name in ("clang-tidy", "run-clang-tidy"):
        (stubs / name).write_text(f"#!/bin/bash\n{tool}\n")
        (stubs / name).chmod(0o755)
    return subprocess.run(
        ["bash", str(RUNNER), *args],
        cwd=project,
        env={**os.environ, "PATH": f"{stubs}:{os.environ['PATH']}"},
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )


@pytest.mark.parametrize("args", [(), ("--diff",)], ids=["full", "diff"])
def test_a_failed_analysis_fails_the_run(tmp_path: Path, args: tuple[str, ...]) -> None:
    result = _run(tmp_path, ERROR, *args)

    assert result.returncode != 0
    assert "cannot compile" in result.stdout
    assert "No warnings found" not in result.stdout


@pytest.mark.parametrize("args", [(), ("--diff",)], ids=["full", "diff"])
@pytest.mark.parametrize("tool", [WARNING, ":"], ids=["warning", "clean"])
def test_warnings_stay_informational(tmp_path: Path, tool: str, args: tuple[str, ...]) -> None:
    result = _run(tmp_path, tool, *args)

    assert result.returncode == 0, result.stdout + result.stderr
    assert ("warning: finding" in result.stdout) == (tool == WARNING)
