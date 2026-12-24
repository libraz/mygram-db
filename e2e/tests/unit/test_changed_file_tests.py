"""Check which tests support/dev/test-diff.sh runs for a changed file."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

SUPPORT = Path(__file__).resolve().parents[3] / "support/dev"

pytestmark = pytest.mark.skipif(
    not (shutil.which("ctest") and shutil.which("jq")), reason="needs ctest and jq"
)

# The suite name differs from the executable's in case, as it does for the client.
CTEST_FILE = """
add_test(SlowFirst.Case "{bin}/client_test")
set_tests_properties(SlowFirst.Case PROPERTIES LABELS "SLOW")
add_test(Other.Case "{bin}/other_test")
add_test(ClientTest.Case "{bin}/client_test")
add_test(StressOnly.Case "{bin}/stress_test")
set_tests_properties(StressOnly.Case PROPERTIES LABELS "LOAD")
add_test(ReadsSpec.Case "{bin}/spec_test")
add_test(Script.Case "sh" "-c" "exit 0")
"""
EVERY_FAST_TEST = {"Other.Case", "ClientTest.Case", "ReadsSpec.Case", "Script.Case"}
# Their inputs are not all in the build's records, so they run for every change.
ALWAYS = {"ReadsSpec.Case", "Script.Case"}

# Target, its sources with the headers each one reads, and the libraries it links.
TARGETS: dict[str, tuple[dict[str, list[str]], list[str]]] = {
    "base": ({"src/base.cpp": ["src/base.h"]}, []),
    "client": ({"src/client/connect.cpp": ["src/client/client.h", "src/base.h"]}, []),
    "client_test": ({"tests/client_test.cpp": ["src/client/client.h"]}, ["client", "base"]),
    "other_test": ({"tests/other_test.cpp": []}, ["base"]),
    "stress_test": ({"tests/stress_test.cpp": []}, []),
    "spec_test": ({"tests/spec_test.cpp": []}, []),
}
BUILT_AT = 1_700_000_000


def write_build(root: Path, exit_status: int, relative: bool) -> None:
    """Lay out the records that a Makefile build of TARGETS leaves behind.

    With ``relative``, a file the compiler read is named from the directory it ran in,
    as a compiler cache with a base directory writes it.
    """
    build = root / "build"
    compiled_in = build / "src/deep"
    compiled_in.mkdir(parents=True)
    (build / "bin").mkdir()
    (build / "CTestTestfile.cmake").write_text(CTEST_FILE.format(bin=build / "bin"))
    commands = []
    for target, (sources, libraries) in TARGETS.items():
        directory = build / f"CMakeFiles/{target}.dir"
        objects = []
        for source, headers in sources.items():
            for name in (source, *headers):
                (root / name).parent.mkdir(parents=True, exist_ok=True)
                (root / name).write_text("// base\n")
                os.utime(root / name, (BUILT_AT - 10, BUILT_AT - 10))
            output = f"CMakeFiles/{target}.dir/{source}.o"
            objects.append(output)
            depfile = build / f"{output}.d"
            depfile.parent.mkdir(parents=True, exist_ok=True)
            depfile.write_text(
                f"{output}: \\\n  "
                + " \\\n  ".join(
                    os.path.relpath(root / n, compiled_in) if relative else str(root / n)
                    for n in (source, *headers)
                )
                + "\n"
            )
            os.utime(depfile, (BUILT_AT, BUILT_AT))
            define = f'-DSPEC_DIR=\\"{root}/spec\\" ' if target == "spec_test" else ""
            commands.append(
                {
                    "directory": str(compiled_in),
                    "command": f"c++ {define}-o {output} -c {root / source}",
                    "file": str(root / source),
                    "output": output,
                }
            )
        if target.endswith("_test"):
            program = build / "bin" / target
            program.write_text(f"#!/bin/sh\nexit {exit_status}\n")
            program.chmod(0o755)
            archives = " ".join(f"lib/lib{name}.a" for name in libraries)
            link = f"c++ {' '.join(objects)} -o bin/{target} {archives}\n"
        else:
            link = f"ar qc lib/lib{target}.a {' '.join(objects)}\nranlib lib/lib{target}.a\n"
        (directory / "link.txt").write_text(link)
    (build / "compile_commands.json").write_text(json.dumps(commands))
    os.utime(build / "compile_commands.json", (BUILT_AT, BUILT_AT))


def run_for_change(
    tmp_path: Path,
    changed: str,
    exit_status: int = 0,
    *,
    age: int = -10,
    without: str = "",
    relative: bool = False,
) -> tuple[int, set[str]]:
    """Commit a change to one file and return the exit code and the tests that ran.

    The file is modified ``age`` seconds after the build. ``without`` names a
    file under build/ that the build did not leave behind.
    """
    script = tmp_path / "support/dev/test-diff.sh"
    script.parent.mkdir(parents=True)
    for name in ("test-diff.sh", "affected_tests.py"):
        shutil.copy(SUPPORT / name, script.parent)
    write_build(tmp_path, exit_status, relative)
    if without:
        (tmp_path / "build" / without).unlink()

    git = ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "core.hooksPath="]
    subprocess.run([*git, "init", "-q"], cwd=tmp_path, check=True)
    subprocess.run([*git, "commit", "-qm", "base", "--allow-empty"], cwd=tmp_path, check=True)
    source = tmp_path / changed
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_text("// changed\n")
    os.utime(source, (BUILT_AT + age, BUILT_AT + age))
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


@pytest.mark.parametrize("relative", [False, True], ids=["absolute", "relative"])
@pytest.mark.parametrize(
    ("changed", "tests"),
    [
        ("tests/client_test.cpp", {"ClientTest.Case"}),
        ("src/client/connect.cpp", {"ClientTest.Case"}),
        ("src/client/client.h", {"ClientTest.Case"}),
        ("src/base.cpp", {"ClientTest.Case", "Other.Case"}),
        ("src/base.h", {"ClientTest.Case", "Other.Case"}),
    ],
)
def test_runs_the_fast_tests_that_link_the_file(
    tmp_path: Path, changed: str, tests: set[str], relative: bool
) -> None:
    assert run_for_change(tmp_path, changed, relative=relative) == (0, tests | ALWAYS)


@pytest.mark.parametrize("changed", ["src/client/new_part.cpp", "README.md", "CMakeLists.txt"])
def test_runs_everything_for_a_file_no_test_is_built_from(tmp_path: Path, changed: str) -> None:
    assert run_for_change(tmp_path, changed) == (0, EVERY_FAST_TEST)


def test_runs_everything_when_the_file_is_newer_than_the_build(tmp_path: Path) -> None:
    assert run_for_change(tmp_path, "src/client/connect.cpp", age=10) == (0, EVERY_FAST_TEST)


@pytest.mark.parametrize(
    "missing",
    ["compile_commands.json", "CMakeFiles/other_test.dir/tests/other_test.cpp.o.d"],
)
def test_runs_everything_when_the_build_is_incomplete(tmp_path: Path, missing: str) -> None:
    ran = run_for_change(tmp_path, "src/client/connect.cpp", without=missing)
    assert ran == (0, EVERY_FAST_TEST)


def test_reports_a_failing_test(tmp_path: Path) -> None:
    status, ran = run_for_change(tmp_path, "src/client/connect.cpp", exit_status=1)
    assert status != 0
    assert ran == {"ClientTest.Case"} | ALWAYS


def test_leaves_out_the_tests_of_an_excluded_tier(tmp_path: Path) -> None:
    assert run_for_change(tmp_path, "tests/stress_test.cpp") == (0, ALWAYS)
