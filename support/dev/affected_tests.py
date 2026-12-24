#!/usr/bin/env python3
"""Name the test executables that a set of changed files can affect.

Usage: ctest --show-only=json-v1 ... | affected_tests.py BUILD_DIR FILE...

A file affects an executable when the compiler read it for an object that the
executable links, directly or through the project's libraries. That comes from
the build itself: compile_commands.json, the link lines and the .o.d files.

Prints one executable per line. Exits with 3 and says why on stderr when the
build cannot answer, in which case every test has to run.
"""

from __future__ import annotations

import json
import os
import re
import shlex
import sys
from collections import defaultdict
from collections.abc import Iterable
from pathlib import Path

RUN_EVERYTHING = 3


class Undetermined(Exception):
    """The build does not say which tests a file affects."""


def within(name: str, directory: Path) -> bool:
    return os.path.isabs(name) and Path(os.path.realpath(name)).is_relative_to(
        directory
    )


def modified(path: Path) -> int:
    try:
        return path.stat().st_mtime_ns
    except FileNotFoundError:
        raise Undetermined(f"{path} does not exist") from None


def prerequisites(depfile: Path, compiled_in: str) -> set[str]:
    """Return the files a dependency file names; relative ones start where the compiler ran."""
    try:
        text = depfile.read_text()
    except FileNotFoundError:
        raise Undetermined(
            f"{depfile} does not exist; build every test first"
        ) from None
    names = re.split(
        r"(?<!\\)\s+", text.replace("\\\n", " ").partition(": ")[2].strip()
    )
    return {
        os.path.realpath(os.path.join(compiled_in, name.replace("\\ ", " ")))
        for name in names
        if name
    }


class Build:
    """What each linked file of a Makefile build was made from."""

    def __init__(self, root: Path, build: Path) -> None:
        self.commands = build / "compile_commands.json"
        self.reads_project_at_run_time: set[str] = set()
        self.compiled_in: dict[str, str] = {}
        self._inputs: dict[str, list[str]] = {}
        try:
            entries = json.loads(self.commands.read_text())
        except FileNotFoundError:
            raise Undetermined(f"{self.commands} does not exist") from None
        for entry in entries:
            if within(entry["file"], build):
                continue
            target = os.path.realpath(build / entry["output"])
            self.compiled_in[target] = entry["directory"]
            defines = (
                word for word in shlex.split(entry["command"]) if word.startswith("-D")
            )
            if any(within(word.partition("=")[2].strip('"'), root) for word in defines):
                self.reads_project_at_run_time.add(target)
        for link_line in build.rglob("CMakeFiles/*.dir/link.txt"):
            self._read_link_line(link_line)

    def _read_link_line(self, path: Path) -> None:
        directory = path.parents[2]
        words = shlex.split(path.read_text().splitlines()[0])
        # An archive is the first file after ar's operation, anything else follows -o.
        output = words[words.index("-o") + 1] if "-o" in words else words[2]
        inputs = [
            word
            for word in words[1:]
            if re.search(r"\.(o|a|so|dylib)(\.[\d.]+)?$", word)
        ]
        real = [os.path.realpath(directory / word) for word in inputs]
        output = os.path.realpath(directory / output)
        self._inputs[output] = [name for name in real if name != output]

    def objects(self, executable: str) -> set[str] | None:
        """Return the project's objects in an executable, or None when this build did not link it."""
        pending = [os.path.realpath(executable)]
        if pending[0] not in self._inputs:
            return None
        seen: set[str] = set()
        while pending:
            name = pending.pop()
            if name not in seen:
                seen.add(name)
                pending += self._inputs.get(name, [])
        return seen & self.compiled_in.keys()


def affected(
    root: Path, build_dir: Path, tests: Iterable[dict], changed: list[str]
) -> set[str]:
    build = Build(root, build_dir)
    programs = {test["command"][0] for test in tests if test.get("command")}

    always: set[str] = set()
    users: dict[str, set[str]] = defaultdict(set)
    for program in programs:
        objects = build.objects(program)
        # A script, or a program that opens project files or runs another one,
        # depends on more than the build records.
        if objects is None or objects & build.reads_project_at_run_time:
            always.add(program)
        for name in objects or ():
            users[name].add(program)

    readers: dict[str, set[str]] = defaultdict(set)
    for name in users:
        for source in prerequisites(Path(name + ".d"), build.compiled_in[name]):
            readers[source].add(name)

    selected = set(always)
    for relative in changed:
        path = root / relative
        changed_at = modified(path)
        objects = readers.get(os.path.realpath(path))
        if objects is None:
            raise Undetermined(f"no test is built from {relative}")
        if modified(build.commands) < changed_at or any(
            modified(Path(name + ".d")) < changed_at for name in objects
        ):
            raise Undetermined(f"{relative} is newer than the build")
        selected.update(*(users[name] for name in objects))
    return {Path(program).name for program in selected}


def main() -> int:
    build_dir = Path(sys.argv[1]).resolve()
    tests = json.load(sys.stdin)["tests"]
    try:
        names = affected(build_dir.parent, build_dir, tests, sys.argv[2:])
    except Undetermined as reason:
        print(reason, file=sys.stderr)
        return RUN_EVERYTHING
    print("\n".join(sorted(names)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
