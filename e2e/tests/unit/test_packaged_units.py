"""Check the restart policy in each shipped systemd unit."""

from __future__ import annotations

import re
from itertools import takewhile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
RPM_SPEC = Path("support/rpm/mygramdb.spec")
UNIT_SOURCES = (
    Path("support/systemd/mygramdb.service"),
    RPM_SPEC,
    Path("support/deb/debian/mygramdb.service"),
)


@pytest.mark.parametrize("source", UNIT_SOURCES, ids=str)
def test_packaged_unit_restart_policy(source: Path) -> None:
    text = (ROOT / source).read_text(encoding="utf-8")
    if source == RPM_SPEC:
        heredoc = re.search(r"(?ms)^cat > \S+/%\{name\}\.service << EOF\n(.*?)^EOF$", text)
        assert heredoc is not None
        text = heredoc[1]

    lines = [line.strip() for line in text.splitlines()]
    assert "[Service]" in lines
    section_start = lines.index("[Service]") + 1
    service_lines = set(takewhile(lambda line: not line.startswith("["), lines[section_start:]))
    assert "Restart=on-failure" in service_lines
    assert "RestartPreventExitStatus=78" in service_lines
