"""Check the shipped systemd unit and that every package installs that unit."""

from __future__ import annotations

from itertools import takewhile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
UNIT = Path("support/systemd/mygramdb.service")
RPM_SPEC = Path("support/rpm/mygramdb.spec")
DEB_RULES = Path("support/deb/debian/rules")


def test_unit_service_policy() -> None:
    lines = [line.strip() for line in (ROOT / UNIT).read_text(encoding="utf-8").splitlines()]
    section_start = lines.index("[Service]") + 1
    service_lines = set(takewhile(lambda line: not line.startswith("["), lines[section_start:]))
    assert "Restart=on-failure" in service_lines
    assert "RestartPreventExitStatus=78" in service_lines
    assert "LimitNOFILE=65536" in service_lines
    # The packaging rewrites exactly this prefix; another spelling would ship unchanged.
    assert sum(line.startswith("ExecStart=/usr/local/bin/mygramdb ") for line in service_lines) == 1


@pytest.mark.parametrize("source", (RPM_SPEC, DEB_RULES), ids=str)
def test_package_installs_the_shared_unit(source: Path) -> None:
    text = (ROOT / source).read_text(encoding="utf-8").replace("%{name}", "mygramdb")
    assert f"/|' {UNIT}" in text
    # A second hand-written unit would drift from the shared one.
    assert "[Service]" not in text
    assert not (ROOT / "support/deb/debian/mygramdb.service").exists()


def test_rpm_leaves_a_running_service_alone_on_upgrade() -> None:
    lines = (ROOT / RPM_SPEC).read_text(encoding="utf-8").splitlines()
    assert "%systemd_postun %{name}.service" in lines
    assert not any(line.startswith("%systemd_postun_with_restart") for line in lines)


def test_deb_leaves_service_state_to_the_operator() -> None:
    rules = (ROOT / DEB_RULES).read_text(encoding="utf-8")
    assert "dh_installsystemd --name=mygramdb --no-enable --no-start --no-stop-on-upgrade" in rules
