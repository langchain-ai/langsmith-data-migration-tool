from types import SimpleNamespace

import pytest

from langsmith_migrator.cli import main

ONLY = [{"id": "p1", "name": "only-project"}]


def _live():
    migrator = SimpleNamespace(list_source_sessions=lambda: ONLY)
    migrator.run_source = migrator
    return migrator


@pytest.mark.parametrize(
    "migrator",
    [SimpleNamespace(run_source=SimpleNamespace(sessions=lambda: ONLY)), _live()],
    ids=["archive", "live"],
)
def test_single_project_skips_picker(monkeypatch, migrator):
    monkeypatch.setattr(main, "select_items", lambda **_: pytest.fail("picker opened"))
    config = SimpleNamespace(migration=SimpleNamespace(non_interactive=False))

    assert main._select_trace_sessions(config, migrator, (), False) == ONLY
