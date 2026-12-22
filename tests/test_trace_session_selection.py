from types import SimpleNamespace

import pytest

from langsmith_migrator.cli import main


def test_single_archived_project_skips_picker(monkeypatch):
    monkeypatch.setattr(main, "select_items", lambda **_: pytest.fail("picker opened"))
    only = [{"id": "p1", "name": "only-project"}]
    migrator = SimpleNamespace(run_source=SimpleNamespace(sessions=lambda: only))
    config = SimpleNamespace(migration=SimpleNamespace(non_interactive=False))

    assert main._select_trace_sessions(config, migrator, (), False) == only
