from io import StringIO
from types import SimpleNamespace

import pytest
from rich.console import Console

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


def test_trace_summary_labels_existing_runs_as_already_present(monkeypatch):
    output = StringIO()
    monkeypatch.setattr(main, "console", Console(file=output, width=120))
    report = SimpleNamespace(
        source_total=3, ingested=1, already_present=2,
        degraded=0, blocked=0, earliest=None,
    )

    main._print_trace_summary([("example", report)], (), no_verify=False)

    assert "Already present" in output.getvalue()
    assert "Ingested" in output.getvalue()
