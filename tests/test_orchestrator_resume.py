"""Targeted resume behavior tests for MigrationOrchestrator."""

from __future__ import annotations

import io
from types import SimpleNamespace
from unittest.mock import Mock

from rich.console import Console

from langsmith_migrator.core.migrators.orchestrator import MigrationOrchestrator
from langsmith_migrator.utils.state import (
    MigrationItem,
    MigrationStatus,
    ResolutionOutcome,
    StateManager,
)


class _FakeClient:
    def __init__(self) -> None:
        self.session = SimpleNamespace(headers={})
        self.workspace_calls = []

    def set_workspace(self, workspace_id: str | None) -> None:
        self.workspace_calls.append(workspace_id)
        if workspace_id is None:
            self.session.headers.pop("X-Tenant-Id", None)
        else:
            self.session.headers["X-Tenant-Id"] = workspace_id

    def close(self) -> None:
        return None


class _FakeConsole:
    def __init__(self) -> None:
        self.text = ""

    def print(self, *args, end="\n", **kwargs) -> None:
        self.text += "".join(str(arg) for arg in args) + end


def test_connection_failure_reports_reason_without_verbose_mode():
    orchestrator = object.__new__(MigrationOrchestrator)
    orchestrator.source_client = Mock()
    orchestrator.source_client.test_connection.return_value = (False, "API returned 401")
    orchestrator.dest_client = Mock()
    orchestrator.dest_client.test_connection.return_value = (True, None)
    orchestrator.console = _FakeConsole()

    assert orchestrator.test_connections() is False
    assert "Source connection failed: API returned 401" in orchestrator.console.text
    assert "-v before the command" in orchestrator.console.text


def test_connection_failure_preserves_brackets_with_rich_console():
    orchestrator = object.__new__(MigrationOrchestrator)
    orchestrator.source_client = Mock()
    orchestrator.source_client.test_connection.return_value = (
        False, "Failure at [/api/v1/datasets] [body]"
    )
    orchestrator.dest_client = Mock()
    orchestrator.dest_client.test_connection.return_value = (
        False, "Failure at [/api/v1/datasets] [body]"
    )
    output = io.StringIO()
    orchestrator.console = Console(file=output, width=180)

    assert orchestrator.test_connections() is False
    assert "Source connection failed: Failure at [/api/v1/datasets] [body]" in output.getvalue()
    assert "Destination connection failed: Failure at [/api/v1/datasets] [body]" in output.getvalue()


def test_resume_pending_workspace_member_without_org_migration(
    monkeypatch, sample_config, migration_state, tmp_path
):
    """A saved workspace item can stage access for an existing pending org invite."""
    source, dest = _FakeClient(), _FakeClient()
    clients = [source, dest]
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.orchestrator.EnhancedAPIClient",
        lambda **kwargs: clients.pop(0),
    )
    pending_org = {"id": "pending-org-1", "email": "alice@example.com"}
    dest.get_paginated = Mock(
        side_effect=lambda endpoint, **kwargs: iter(
            [pending_org] if endpoint == "/orgs/current/members/pending" else []
        )
    )

    def post(endpoint, payload):
        assert dest.session.headers["X-Tenant-Id"] == "ws-dst"
        return [pending_org]

    dest.post = Mock(side_effect=post)
    orchestrator = MigrationOrchestrator(sample_config, StateManager(tmp_path / "state"))
    orchestrator.state = migration_state
    migration_state.id_mappings["roles"] = {"src-role": "dst-role"}
    item = MigrationItem(
        id="ws_member_ws-src_alice@example.com",
        type="ws_member",
        name="alice@example.com",
        source_id="alice@example.com",
        status=MigrationStatus.FAILED,
        metadata={"member": {"email": "alice@example.com", "role_id": "src-role"}},
        workspace_pair={"source": "ws-src", "dest": "ws-dst"},
    )
    migration_state.add_item(item)

    results = orchestrator.resume_items([item])

    assert results["blocked"] == []
    assert "ws_member:alice@example.com" in results["resumed"]
    assert item.outcome_code == "ws_member_pending_access_staged"
    dest.post.assert_called_once_with(
        "/workspaces/current/members/batch",
        [{"email": "alice@example.com", "workspace_role_id": "dst-role"}],
    )


def test_resume_items_continues_non_user_items_when_dest_org_prefetch_fails(
    monkeypatch, sample_config, migration_state, tmp_path
):
    """Resume should continue non-user items even if ws-member dest-org prefetch fails."""
    clients = [_FakeClient(), _FakeClient()]
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.orchestrator.EnhancedAPIClient",
        lambda **kwargs: clients.pop(0),
    )

    # Stub migrator constructors used in resume_items setup.
    prompt_migrator = Mock()
    prompt_migrator.migrate_prompt.return_value = True
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.prompt.PromptMigrator",
        lambda *args, **kwargs: prompt_migrator,
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.annotation_queue.AnnotationQueueMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.rules.RulesMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.chart.ChartMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.orchestrator.ExperimentMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.orchestrator.FeedbackMigrator",
        lambda *args, **kwargs: Mock(),
    )

    user_role_migrator = Mock()
    user_role_migrator._dest_email_to_identity = {}
    user_role_migrator.ensure_dest_email_index.side_effect = Exception("dest lookup unavailable")
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.user_role.UserRoleMigrator",
        lambda *args, **kwargs: user_role_migrator,
    )

    state_manager = StateManager(tmp_path / "state")
    orchestrator = MigrationOrchestrator(sample_config, state_manager)
    orchestrator.state = migration_state
    orchestrator.state.id_mappings["roles"] = {"src-role": "dst-role"}

    ws_item = MigrationItem(
        id="ws_member_ws-src_alice@example.com",
        type="ws_member",
        name="alice@example.com",
        source_id="alice@example.com",
        status=MigrationStatus.PENDING,
        metadata={
            "member": {"id": "src-ws-1", "email": "alice@example.com", "role_id": "src-role"}
        },
        workspace_pair={"source": "ws-src", "dest": "ws-dst"},
    )
    prompt_item = MigrationItem(
        id="prompt_default_team_prompt-a",
        type="prompt",
        name="team/prompt-a",
        source_id="team/prompt-a",
        status=MigrationStatus.PENDING,
        metadata={"include_all_commits": True},
    )

    migration_state.add_item(ws_item)
    migration_state.add_item(prompt_item)

    results = orchestrator.resume_items([ws_item, prompt_item])

    assert "ws_member:alice@example.com" in results["blocked"]
    prompt_migrator.migrate_prompt.assert_called_once_with(
        "team/prompt-a",
        include_all_commits=True,
    )


def test_resume_items_forwards_chart_same_instance_metadata(
    monkeypatch, sample_config, migration_state, tmp_path
):
    """Resume should preserve same-instance chart metadata when retrying chart items."""

    sample_config.source.base_url = "https://api.smith.langchain.com"
    sample_config.destination.base_url = "https://api.smith.langchain.com/api/v1"
    sample_config.destination.api_key = sample_config.source.api_key

    clients = [_FakeClient(), _FakeClient()]
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.orchestrator.EnhancedAPIClient",
        lambda **kwargs: clients.pop(0),
    )

    chart_migrator = Mock()
    chart_migrator.migrate_chart.return_value = "dest-chart-1"
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.chart.ChartMigrator",
        lambda *args, **kwargs: chart_migrator,
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.prompt.PromptMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.annotation_queue.AnnotationQueueMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.rules.RulesMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.orchestrator.ExperimentMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.orchestrator.FeedbackMigrator",
        lambda *args, **kwargs: Mock(),
    )

    state_manager = StateManager(tmp_path / "state")
    orchestrator = MigrationOrchestrator(sample_config, state_manager)
    orchestrator.state = migration_state

    chart_item = MigrationItem(
        id="chart_default_chart-1",
        type="chart",
        name="Chart One",
        source_id="chart-1",
        status=MigrationStatus.PENDING,
        metadata={
            "chart": {"id": "chart-1", "title": "Chart One", "series": []},
            "dest_session_id": "source-session",
            "same_instance": True,
        },
    )
    migration_state.add_item(chart_item)

    results = orchestrator.resume_items([chart_item])

    assert results["resumed"] == ["chart:chart-1"]
    chart_migrator.migrate_chart.assert_called_once_with(
        {"id": "chart-1", "title": "Chart One", "series": []},
        "source-session",
        same_instance=True,
    )


def test_resume_items_re_resolves_chart_when_same_instance_metadata_is_stale(
    monkeypatch, sample_config, migration_state, tmp_path
):
    """Stale same-instance chart resume metadata should be repaired before replay."""

    sample_config.source.base_url = "https://api.smith.langchain.com"
    sample_config.destination.base_url = "https://api.smith.langchain.com"
    sample_config.source.api_key = "source-workspace-key"
    sample_config.destination.api_key = "dest-workspace-key"
    migration_state.id_mappings["project"] = {"source-session": "dest-session"}

    clients = [_FakeClient(), _FakeClient()]
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.orchestrator.EnhancedAPIClient",
        lambda **kwargs: clients.pop(0),
    )

    chart_migrator = Mock()
    chart_migrator._extract_session_id.return_value = "source-session"
    chart_migrator.resolve_destination_session_id.return_value = "dest-session"
    chart_migrator.migrate_chart.return_value = "dest-chart-1"
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.chart.ChartMigrator",
        lambda *args, **kwargs: chart_migrator,
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.prompt.PromptMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.annotation_queue.AnnotationQueueMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.rules.RulesMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.orchestrator.ExperimentMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.orchestrator.FeedbackMigrator",
        lambda *args, **kwargs: Mock(),
    )

    state_manager = StateManager(tmp_path / "state")
    orchestrator = MigrationOrchestrator(sample_config, state_manager)
    orchestrator.console = _FakeConsole()
    orchestrator.state = migration_state

    chart_payload = {
        "id": "chart-1",
        "title": "Chart One",
        "project_id": "source-session",
        "series": [],
    }
    chart_item = MigrationItem(
        id="chart_default_chart-1",
        type="chart",
        name="Chart One",
        source_id="chart-1",
        status=MigrationStatus.PENDING,
        metadata={
            "chart": chart_payload,
            "dest_session_id": "source-session",
            "same_instance": True,
        },
    )
    migration_state.add_item(chart_item)

    results = orchestrator.resume_items([chart_item])

    assert results["resumed"] == ["chart:chart-1"]
    assert results["blocked"] == []
    assert "Chart resume context changed" in orchestrator.console.text
    chart_migrator.resolve_destination_session_id.assert_called_once_with(
        "source-session",
        same_instance=False,
    )
    chart_migrator.migrate_chart.assert_called_once_with(
        chart_payload,
        "dest-session",
        same_instance=False,
    )
    assert chart_item.metadata["same_instance"] is False
    assert chart_item.metadata["dest_session_id"] == "dest-session"
    assert chart_item.metadata["previous_same_instance"] is True
    assert chart_item.metadata["previous_dest_session_id"] == "source-session"


def test_resume_items_re_resolves_same_key_chart_across_different_workspaces(
    monkeypatch, sample_config, migration_state, tmp_path
):
    """Same URL and API key still need remap mode when workspace scopes differ."""

    sample_config.source.base_url = "https://api.smith.langchain.com"
    sample_config.destination.base_url = "https://api.smith.langchain.com/api/v1"
    sample_config.source.api_key = "shared-key"
    sample_config.destination.api_key = "shared-key"
    migration_state.id_mappings["project"] = {"source-session": "dest-session"}

    source_client = _FakeClient()
    dest_client = _FakeClient()
    clients = [source_client, dest_client]
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.orchestrator.EnhancedAPIClient",
        lambda **kwargs: clients.pop(0),
    )

    chart_migrator = Mock()
    chart_migrator._extract_session_id.return_value = "source-session"
    chart_migrator.resolve_destination_session_id.return_value = "dest-session"
    chart_migrator.migrate_chart.return_value = "dest-chart-1"
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.chart.ChartMigrator",
        lambda *args, **kwargs: chart_migrator,
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.prompt.PromptMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.annotation_queue.AnnotationQueueMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.rules.RulesMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.orchestrator.ExperimentMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.orchestrator.FeedbackMigrator",
        lambda *args, **kwargs: Mock(),
    )

    state_manager = StateManager(tmp_path / "state")
    orchestrator = MigrationOrchestrator(sample_config, state_manager)
    orchestrator.console = _FakeConsole()
    orchestrator.state = migration_state

    chart_payload = {
        "id": "chart-1",
        "title": "Chart One",
        "project_id": "source-session",
        "series": [],
    }
    chart_item = MigrationItem(
        id="chart_src-ws_chart-1",
        type="chart",
        name="Chart One",
        source_id="chart-1",
        status=MigrationStatus.PENDING,
        workspace_pair={"source": "src-ws", "dest": "dst-ws"},
        metadata={
            "chart": chart_payload,
            "dest_session_id": "source-session",
            "same_instance": True,
        },
    )
    migration_state.add_item(chart_item)

    results = orchestrator.resume_items([chart_item])

    assert results["resumed"] == ["chart:chart-1"]
    assert results["blocked"] == []
    assert source_client.workspace_calls == ["src-ws", None]
    assert dest_client.workspace_calls == ["dst-ws", None]
    chart_migrator.resolve_destination_session_id.assert_called_once_with(
        "source-session",
        same_instance=False,
    )
    chart_migrator.migrate_chart.assert_called_once_with(
        chart_payload,
        "dest-session",
        same_instance=False,
    )
    assert chart_item.metadata["same_instance"] is False
    assert chart_item.metadata["dest_session_id"] == "dest-session"
    assert chart_item.metadata["previous_same_instance"] is True
    assert chart_item.metadata["previous_dest_session_id"] == "source-session"


def test_resume_items_re_resolves_chart_when_dest_session_metadata_is_missing(
    monkeypatch, sample_config, migration_state, tmp_path
):
    """Resume should repair chart items that checkpointed without a destination session."""

    sample_config.source.base_url = "https://api.smith.langchain.com"
    sample_config.destination.base_url = "https://api.smith.langchain.com"
    sample_config.source.api_key = "source-workspace-key"
    sample_config.destination.api_key = "dest-workspace-key"

    clients = [_FakeClient(), _FakeClient()]
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.orchestrator.EnhancedAPIClient",
        lambda **kwargs: clients.pop(0),
    )

    chart_migrator = Mock()
    chart_migrator._extract_session_id.return_value = "source-session"
    chart_migrator.resolve_destination_session_id.return_value = "dest-session"
    chart_migrator.migrate_chart.return_value = "dest-chart-1"
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.chart.ChartMigrator",
        lambda *args, **kwargs: chart_migrator,
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.prompt.PromptMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.annotation_queue.AnnotationQueueMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.rules.RulesMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.orchestrator.ExperimentMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.orchestrator.FeedbackMigrator",
        lambda *args, **kwargs: Mock(),
    )

    state_manager = StateManager(tmp_path / "state")
    orchestrator = MigrationOrchestrator(sample_config, state_manager)
    orchestrator.console = _FakeConsole()
    orchestrator.state = migration_state

    chart_payload = {
        "id": "chart-1",
        "title": "Chart One",
        "project_id": "source-session",
        "series": [],
    }
    chart_item = MigrationItem(
        id="chart_default_chart-1",
        type="chart",
        name="Chart One",
        source_id="chart-1",
        status=MigrationStatus.PENDING,
        metadata={
            "chart": chart_payload,
            "dest_session_id": None,
            "same_instance": False,
        },
    )
    migration_state.add_item(chart_item)

    results = orchestrator.resume_items([chart_item])

    assert results["resumed"] == ["chart:chart-1"]
    assert results["blocked"] == []
    assert "missing destination session" in orchestrator.console.text
    chart_migrator.resolve_destination_session_id.assert_called_once_with(
        "source-session",
        same_instance=False,
    )
    chart_migrator.migrate_chart.assert_called_once_with(
        chart_payload,
        "dest-session",
        same_instance=False,
    )
    assert chart_item.metadata["same_instance"] is False
    assert chart_item.metadata["dest_session_id"] == "dest-session"
    assert chart_item.metadata["previous_dest_session_id"] is None


def test_resume_items_reuses_saved_project_mapping_when_chart_dest_session_missing(
    monkeypatch, sample_config, migration_state, tmp_path
):
    """Saved project mappings should repair chart resume without rerunning the TUI."""

    source_session_id = "a3cee8e2-40bb-472e-8456-c660b5ea1f3d"
    dest_session_id = "cc3ac580-destination-project"
    sample_config.source.base_url = "https://api.smith.langchain.com"
    sample_config.destination.base_url = "https://api.smith.langchain.com"
    sample_config.source.api_key = "source-workspace-key"
    sample_config.destination.api_key = "dest-workspace-key"
    migration_state.set_mapped_id("project", source_session_id, dest_session_id)

    clients = [_FakeClient(), _FakeClient()]
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.orchestrator.EnhancedAPIClient",
        lambda **kwargs: clients.pop(0),
    )

    chart_migrator = Mock()
    chart_migrator._extract_session_id.return_value = source_session_id
    chart_migrator.resolve_destination_session_id.side_effect = (
        lambda session_id, *, same_instance=False: (
            session_id if same_instance else migration_state.get_mapped_id("project", session_id)
        )
    )
    chart_migrator.migrate_chart.return_value = "dest-chart-1"
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.chart.ChartMigrator",
        lambda *args, **kwargs: chart_migrator,
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.prompt.PromptMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.annotation_queue.AnnotationQueueMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.rules.RulesMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.orchestrator.ExperimentMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.orchestrator.FeedbackMigrator",
        lambda *args, **kwargs: Mock(),
    )

    state_manager = StateManager(tmp_path / "state")
    orchestrator = MigrationOrchestrator(sample_config, state_manager)
    orchestrator.console = _FakeConsole()
    orchestrator.state = migration_state

    chart_payload = {
        "id": "chart-1",
        "title": "Chart One",
        "project_id": source_session_id,
        "series": [],
    }
    chart_item = MigrationItem(
        id="chart_default_chart-1",
        type="chart",
        name="Chart One",
        source_id="chart-1",
        status=MigrationStatus.PENDING,
        metadata={
            "chart": chart_payload,
            "dest_session_id": None,
            "same_instance": False,
        },
    )
    migration_state.add_item(chart_item)

    results = orchestrator.resume_items([chart_item])

    assert results["resumed"] == ["chart:chart-1"]
    assert results["blocked"] == []
    chart_migrator.resolve_destination_session_id.assert_called_once_with(
        source_session_id,
        same_instance=False,
    )
    chart_migrator.migrate_chart.assert_called_once_with(
        chart_payload,
        dest_session_id,
        same_instance=False,
    )
    assert chart_item.metadata["dest_session_id"] == dest_session_id


def test_resume_items_allows_chart_without_project_dependency_and_no_dest_session(
    monkeypatch, sample_config, migration_state, tmp_path
):
    """Charts without project/session filters do not need destination session metadata."""

    sample_config.source.base_url = "https://api.smith.langchain.com"
    sample_config.destination.base_url = "https://api.smith.langchain.com"
    sample_config.source.api_key = "source-workspace-key"
    sample_config.destination.api_key = "dest-workspace-key"

    clients = [_FakeClient(), _FakeClient()]
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.orchestrator.EnhancedAPIClient",
        lambda **kwargs: clients.pop(0),
    )

    chart_migrator = Mock()
    chart_migrator._extract_session_id.return_value = None
    chart_migrator.resolve_destination_session_id.return_value = None
    chart_migrator.migrate_chart.return_value = "dest-chart-1"
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.chart.ChartMigrator",
        lambda *args, **kwargs: chart_migrator,
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.prompt.PromptMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.annotation_queue.AnnotationQueueMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.rules.RulesMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.orchestrator.ExperimentMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.orchestrator.FeedbackMigrator",
        lambda *args, **kwargs: Mock(),
    )

    state_manager = StateManager(tmp_path / "state")
    orchestrator = MigrationOrchestrator(sample_config, state_manager)
    orchestrator.console = _FakeConsole()
    orchestrator.state = migration_state

    chart_payload = {
        "id": "chart-1",
        "title": "Global Chart",
        "series": [{"filters": {}}],
    }
    chart_item = MigrationItem(
        id="chart_default_chart-1",
        type="chart",
        name="Global Chart",
        source_id="chart-1",
        status=MigrationStatus.PENDING,
        metadata={
            "chart": chart_payload,
            "dest_session_id": None,
            "same_instance": False,
        },
    )
    migration_state.add_item(chart_item)

    results = orchestrator.resume_items([chart_item])

    assert results["resumed"] == ["chart:chart-1"]
    assert results["blocked"] == []
    chart_migrator.resolve_destination_session_id.assert_not_called()
    chart_migrator.migrate_chart.assert_called_once_with(
        chart_payload,
        None,
        same_instance=False,
    )


def test_resume_items_refreshes_stale_chart_mode_without_project_dependency(
    monkeypatch, sample_config, migration_state, tmp_path
):
    """Resume mode can refresh without resolving sessions for global charts."""

    sample_config.source.base_url = "https://api.smith.langchain.com"
    sample_config.destination.base_url = "https://api.smith.langchain.com"
    sample_config.source.api_key = "source-workspace-key"
    sample_config.destination.api_key = "dest-workspace-key"

    clients = [_FakeClient(), _FakeClient()]
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.orchestrator.EnhancedAPIClient",
        lambda **kwargs: clients.pop(0),
    )

    chart_migrator = Mock()
    chart_migrator._extract_session_id.return_value = None
    chart_migrator.resolve_destination_session_id.return_value = None
    chart_migrator.migrate_chart.return_value = "dest-chart-1"
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.chart.ChartMigrator",
        lambda *args, **kwargs: chart_migrator,
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.prompt.PromptMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.annotation_queue.AnnotationQueueMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.rules.RulesMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.orchestrator.ExperimentMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.orchestrator.FeedbackMigrator",
        lambda *args, **kwargs: Mock(),
    )

    state_manager = StateManager(tmp_path / "state")
    orchestrator = MigrationOrchestrator(sample_config, state_manager)
    orchestrator.console = _FakeConsole()
    orchestrator.state = migration_state

    chart_payload = {
        "id": "chart-1",
        "title": "Global Chart",
        "series": [{"filters": {}}],
    }
    chart_item = MigrationItem(
        id="chart_default_chart-1",
        type="chart",
        name="Global Chart",
        source_id="chart-1",
        status=MigrationStatus.PENDING,
        metadata={
            "chart": chart_payload,
            "dest_session_id": None,
            "same_instance": True,
        },
    )
    migration_state.add_item(chart_item)

    results = orchestrator.resume_items([chart_item])

    assert results["resumed"] == ["chart:chart-1"]
    assert results["blocked"] == []
    assert "no project/session dependency" in orchestrator.console.text
    chart_migrator.resolve_destination_session_id.assert_not_called()
    chart_migrator.migrate_chart.assert_called_once_with(
        chart_payload,
        None,
        same_instance=False,
    )
    assert chart_item.metadata["same_instance"] is False
    assert chart_item.metadata["dest_session_id"] is None
    assert chart_item.metadata["previous_same_instance"] is True
    assert chart_item.metadata["previous_dest_session_id"] is None


def test_resume_items_blocks_chart_when_stale_context_cannot_resolve_destination(
    monkeypatch, sample_config, migration_state, tmp_path
):
    """Stale chart resume metadata should checkpoint if remap resolution is unsafe."""

    sample_config.source.base_url = "https://api.smith.langchain.com"
    sample_config.destination.base_url = "https://api.smith.langchain.com"
    sample_config.source.api_key = "source-workspace-key"
    sample_config.destination.api_key = "dest-workspace-key"

    clients = [_FakeClient(), _FakeClient()]
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.orchestrator.EnhancedAPIClient",
        lambda **kwargs: clients.pop(0),
    )

    chart_migrator = Mock()
    chart_migrator._extract_session_id.return_value = "source-session"
    chart_migrator.resolve_destination_session_id.return_value = None
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.chart.ChartMigrator",
        lambda *args, **kwargs: chart_migrator,
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.prompt.PromptMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.annotation_queue.AnnotationQueueMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.rules.RulesMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.orchestrator.ExperimentMigrator",
        lambda *args, **kwargs: Mock(),
    )
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.orchestrator.FeedbackMigrator",
        lambda *args, **kwargs: Mock(),
    )

    state_manager = StateManager(tmp_path / "state")
    orchestrator = MigrationOrchestrator(sample_config, state_manager)
    orchestrator.console = _FakeConsole()
    orchestrator.state = migration_state

    chart_item = MigrationItem(
        id="chart_default_chart-1",
        type="chart",
        name="Chart One",
        source_id="chart-1",
        status=MigrationStatus.PENDING,
        metadata={
            "chart": {
                "id": "chart-1",
                "title": "Chart One",
                "project_id": "source-session",
                "series": [],
            },
            "dest_session_id": "source-session",
            "same_instance": True,
        },
    )
    migration_state.add_item(chart_item)

    results = orchestrator.resume_items([chart_item])

    assert results["resumed"] == []
    assert results["blocked"] == ["chart:chart-1"]
    assert "Cannot resume chart" in orchestrator.console.text
    chart_migrator.migrate_chart.assert_not_called()
    assert chart_item.terminal_state == ResolutionOutcome.BLOCKED_WITH_CHECKPOINT.value
    assert chart_item.outcome_code == "chart_resume_context_changed"
    assert "fresh `langsmith-migrator charts` run" in chart_item.next_action


def _patch_resume_migrators(monkeypatch, queue_migrator):
    clients = [_FakeClient(), _FakeClient()]
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.orchestrator.EnhancedAPIClient",
        lambda **kwargs: clients.pop(0),
    )
    for target in (
        "langsmith_migrator.core.migrators.chart.ChartMigrator",
        "langsmith_migrator.core.migrators.prompt.PromptMigrator",
        "langsmith_migrator.core.migrators.rules.RulesMigrator",
        "langsmith_migrator.core.migrators.orchestrator.ExperimentMigrator",
        "langsmith_migrator.core.migrators.orchestrator.FeedbackMigrator",
    ):
        monkeypatch.setattr(target, lambda *args, **kwargs: Mock())
    monkeypatch.setattr(
        "langsmith_migrator.core.migrators.annotation_queue.AnnotationQueueMigrator",
        lambda *args, **kwargs: queue_migrator,
    )


def _queue_item(include_runs=True, project_id_map=None):
    return MigrationItem(
        id="queue_default_queue-1",
        type="queue",
        name="Queue One",
        source_id="queue-1",
        status=MigrationStatus.FAILED,
        metadata={
            "queue": {"id": "queue-1", "name": "Queue One"},
            "include_runs": include_runs,
            "project_id_map": project_id_map or {},
        },
    )


def test_resume_items_copies_queue_runs_when_requested(
    monkeypatch, sample_config, migration_state, tmp_path
):
    """Resume should redo the queue run copy recorded in the item metadata."""

    queue_migrator = Mock()
    queue_migrator.create_queue.return_value = "dest-queue-1"
    queue_migrator.migrate_queue_runs.return_value = {
        "total": 2, "added": 2, "skipped": 0, "failed": 0, "errors": [],
    }
    _patch_resume_migrators(monkeypatch, queue_migrator)

    orchestrator = MigrationOrchestrator(sample_config, StateManager(tmp_path / "state"))
    orchestrator.state = migration_state
    item = _queue_item(project_id_map={"src-proj": "dst-proj"})
    migration_state.add_item(item)

    results = orchestrator.resume_items([item])

    assert results["resumed"] == ["queue:queue-1"]
    queue_migrator.migrate_queue_runs.assert_called_once_with(
        "queue-1", "dest-queue-1", session_id_map={"src-proj": "dst-proj"}
    )
    stored = migration_state.get_item(item.id)
    assert stored.status == MigrationStatus.COMPLETED
    assert stored.destination_id == "dest-queue-1"
    assert stored.metadata["queue_runs"]["added"] == 2


def test_resume_items_blocks_queue_when_run_copy_incomplete(
    monkeypatch, sample_config, migration_state, tmp_path
):
    """Failed run copies keep the queue blocked for another resume, with the dest ID kept."""

    queue_migrator = Mock()
    queue_migrator.create_queue.return_value = "dest-queue-1"
    queue_migrator.migrate_queue_runs.return_value = {
        "total": 2, "added": 1, "skipped": 0, "failed": 1, "errors": [("run-2", "missing")],
    }
    _patch_resume_migrators(monkeypatch, queue_migrator)

    orchestrator = MigrationOrchestrator(sample_config, StateManager(tmp_path / "state"))
    orchestrator.state = migration_state
    item = _queue_item()
    migration_state.add_item(item)

    results = orchestrator.resume_items([item])

    assert results["blocked"] == ["queue:queue-1"]
    stored = migration_state.get_item(item.id)
    # Still retryable: failed, no terminal state, destination kept, attempt counted.
    assert stored.status == MigrationStatus.FAILED
    assert stored.terminal_state is None
    assert stored.destination_id == "dest-queue-1"
    assert stored.stage == "queue_runs"
    assert stored.attempts == 1
    assert stored in migration_state.get_resume_items()


def test_resume_items_marks_queue_degraded_when_runs_skipped(
    monkeypatch, sample_config, migration_state, tmp_path
):
    """Runs skipped for missing key fields are not a clean migration."""

    queue_migrator = Mock()
    queue_migrator.create_queue.return_value = "dest-queue-1"
    queue_migrator.migrate_queue_runs.return_value = {
        "total": 1, "added": 0, "skipped": 1, "failed": 0,
        "errors": [("run-1", "missing run key fields")],
    }
    _patch_resume_migrators(monkeypatch, queue_migrator)

    orchestrator = MigrationOrchestrator(sample_config, StateManager(tmp_path / "state"))
    orchestrator.state = migration_state
    item = _queue_item()
    migration_state.add_item(item)

    results = orchestrator.resume_items([item])

    assert results["resumed"] == ["queue:queue-1"]
    stored = migration_state.get_item(item.id)
    assert stored.status == MigrationStatus.COMPLETED
    assert stored.terminal_state == ResolutionOutcome.MIGRATED_WITH_VERIFIED_DOWNGRADE.value
    assert stored.outcome_code == "queue_runs_skipped"


def test_resume_items_skips_queue_runs_when_not_requested(
    monkeypatch, sample_config, migration_state, tmp_path
):
    queue_migrator = Mock()
    queue_migrator.create_queue.return_value = "dest-queue-1"
    _patch_resume_migrators(monkeypatch, queue_migrator)

    orchestrator = MigrationOrchestrator(sample_config, StateManager(tmp_path / "state"))
    orchestrator.state = migration_state
    item = _queue_item(include_runs=False)
    migration_state.add_item(item)

    results = orchestrator.resume_items([item])

    assert results["resumed"] == ["queue:queue-1"]
    queue_migrator.migrate_queue_runs.assert_not_called()
