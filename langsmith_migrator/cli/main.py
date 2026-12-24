"""Simplified CLI interface with improved architecture."""

import csv
import functools
import logging
import os
import shlex
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Optional
from urllib.parse import urlparse

import click
from dotenv import load_dotenv
from rich.console import Console
from rich.markup import escape
from rich.progress import Progress
from rich.prompt import Confirm
from rich.table import Table

from ..core.migrators import (
    AnnotationQueueMigrator,
    ChartMigrator,
    ContextHubMigrator,
    DatasetMigrator,
    FeedbackConfigMigrator,
    MigrationOrchestrator,
    IssueMigrator,
    ModelPriceMapMigrator,
    PromptMigrator,
    RulesMigrator,
    TraceMigrator,
    UserRoleMigrator,
    FleetAgentMigrator,
    FleetAuthProviderMigrator,
    FleetMcpServerMigrator,
    FleetSandboxPolicyMigrator,
    FleetScheduleMigrator,
    FleetSecretMigrator,
    FleetSkillMigrator,
    FleetTriggerMigrator,
    FleetUsageLimitMigrator,
    FleetWebhookMigrator,
)
from ..core.migrators.trace import TracePreflightError
from ..core.trace_archive import (
    MAX_WINDOW_BYTES,
    ArchiveSink,
    ArchiveSource,
    projected_file_count,
)
from ..core.dataset_check import compare_datasets
from ..core.trace_blobstore import ArchiveError, is_s3
from ..core.trace_frames import DEFAULT_COMPRESS_LEVEL
from ..core.migrators.user_role import (
    is_workspace_role_union_id,
    select_effective_workspace_role_id,
)
from ..utils.chart_mode import (
    is_same_deployment as _chart_is_same_deployment,
)
from ..utils.chart_mode import (
    normalize_deployment_url as _chart_normalize_deployment_url,
)
from ..utils.chart_mode import (
    should_reuse_chart_ids,
)
from ..utils.chart_mode import (
    workspace_pair_allows_same_instance as _chart_workspace_pair_allows_same_instance,
)
from ..utils.config import Config, S3Config
from ..utils.retry import RateLimitError
from ..utils.state import (
    MigrationStatus,
    ResolutionOutcome,
    StateManager,
    VerificationState,
    saved_migration_settings,
)
from ..utils.workspace import (
    discover_workspaces,
    get_workspace_name,
)
from ..utils.workspace import (
    list_projects as _list_projects,
)
from ..utils.workspace import (
    list_workspaces as _list_workspaces,
)
from ..utils.workspace_resolver import (
    WorkspaceResolutionError,
    match_workspaces_by_id,
    display_workspaces,
    resolve_workspace_context,
)
from .tui_project_mapper import build_project_id_mapping_tui, build_project_mapping_tui
from .tui_selector import select_items
from .tui_workspace_mapper import WorkspaceProjectResult

load_dotenv()

console = Console()


def ssl_option(f):
    """
    Decorator kept for backwards compatibility.

    Note: --no-ssl is now handled globally in the cli() group, so this decorator
    is a no-op. It's kept to avoid breaking existing command decorations.
    """

    @functools.wraps(f)
    def wrapper(*args, **kwargs):
        # The global cli() already handles --no-ssl via the config object
        return f(*args, **kwargs)

    return wrapper


class _SuppressRunCompressionNoise(logging.Filter):
    """Hide known low-signal LangSmith run compression info logs."""

    def filter(self, record: logging.LogRecord) -> bool:
        message = record.getMessage().lower()
        return "run compression is not enabled" not in message


def _install_log_filters() -> None:
    """Install process-wide filters for noisy third-party logs."""
    noise_filter = _SuppressRunCompressionNoise()
    root_logger = logging.getLogger()

    for handler in root_logger.handlers:
        handler.addFilter(noise_filter)

    # Also attach directly to the common LangSmith logger namespace.
    logging.getLogger("langsmith").addFilter(noise_filter)


def workspace_options(f):
    """Decorator that adds --source-workspace, --dest-workspace, --map-workspaces options."""
    f = click.option(
        "--map-workspaces",
        is_flag=True,
        help="Force workspace mapping TUI even for single-workspace instances",
    )(f)
    f = click.option("--dest-workspace", help="Destination workspace ID (skip auto-detection)")(f)
    f = click.option("--source-workspace", help="Source workspace ID (skip auto-detection)")(f)
    return f


def _name_mapping_to_id_mapping(
    name_mapping: dict,
    source_projects: list,
    dest_projects: list,
    source_workspace_id=None,
    dest_workspace_id=None,
) -> dict:
    """Convert a name-based project mapping to an ID-based mapping."""
    source_projects = _filter_projects_for_workspace(source_projects, source_workspace_id)
    dest_projects = _filter_projects_for_workspace(dest_projects, dest_workspace_id)

    src_name_to_ids = _project_ids_by_name(source_projects)
    dst_name_to_ids = _project_ids_by_name(dest_projects)
    id_map = {}
    for src_name, dst_name in name_mapping.items():
        src_ids = src_name_to_ids.get(src_name, [])
        dst_ids = dst_name_to_ids.get(dst_name, [])
        if not src_ids or len(dst_ids) != 1:
            continue
        dst_id = dst_ids[0]
        for src_id in src_ids:
            id_map[src_id] = dst_id
    return id_map


def _project_by_id(projects: list) -> dict:
    """Index project/session records by ID."""
    return {
        project["id"]: project
        for project in projects
        if isinstance(project, dict) and project.get("id")
    }


def _mapping_result_to_project_id_map(
    mapping_result: dict,
    source_projects: list,
    dest_projects: list,
    source_workspace_id=None,
    dest_workspace_id=None,
) -> dict:
    """Normalize project mapper output into source ID -> destination ID."""
    if not mapping_result:
        return {}

    source_ids = set(_project_by_id(source_projects))
    dest_ids = set(_project_by_id(dest_projects))
    id_map = {
        source_id: dest_id
        for source_id, dest_id in mapping_result.items()
        if source_id in source_ids and dest_id in dest_ids
    }
    name_pairs = {
        source_name: dest_name
        for source_name, dest_name in mapping_result.items()
        if source_name not in source_ids or dest_name not in dest_ids
    }
    if name_pairs:
        id_map.update(
            _name_mapping_to_id_mapping(
                name_pairs,
                source_projects,
                dest_projects,
                source_workspace_id=source_workspace_id,
                dest_workspace_id=dest_workspace_id,
            )
        )
    return id_map


def _complete_chart_project_id_map(
    project_id_map: dict | None,
    *,
    source_projects: list,
    dest_projects: list,
    chart_dependency_ids: set[str],
    name_mapping: dict | None = None,
    dest_workspace_id=None,
) -> dict:
    """Extend selected project mappings to every chart dependency ID by source name."""
    completed = dict(project_id_map or {})
    if not chart_dependency_ids:
        return completed

    source_by_id = _project_by_id(source_projects)
    dest_by_id = _project_by_id(dest_projects)
    dest_name_to_ids = _project_ids_by_name(
        _filter_projects_for_workspace(dest_projects, dest_workspace_id)
    )

    selected_name_to_dest_ids: dict[str, set[str]] = {}
    for source_id, dest_id in completed.items():
        source_name = source_by_id.get(source_id, {}).get("name")
        if source_name and dest_id:
            selected_name_to_dest_ids.setdefault(source_name, set()).add(dest_id)

    for source_name, dest_name in (name_mapping or {}).items():
        dest_ids = dest_name_to_ids.get(dest_name, [])
        if len(dest_ids) == 1:
            selected_name_to_dest_ids.setdefault(source_name, set()).add(dest_ids[0])

    for dependency_id in sorted(chart_dependency_ids):
        if dependency_id in completed:
            continue
        source_name = source_by_id.get(dependency_id, {}).get("name")
        if not source_name:
            continue
        selected_dest_ids = selected_name_to_dest_ids.get(source_name, set())
        valid_dest_ids = {dest_id for dest_id in selected_dest_ids if dest_id in dest_by_id}
        if len(valid_dest_ids) == 1:
            completed[dependency_id] = next(iter(valid_dest_ids))

    return completed


def _chart_project_dependency_ids(charts: list, source_projects: list | None = None) -> set[str]:
    """Collect project/session IDs referenced by chart payloads."""
    source_project_ids = set(_project_by_id(source_projects or []))
    dependencies: set[str] = set()

    def visit(obj):
        if isinstance(obj, dict):
            for key in ("session_id", "project_id"):
                value = obj.get(key)
                if isinstance(value, str) and value:
                    dependencies.add(value)

            sessions = obj.get("session")
            if isinstance(sessions, list):
                for value in sessions:
                    if isinstance(value, str) and value:
                        dependencies.add(value)

            for value in obj.values():
                visit(value)
        elif isinstance(obj, list):
            for item in obj:
                visit(item)
        elif isinstance(obj, str) and source_project_ids:
            for project_id in source_project_ids:
                if project_id and project_id in obj:
                    dependencies.add(project_id)

    visit(charts)
    return dependencies


def _persist_project_id_map(orchestrator, config, project_id_map: dict | None) -> None:
    """Persist explicit project mappings into migration state for resume."""
    if not project_id_map:
        return
    state = _ensure_migration_session(orchestrator, config)
    for source_id, dest_id in project_id_map.items():
        if source_id and dest_id:
            state.set_mapped_id("project", source_id, dest_id)
    orchestrator.state_manager.save()


# Sentinel returned by _load_project_mapping_arg when parsing/validation fails
# (the error has already been printed). Distinct from None, which means "no
# --project-mapping was supplied".
_PROJECT_MAPPING_ERROR = object()


def _load_project_mapping_arg(project_mapping: str | None):
    """Parse a ``--project-mapping`` value into a source->destination ID dict.

    Accepts either an inline JSON object string or a path to a JSON file, e.g.
    ``'{"<source-project-id>": "<dest-project-id>"}'`` or ``./mapping.json``.

    Returns the parsed dict on success, ``None`` when no mapping was supplied,
    or ``_PROJECT_MAPPING_ERROR`` when parsing/validation failed (an error
    message is printed before returning the sentinel). This enables fully
    headless (non-interactive) project mapping for backend/CI migration jobs.
    """
    if not project_mapping:
        return None

    import json
    import os

    try:
        if os.path.isfile(project_mapping):
            with open(project_mapping, "r") as f:
                custom_mapping = json.load(f)
            console.print(f"Loaded project mapping from file: {project_mapping}")
        else:
            custom_mapping = json.loads(project_mapping)

        if not isinstance(custom_mapping, dict):
            console.print("[red]Error: Project mapping must be a JSON object/dict[/red]")
            return _PROJECT_MAPPING_ERROR

        console.print(f"Using custom project mapping with {len(custom_mapping)} project(s)")
        return custom_mapping

    except json.JSONDecodeError as e:
        console.print(f"[red]Error parsing project mapping JSON: {e}[/red]")
        return _PROJECT_MAPPING_ERROR
    except Exception as e:
        console.print(f"[red]Error loading project mapping: {e}[/red]")
        return _PROJECT_MAPPING_ERROR


def _ensure_chart_dependency_project_records(
    orchestrator,
    source_projects: list,
    dest_projects: list,
) -> tuple[list, list]:
    """Fetch project records when chart dependency validation needs ID proof."""
    if source_projects and dest_projects:
        return source_projects, dest_projects

    console.print("Fetching projects for chart dependency validation... ", end="")
    source_records = source_projects or _list_projects(orchestrator.source_client)
    dest_records = dest_projects or _list_projects(orchestrator.dest_client)
    console.print(
        f"[green]✓[/green] ({len(source_records)} source, {len(dest_records)} destination)"
    )
    return source_records, dest_records


def _unresolved_chart_project_dependencies(
    chart_migrator,
    dependency_ids: set[str],
    *,
    same_instance: bool,
    dest_projects: list | None = None,
) -> list[str]:
    """Return dependency IDs that still cannot resolve to destination projects."""
    if same_instance:
        return []
    dest_project_ids = set(_project_by_id(dest_projects or []))
    missing = []
    for dependency_id in sorted(dependency_ids):
        dest_id = chart_migrator.resolve_destination_session_id(
            dependency_id,
            same_instance=False,
        )
        if not dest_id or (dest_project_ids and dest_id not in dest_project_ids):
            missing.append(dependency_id)
    return missing


def _mark_chart_project_dependencies_resolved(
    orchestrator,
    config,
    dependency_ids: set[str],
    project_id_map: dict | None,
) -> None:
    """Clear a previous chart dependency checkpoint once all mappings resolve."""
    if not dependency_ids:
        return
    if not orchestrator.state:
        return

    workspace_pair = _active_workspace_pair(orchestrator)
    item_id = _state_item_id(
        "chart_dependency",
        "project_mappings",
        workspace_pair["source"],
    )
    item = orchestrator.state.get_item(item_id)
    if not item or item.terminal_state != ResolutionOutcome.BLOCKED_WITH_CHECKPOINT.value:
        return

    orchestrator.state.update_item_status(
        item_id,
        MigrationStatus.COMPLETED,
        stage="resolved",
    )
    orchestrator.state.mark_terminal(
        item_id,
        ResolutionOutcome.MIGRATED,
        "chart_project_mapping_resolved",
        verification_state=VerificationState.VERIFIED,
        evidence={
            "resolved_dependency_ids": sorted(dependency_ids),
            "project_map_size": len(project_id_map or {}),
            "workspace_pair": workspace_pair,
        },
    )
    orchestrator.state_manager.save()


def _block_unresolved_chart_project_dependencies(
    orchestrator,
    config,
    missing_ids: list[str],
    project_id_map: dict | None,
) -> None:
    """Checkpoint one clear chart dependency mapping blocker."""
    workspace_pair = _active_workspace_pair(orchestrator)
    short_ids = [dependency_id[:8] for dependency_id in missing_ids]
    console.print("[red]Chart project dependencies could not be resolved before migration.[/red]")
    console.print(f"[yellow]Unmapped source project IDs: {', '.join(short_ids)}[/yellow]")
    console.print(
        "[yellow]Re-run with --map-projects and map these source project IDs to "
        "destination project IDs.[/yellow]"
    )

    state = _ensure_migration_session(orchestrator, config)
    item_id = _state_item_id(
        "chart_dependency",
        "project_mappings",
        workspace_pair["source"],
    )
    state.ensure_item(
        item_id,
        "chart_dependency",
        "Chart project dependency mappings",
        "project_mappings",
        stage="map_dependencies",
        workspace_pair=workspace_pair,
        metadata={
            "unmapped_dependency_ids": missing_ids,
            "unmapped_dependency_ids_short": short_ids,
            "project_map_size": len(project_id_map or {}),
            "workspace_pair": workspace_pair,
        },
    )
    state.mark_terminal(
        item_id,
        ResolutionOutcome.BLOCKED_WITH_CHECKPOINT,
        "unresolved_chart_project_mapping",
        verification_state=VerificationState.BLOCKED,
        next_action=(
            "Resolve the chart project mappings with `langsmith-migrator charts "
            "--map-projects`, then run `langsmith-migrator resume`."
        ),
        evidence={
            "unmapped_dependency_ids": missing_ids,
            "unmapped_dependency_ids_short": short_ids,
            "project_map_size": len(project_id_map or {}),
            "workspace_pair": workspace_pair,
        },
    )
    orchestrator.state_manager.save()


def _project_ids_by_name(projects: list) -> dict:
    """Group project IDs by project name."""
    ids_by_name = {}
    for project in projects:
        name = project.get("name")
        project_id = project.get("id")
        if name and project_id:
            ids_by_name.setdefault(name, []).append(project_id)
    return ids_by_name


def _workspace_ids_from_value(value) -> set[str]:
    """Extract workspace IDs from common project workspace metadata shapes."""
    if isinstance(value, str):
        return {value} if value else set()
    if isinstance(value, dict):
        ids = set()
        for key in ("id", "tenant_id", "workspace_id"):
            nested = value.get(key)
            if isinstance(nested, str) and nested:
                ids.add(nested)
        return ids
    if isinstance(value, (list, tuple, set)):
        ids = set()
        for item in value:
            ids.update(_workspace_ids_from_value(item))
        return ids
    return set()


def _project_workspace_ids(project: dict) -> set[str]:
    """Return workspace IDs advertised on a project/session record."""
    ids = set()
    for key in ("tenant_id", "workspace_id", "workspace_ids", "tenant", "workspace"):
        if key in project:
            ids.update(_workspace_ids_from_value(project[key]))
    return ids


def _filter_projects_for_workspace(projects: list, workspace_id=None) -> list:
    """Filter project records to a workspace when records carry workspace metadata."""
    project_list = list(projects)
    if not workspace_id:
        return project_list

    filtered = [
        project for project in project_list if workspace_id in _project_workspace_ids(project)
    ]
    return filtered or project_list


def _normalize_deployment_url(base_url: str) -> str:
    """Normalize a LangSmith deployment URL for same-deployment comparisons."""
    return _chart_normalize_deployment_url(base_url)


def _is_same_deployment(config: Config) -> bool:
    """Return True when source and destination point at the same deployment."""
    return _chart_is_same_deployment(config)


def _workspace_pair_allows_same_instance(source_workspace_id=None, dest_workspace_id=None) -> bool:
    """Return True when chart IDs can safely be reused across the active workspace scope."""
    return _chart_workspace_pair_allows_same_instance(
        source_workspace_id,
        dest_workspace_id,
    )


def _auto_detect_chart_same_instance(
    config: Config,
    source_workspace_id=None,
    dest_workspace_id=None,
) -> bool:
    """Auto-detect safe same-instance chart mode for the current workspace scope."""
    if not _is_same_deployment(config):
        return False

    same_workspace_scope = bool(source_workspace_id) and source_workspace_id == dest_workspace_id
    if should_reuse_chart_ids(config, source_workspace_id, dest_workspace_id):
        if same_workspace_scope and config.source.api_key != config.destination.api_key:
            console.print(
                "[dim]Detected the same deployment with an identical workspace scope "
                "(IDs can be reused even though API keys differ).[/dim]"
            )
            return True
        console.print(
            "[dim]Detected same source and destination deployment "
            "(same normalized URL and API key)[/dim]"
        )
        return True

    if config.source.api_key == config.destination.api_key:
        console.print(
            "[dim]Detected the same deployment URL and API key but different workspaces.[/dim]"
        )
    else:
        console.print(
            "[dim]Detected the same deployment URL but different API keys/workspaces.[/dim]"
        )

    console.print("[dim]Will auto-remap projects and sessions instead of reusing source IDs.[/dim]")
    console.print("[dim]Use --map-projects if automatic project resolution is not enough.[/dim]")
    return False


_WS_CANCELLED = "__cancelled__"
_WS_ABORTED = "__aborted__"


def _archive_replay_workspaces(
    from_archive, source_workspace, dest_workspace, *, allow_incomplete, store_kwargs
):
    """Resolve the archive workspace used for replay."""
    if source_workspace:
        return source_workspace, source_workspace
    held = ArchiveSource(
        from_archive, allow_incomplete=allow_incomplete, **store_kwargs
    ).workspaces()
    if len(held) == 1:
        only = held.pop()
        return only, only if dest_workspace else None
    if held:
        raise ArchiveError(
            f"the archive holds {len(held)} workspaces ({', '.join(sorted(held))}); "
            "pass --source-workspace to choose"
        )
    return None, dest_workspace or None

def _apply_byoc_migration_profile(config) -> None:
    """Configure a self-hosted to BYOC run: source IDs everywhere, no prompts.

    The destination was created from the source inventory, so workspaces, runs and
    everything the tool creates share the source IDs, and run data arrives through
    the trace storage migration rather than replay.
    """
    config.migration.preserve_ids = True
    config.migration.skip_feedback = True
    config.migration.non_interactive = True
    config.migration.interactive = False
    # The per-request sleep is the main cost of a bulk copy; retries with backoff
    # already handle 429s. An explicit MIGRATION_RATE_LIMIT_DELAY still wins.
    if "MIGRATION_RATE_LIMIT_DELAY" not in os.environ:
        config.migration.rate_limit_delay = 0.0
    # Nested I/O (queue run batches) uses as many threads as --workers.
    # An explicit MIGRATION_FEEDBACK_WORKERS still wins.
    if "MIGRATION_FEEDBACK_WORKERS" not in os.environ:
        config.migration.feedback_workers = max(1, config.migration.concurrent_workers)
    # Queues can reference runs the trace migration never copied (expired on the
    # source); looking runs up first links the rest in one request per batch.
    config.migration.check_queue_runs_exist = True


def _resolve_workspaces(
    orchestrator,
    source_workspace=None,
    dest_workspace=None,
    map_workspaces=False,
    non_interactive=False,
    all_workspaces=False,
):
    """Resolve workspace context from explicit IDs or auto-detection.

    Returns:
        - WorkspaceProjectResult if workspace scoping is active
        - None if no workspace scoping is needed (single-workspace or none found)
        - _WS_CANCELLED sentinel if the user explicitly cancelled the TUI
        - _WS_ABORTED sentinel if workspace resolution failed safely
    """
    if all_workspaces:
        if source_workspace or dest_workspace or map_workspaces:
            console.print(
                "[yellow]--all-workspaces cannot be combined with --source-workspace, "
                "--dest-workspace or --map-workspaces[/yellow]"
            )
            return _WS_CANCELLED
        try:
            return match_workspaces_by_id(
                orchestrator.source_client, orchestrator.dest_client, console
            )
        except WorkspaceResolutionError:
            return _WS_ABORTED

    # Explicit single-pair override
    if source_workspace and dest_workspace:
        orchestrator.set_workspace_context(source_workspace, dest_workspace)
        console.print(f"[dim]Workspace: {source_workspace} -> {dest_workspace}[/dim]")
        return WorkspaceProjectResult(
            workspace_mapping={source_workspace: dest_workspace},
            project_mappings={},
            workspaces_to_create=[],
        )

    if source_workspace or dest_workspace:
        console.print(
            "[yellow]Both --source-workspace and --dest-workspace must be provided together[/yellow]"
        )
        return _WS_CANCELLED

    # Auto-detect (config is lazy-loaded inside resolve_workspace_context)
    try:
        result = resolve_workspace_context(
            orchestrator.source_client,
            orchestrator.dest_client,
            console,
            force_tui=map_workspaces,
            non_interactive=non_interactive,
        )
    except WorkspaceResolutionError:
        return _WS_ABORTED

    # If force_tui was set and user cancelled, treat as abort
    if result is None and map_workspaces:
        return _WS_CANCELLED

    return result


def _workspace_scoped_project_id_map(orchestrator, ws_result, source_workspace_id):
    """Resolve a workspace TUI name mapping into IDs for standalone commands."""
    if not ws_result or not source_workspace_id:
        return None

    name_mapping = ws_result.project_mappings.get(source_workspace_id)
    if not name_mapping:
        return None

    console.print("Fetching projects for workspace-scoped mapping... ", end="")
    source_projects = _list_projects(orchestrator.source_client)
    dest_projects = _list_projects(orchestrator.dest_client)
    console.print(
        f"[green]✓[/green] ({len(source_projects)} source, {len(dest_projects)} destination)"
    )

    id_map = _mapping_result_to_project_id_map(
        name_mapping,
        source_projects,
        dest_projects,
        source_workspace_id=source_workspace_id,
        dest_workspace_id=ws_result.workspace_mapping.get(source_workspace_id),
    )
    console.print(f"Using workspace-scoped project mapping with {len(id_map)} source ID mapping(s)")
    return id_map


def _active_workspace_pair(orchestrator):
    """Return the currently scoped workspace pair."""
    return {
        "source": orchestrator.source_client.session.headers.get("X-Tenant-Id"),
        "dest": orchestrator.dest_client.session.headers.get("X-Tenant-Id"),
    }


def _state_item_id(item_type, source_id, source_workspace_id=None):
    """Build a stable state item ID, scoped by source workspace when available."""
    workspace_part = source_workspace_id or "default"
    return f"{item_type}_{workspace_part}_{source_id}"


def _ensure_migration_session(orchestrator, config):
    """Create a migration session lazily for non-dataset flows."""
    if orchestrator.state is None:
        orchestrator.state = orchestrator.state_manager.create_session(
            config.source.base_url,
            config.destination.base_url,
        )
        # Saved so `resume` restores them, as the dataset flow does.
        orchestrator.state.migration_settings = saved_migration_settings(config.migration)
    elif not orchestrator.state.remediation_bundle_path:
        orchestrator.state.remediation_bundle_path = str(
            orchestrator.state_manager._default_bundle_path(orchestrator.state.session_id).resolve()
        )
    config.state_manager = orchestrator.state_manager
    orchestrator.state_manager.current_state = orchestrator.state
    return orchestrator.state


def _ensure_state_item(orchestrator, config, item_type, source_id, name, metadata=None):
    """Ensure a CLI-selected item is tracked in migration state."""
    state = _ensure_migration_session(orchestrator, config)
    workspace_pair = _active_workspace_pair(orchestrator)
    item_id = _state_item_id(item_type, source_id, workspace_pair["source"])
    state.ensure_item(
        item_id,
        item_type,
        name,
        source_id,
        stage="selected",
        workspace_pair=workspace_pair,
        metadata=metadata or {},
    )
    orchestrator.state_manager.save()
    return item_id


def _mark_state_item_started(orchestrator, item_id):
    """Mark a tracked CLI item as in progress."""
    if not orchestrator.state:
        return
    orchestrator.state.update_item_status(
        item_id,
        MigrationStatus.IN_PROGRESS,
        stage="migrating",
    )
    orchestrator.state_manager.save()


def _mark_state_item_completed(orchestrator, item_id, destination_id=None, metadata=None):
    """Mark a tracked CLI item as completed."""
    if not orchestrator.state:
        return
    orchestrator.state.update_item_status(
        item_id,
        MigrationStatus.COMPLETED,
        destination_id=destination_id,
        stage="completed",
    )
    if metadata:
        orchestrator.state.update_item_checkpoint(item_id, metadata=metadata)
    item = orchestrator.state.get_item(item_id)
    if item and not item.terminal_state:
        orchestrator.state.mark_terminal(
            item_id,
            ResolutionOutcome.MIGRATED,
            f"{item.type}_migrated",
            verification_state=VerificationState.VERIFIED,
            evidence={"destination_id": destination_id} if destination_id else None,
        )
    orchestrator.state_manager.save()


def _mark_state_item_failed(orchestrator, item_id, error):
    """Mark a tracked CLI item as failed."""
    if not orchestrator.state:
        return
    orchestrator.state.update_item_status(
        item_id,
        MigrationStatus.FAILED,
        error=str(error),
        stage="failed",
    )
    item = orchestrator.state.get_item(item_id)
    if item and not item.terminal_state:
        orchestrator.state.mark_terminal(
            item_id,
            ResolutionOutcome.BLOCKED_WITH_CHECKPOINT,
            f"{item.type}_blocked",
            verification_state=VerificationState.BLOCKED,
            next_action="Review the remediation bundle, resolve the issue, and run `langsmith-migrator resume`.",
            evidence={"error": str(error)},
            error=str(error),
        )
    orchestrator.state_manager.save()


def _migrate_dashboard_agent_links(
    chart_migrator, config, *, same_instance, source_session_id=None
):
    """Copy dashboards' agent links after the charts, and say what happened."""
    try:
        result = chart_migrator.migrate_dashboard_agent_links(
            same_instance=same_instance, source_session_id=source_session_id
        )
    except Exception as e:  # The links are best effort and never stop the run.
        console.print(f"[yellow]Dashboard agent links skipped: {e}[/yellow]")
        return
    if not any(result.values()):
        return
    tags, defaults = result["tagged"], result["defaults"]
    if config.migration.dry_run:
        line = (
            f"Dashboard agent links (dry run): would add {tags} tag(s) "
            f"and set {defaults} default dashboard(s) on existing dashboards"
        )
    else:
        line = f"Dashboard agent links: {tags} tag(s) added, {defaults} default dashboard(s) set"
    if result["failed"]:
        line += f", [yellow]{result['failed']} failed (run with -v for details)[/yellow]"
    console.print(line)


def _migrate_issue_agents(orchestrator, config, issue_migrator, agents):
    """Migrate selected issues-agent configs. Returns (success, failed, skipped)."""
    success_count = 0
    failed_items = []
    skipped_items = []
    with Progress(console=console) as progress:
        task = progress.add_task("Migrating issues-agent configs...", total=len(agents))
        for agent in agents:
            name = agent.get("session_name") or agent.get("session_id", "unknown")
            item_id = _ensure_state_item(
                orchestrator,
                config,
                "issue_agent",
                agent.get("id", name),
                name,
                metadata={"issue_agent": agent},
            )
            try:
                _mark_state_item_started(orchestrator, item_id)
                result = issue_migrator.create_issue_agent(agent)
                if result:
                    success_count += 1
                    _mark_state_item_completed(orchestrator, item_id, destination_id=result)
                else:
                    skipped_items.append((name, "project not found in destination"))
                    _mark_state_item_failed(orchestrator, item_id, "project not found in destination")
            except Exception as e:
                failed_items.append((name, str(e)))
                _mark_state_item_failed(orchestrator, item_id, e)
            progress.advance(task)
    return success_count, failed_items, skipped_items


def _migrate_detected_issues(orchestrator, config, issue_migrator, detected):
    """Migrate selected detected issues. Returns (success, failed, skipped)."""
    success_count = 0
    failed_items = []
    skipped_items = []
    with Progress(console=console) as progress:
        task = progress.add_task("Migrating detected issues...", total=len(detected))
        for issue in detected:
            name = issue.get("name") or issue.get("id", "unnamed")
            item_id = _ensure_state_item(
                orchestrator,
                config,
                "issue",
                issue.get("id", name),
                name,
                metadata={"issue": issue},
            )
            try:
                _mark_state_item_started(orchestrator, item_id)
                result = issue_migrator.create_issue(issue)
                if result and getattr(issue_migrator, "last_issue_skipped_existing", False):
                    skipped_items.append((name, "already exists in destination"))
                    _mark_state_item_completed(orchestrator, item_id, destination_id=result)
                elif result:
                    success_count += 1
                    _mark_state_item_completed(orchestrator, item_id, destination_id=result)
                else:
                    skipped_items.append((name, "project not found in destination"))
                    _mark_state_item_failed(orchestrator, item_id, "project not found in destination")
            except Exception as e:
                failed_items.append((name, str(e)))
                _mark_state_item_failed(orchestrator, item_id, e)
            progress.advance(task)
    return success_count, failed_items, skipped_items


def _report_issue_items(config, skipped_items, failed_items):
    """Print per-item skip/failure details when verbose."""
    if (failed_items or skipped_items) and config.migration.verbose:
        for name, err in skipped_items:
            console.print(f"  [yellow]⊘[/yellow] {name}: {err}")
        for name, err in failed_items:
            console.print(f"  [red]✗[/red] {name}: {err}")


def _apply_item_workspace(orchestrator, item):
    """Restore the recorded workspace scope for a resumed item."""
    workspace_pair = getattr(item, "workspace_pair", {}) or {}
    source_ws = workspace_pair.get("source")
    dest_ws = workspace_pair.get("dest")
    if source_ws and dest_ws:
        orchestrator.set_workspace_context(source_ws, dest_ws)
    else:
        orchestrator.clear_workspace_context()


def _confirm_action(
    config: Config, prompt: str, *, default: bool = False, non_interactive_value: bool | None = None
) -> bool:
    """Ask for confirmation unless the command is running in non-interactive mode."""
    if config.migration.non_interactive:
        return default if non_interactive_value is None else non_interactive_value
    return Confirm.ask(prompt, default=default)


_MEMBER_COLUMNS = [
    {"key": "email", "title": "Email", "width": 40},
    {"key": "full_name", "title": "Name", "width": 30},
    {"key": "role_name", "title": "Role", "width": 25},
]


def _migrate_queue_runs_for_item(
    orchestrator,
    queue_migrator,
    queue: dict,
    dest_queue_id,
    session_id_map=None,
) -> dict | None:
    """Copy a queue's runs after the queue itself was created; never raises."""
    if not dest_queue_id or str(dest_queue_id).startswith("dry-run-"):
        return None
    try:
        return queue_migrator.migrate_queue_runs(
            queue["id"], dest_queue_id, session_id_map=session_id_map
        )
    except Exception as e:  # noqa: BLE001 - queue itself is migrated; report and continue
        return {"total": 0, "added": 0, "skipped": 0, "failed": 0, "errors": [], "error": str(e)}


def _finish_queue_state_item(orchestrator, item_id, dest_queue_id, run_result) -> None:
    """Record a queue item's outcome after its (optional) run copy.

    Failed or unlisted runs leave the item ``failed`` with the destination queue
    ID kept, so ``resume`` picks it up and only redoes the run copy. Runs skipped
    for missing key fields mark the queue as a verified downgrade.
    """
    if not orchestrator.state:
        return
    orchestrator.record_queue_runs_outcome(item_id, dest_queue_id, run_result)


def _report_queue_runs(config, queue_run_results: list[tuple[str, dict]]) -> None:
    """Print the aggregated queue-run summary and per-queue failures."""
    if not queue_run_results:
        return
    added = sum(r.get("added", 0) for _, r in queue_run_results)
    failed = sum(r.get("failed", 0) for _, r in queue_run_results)
    skipped = sum(r.get("skipped", 0) for _, r in queue_run_results)
    listing_errors = [(name, r["error"]) for name, r in queue_run_results if r.get("error")]
    console.print(
        f"Queue runs: {added} added, {failed} failed, {skipped} skipped"
        + (f", {len(listing_errors)} queue(s) could not be listed" if listing_errors else "")
    )
    for name, err in listing_errors:
        console.print(f"  [red]✗[/red] {name}: {err}")
    if failed or listing_errors:
        console.print(
            "[dim]Runs must already exist on the destination with their source IDs "
            "(e.g. after a trace storage migration). Run `langsmith-migrator resume` "
            "to retry linking them.[/dim]"
        )
    reordered = sum(r.get("reordered", 0) for _, r in queue_run_results)
    order_failed = sum(r.get("order_failed", 0) for _, r in queue_run_results)
    if reordered or order_failed:
        console.print(
            f"Queue item order: {reordered} item(s) moved to their source position"
            + (f", {order_failed} could not be moved" if order_failed else "")
        )
    missing = sum(r.get("missing", 0) for _, r in queue_run_results)
    if missing:
        console.print(
            f"[dim]{missing} of the failed runs do not exist on the destination, for "
            "example because they expired before the trace migration.[/dim]"
        )
    if skipped:
        console.print(
            "[dim]Skipped runs had no session_id/start_time on the source; their queues "
            "are recorded as a verified downgrade.[/dim]"
        )
    if config.migration.verbose:
        for name, r in queue_run_results:
            for run_id, err in r.get("errors", []):
                console.print(f"  [red]✗[/red] {name} run {run_id}: {err}")
            if r.get("errors_truncated"):
                console.print(f"  [dim]{name}: {r['errors_truncated']} more not shown[/dim]")


def _filter_datasets(datasets: list, selectors) -> tuple[list, list]:
    """Keep the datasets whose id or name is in ``selectors``; also return unmatched selectors."""
    wanted = list(selectors)
    chosen = [d for d in datasets if d.get("id") in wanted or d.get("name") in wanted]
    matched = {d.get("id") for d in chosen} | {d.get("name") for d in chosen}
    missing = [s for s in wanted if s not in matched]
    return chosen, missing


def _select_or_all(
    config: Config, items: list, *, select_all: bool, title: str, columns: list[dict]
) -> list:
    """Return interactive selections or all items in non-interactive mode."""
    if select_all or config.migration.non_interactive:
        return items
    return select_items(items=items, title=title, columns=columns)


def _load_members_csv(path: str) -> list[dict]:
    """Load and validate a members CSV file.

    Expected columns: ``email``, ``langsmith_role``.
    Optional columns: ``workspace_id`` (empty for org-level rows),
    ``workspace_name`` (informational, ignored).

    Click's ``type=click.Path(exists=True, dir_okay=False)`` already
    validates existence and file-type before this function is called.
    """
    csv_path = Path(path)
    required_columns = {"email", "langsmith_role"}

    try:
        # utf-8-sig allows BOM-prefixed files exported by spreadsheet tools.
        with csv_path.open("r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            fieldnames = set(reader.fieldnames or [])
            missing = sorted(required_columns - fieldnames)
            if missing:
                raise click.ClickException(
                    "Members CSV is missing required columns: " + ", ".join(missing)
                )

            rows: list[dict] = []
            for index, row in enumerate(reader, start=2):
                email = (row.get("email") or "").strip().lower()
                langsmith_role = (row.get("langsmith_role") or "").strip()
                workspace_id = (row.get("workspace_id") or "").strip()
                workspace_name = (row.get("workspace_name") or "").strip()

                if not email:
                    raise click.ClickException(f"Members CSV row {index} has an empty email value")
                if not langsmith_role:
                    if workspace_id:
                        raise click.ClickException(
                            "Members CSV row "
                            f"{index} for {email} in workspace {workspace_id} "
                            "has an empty langsmith_role value. Set a "
                            "workspace-scoped role such as 'Workspace Admin' "
                            "or a custom workspace role. If this row is only "
                            "meant to grant org access, leave workspace_id "
                            "empty and use an org-scoped role such as "
                            "'Organization User'."
                        )
                    raise click.ClickException(
                        "Members CSV row "
                        f"{index} for {email} has an empty langsmith_role "
                        "value. Set a valid org-level LangSmith role, for "
                        "example 'Organization User' or 'Organization Admin'."
                    )

                csv_row = {
                    "email": email,
                    "langsmith_role": langsmith_role,
                    "workspace_id": workspace_id,
                }
                if workspace_name:
                    csv_row["workspace_name"] = workspace_name
                rows.append(csv_row)
    except click.ClickException:
        raise
    except csv.Error as e:
        raise click.ClickException(f"Failed parsing members CSV: {e}") from e
    except OSError as e:
        raise click.ClickException(f"Failed reading members CSV: {e}") from e

    if not rows:
        raise click.ClickException("Members CSV is empty")
    return rows


_BUILTIN_ROLE_ALIASES: dict[str, str] = {
    "organization admin": "ORGANIZATION_ADMIN",
    "organization operator": "ORGANIZATION_OPERATOR",
    "organization user": "ORGANIZATION_USER",
    "organization viewer": "ORGANIZATION_VIEWER",
    "workspace admin": "WORKSPACE_ADMIN",
    "workspace user": "WORKSPACE_USER",
    "workspace viewer": "WORKSPACE_VIEWER",
}
_ORG_SCOPED_BUILTIN_ROLE_NAMES = {
    "ORGANIZATION_ADMIN",
    "ORGANIZATION_OPERATOR",
    "ORGANIZATION_USER",
    "ORGANIZATION_VIEWER",
}
_WORKSPACE_SCOPED_BUILTIN_ROLE_NAMES = {
    "WORKSPACE_ADMIN",
    "WORKSPACE_USER",
    "WORKSPACE_VIEWER",
}


def _resolve_csv_role_names(
    csv_rows: list[dict], source_roles: list[dict]
) -> tuple[list[dict], str | None]:
    """Resolve human-readable role names to source role IDs.

    Returns ``(resolved_rows, org_user_role_id)`` where each resolved row
    has ``role_id`` instead of ``langsmith_role``, and *org_user_role_id*
    is the source role ID for ORGANIZATION_USER (used as the default org
    role for users who only appear in workspace rows). Built-in role
    identifiers and documented aliases take precedence over colliding
    custom role display names.
    """
    role_lookup: dict[str, list[tuple[str, str]]] = {}
    role_descriptions_by_label: dict[str, dict[str, str]] = {}
    builtin_by_name: dict[str, str] = {}
    preferred_builtin_by_label: dict[str, str] = {}
    org_user_role_id: str | None = None
    available_role_labels: set[str] = set()

    def register_role_label(
        label: str, role_id: str, role_name: str, *, display_label: str = ""
    ) -> None:
        normalized_label = label.strip().lower()
        candidates = role_lookup.setdefault(normalized_label, [])
        if not any(existing_role_id == role_id for existing_role_id, _ in candidates):
            candidates.append((role_id, role_name))
        descriptions = role_descriptions_by_label.setdefault(normalized_label, {})
        preferred_label = (display_label or label or role_name).strip()
        if role_name != "CUSTOM" and preferred_label.lower() != role_name.lower():
            descriptions[role_id] = f"{preferred_label} [{role_name}] ({role_id})"
        else:
            descriptions[role_id] = f"{preferred_label} ({role_id})"

    for role in source_roles:
        role_name = role.get("name", "")
        role_id = role["id"]
        display_name = (role.get("display_name") or "").strip()
        dn = display_name.lower()

        if role_name != "CUSTOM":
            builtin_by_name[role_name] = role_id
            available_role_labels.add(role_name)
            if dn:
                available_role_labels.add(display_name)
                register_role_label(
                    dn,
                    role_id,
                    role_name,
                    display_label=display_name,
                )
            builtin_label = role_name.lower()
            register_role_label(
                builtin_label,
                role_id,
                role_name,
                display_label=role_name,
            )
            preferred_builtin_by_label[builtin_label] = role_id
            if role_name == "ORGANIZATION_USER":
                org_user_role_id = role_id
        elif dn:
            available_role_labels.add(display_name)
            register_role_label(
                dn,
                role_id,
                role_name,
                display_label=display_name,
            )

    for alias, builtin_name in _BUILTIN_ROLE_ALIASES.items():
        builtin_role_id = builtin_by_name.get(builtin_name)
        if builtin_role_id:
            register_role_label(
                alias,
                builtin_role_id,
                builtin_name,
                display_label=builtin_name,
            )
            preferred_builtin_by_label[alias] = builtin_role_id

    ambiguous: dict[str, list[str]] = {}
    unresolved: set[str] = set()
    resolved_rows: list[dict] = []
    for row in csv_rows:
        label = row["langsmith_role"].strip().lower()
        candidates = role_lookup.get(label, [])
        if not candidates:
            unresolved.add(row["langsmith_role"])
            continue

        preferred_role_id = preferred_builtin_by_label.get(label)
        if preferred_role_id and any(
            candidate_role_id == preferred_role_id for candidate_role_id, _ in candidates
        ):
            role_id = preferred_role_id
        else:
            unique_role_ids = {candidate_role_id for candidate_role_id, _ in candidates}
            if len(unique_role_ids) != 1:
                ambiguous[row["langsmith_role"]] = sorted(
                    role_descriptions_by_label.get(label, {}).values(),
                    key=str.lower,
                )
                continue
            role_id = next(iter(unique_role_ids))
        resolved_role_name = next(
            candidate_role_name
            for candidate_role_id, candidate_role_name in candidates
            if candidate_role_id == role_id
        )

        resolved_row = dict(row)
        resolved_row["role_id"] = role_id
        resolved_row["role_name"] = resolved_role_name
        resolved_row["workspace_id"] = row.get("workspace_id", "")
        resolved_rows.append(resolved_row)

    if ambiguous or unresolved:
        available = sorted(available_role_labels, key=str.lower)
        errors: list[str] = []
        if ambiguous:
            ambiguity_details = "; ".join(
                f"'{input_label}' matched multiple roles case-insensitively: "
                + ", ".join(candidates)
                for input_label, candidates in sorted(
                    ambiguous.items(), key=lambda item: item[0].lower()
                )
            )
            errors.append("Ambiguous role name(s): " + ambiguity_details)
        if unresolved:
            errors.append("Could not resolve role name(s): " + ", ".join(sorted(unresolved)))
        errors.append("Available roles (case-insensitive): " + ", ".join(available))
        raise click.ClickException(". ".join(errors))

    return resolved_rows, org_user_role_id


def _normalize_csv_role_scopes(
    csv_rows: list[dict],
) -> tuple[list[dict], int]:
    """Validate role scope usage and normalize supported org-role workspace rows.

    `Organization Admin` is the one supported org-scoped role on a workspace
    row. Those rows are treated as org-level admin access because org admins
    already have access across workspaces and do not need explicit workspace
    memberships. Other org-scoped roles on workspace rows are rejected so the
    CSV cannot silently grant less access than the operator intended.
    """
    normalized_rows: list[dict] = []
    org_admin_workspace_rows = 0
    errors: list[str] = []

    for row in csv_rows:
        workspace_id = (row.get("workspace_id") or "").strip()
        role_name = (row.get("role_name") or "").strip().upper()
        role_label = row.get("langsmith_role") or role_name or row.get("role_id") or "<unknown>"
        email = row["email"]

        if not workspace_id:
            if role_name in _WORKSPACE_SCOPED_BUILTIN_ROLE_NAMES:
                errors.append(
                    f"{email}: '{role_label}' is workspace-scoped and cannot be used "
                    "on an org-level row; add a workspace_id or choose an org-scoped role"
                )
                continue
            normalized_rows.append(row)
            continue

        if role_name == "ORGANIZATION_ADMIN":
            normalized_rows.append({**row, "workspace_id": ""})
            org_admin_workspace_rows += 1
            continue

        if role_name in _ORG_SCOPED_BUILTIN_ROLE_NAMES:
            errors.append(
                f"{email} in workspace {workspace_id}: '{role_label}' is org-scoped "
                "and cannot be used on a workspace row; leave workspace_id empty for "
                "org access or choose a workspace-scoped role"
            )
            continue

        normalized_rows.append(row)

    if errors:
        raise click.ClickException(
            "Members CSV has invalid role scope assignments: " + "; ".join(errors)
        )

    return normalized_rows, org_admin_workspace_rows


def _effective_workspace_role_ids_for_rows(
    email: str,
    workspace_rows: list[dict],
) -> set[str]:
    """Return effective per-workspace role IDs for one user's workspace rows."""
    rows_by_workspace: dict[str, list[dict]] = {}
    for row in workspace_rows:
        workspace_id = (row.get("workspace_id") or "").strip()
        if workspace_id:
            rows_by_workspace.setdefault(workspace_id, []).append(row)

    effective_role_ids: set[str] = set()
    for workspace_id, rows in rows_by_workspace.items():
        try:
            effective_role_id = select_effective_workspace_role_id(
                rows,
                email=email,
                workspace_id=workspace_id,
            )
        except ValueError as e:
            raise click.ClickException(str(e)) from e
        if effective_role_id:
            effective_role_ids.add(effective_role_id)
    return effective_role_ids


_BUILTIN_ROLE_EXPORT_LABELS: dict[str, str] = {
    builtin_name: alias.title() for alias, builtin_name in _BUILTIN_ROLE_ALIASES.items()
}


def _role_export_labels(roles: list[dict]) -> dict[str, str]:
    """Map role IDs to ``langsmith_role`` labels accepted by the members CSV import.

    Built-in roles use the documented aliases (e.g. ``Organization Admin``);
    custom roles use their display name. Roles without a resolvable label map
    to an empty string so callers can warn about them.
    """
    labels: dict[str, str] = {}
    for role in roles:
        role_id = (role.get("id") or "").strip()
        if not role_id:
            continue
        role_name = role.get("name", "")
        if role_name == "CUSTOM":
            labels[role_id] = (role.get("display_name") or "").strip()
        else:
            labels[role_id] = _BUILTIN_ROLE_EXPORT_LABELS.get(role_name, role_name)
    return labels


def _collect_users_export_rows(
    client, role_labels: dict[str, str], workspaces: list[dict]
) -> tuple[list[dict], list[str]]:
    """Collect members CSV rows for active org and workspace memberships.

    Pending invites are deliberately excluded (only ``/active`` endpoints are
    read). Returns ``(rows, unresolved)`` where *unresolved* describes members
    whose role could not be mapped to a CSV role label; those rows are
    exported with an empty ``langsmith_role``.
    """
    rows: list[dict] = []
    unresolved: list[str] = []

    def append_row(member: dict, workspace_id: str, workspace_name: str) -> None:
        email = (member.get("email") or "").strip().lower()
        if not email:
            return
        role_id = (member.get("role_id") or "").strip()
        label = role_labels.get(role_id, "")
        if not label:
            scope = f"workspace {workspace_id}" if workspace_id else "org"
            unresolved.append(f"{email} ({scope}, role_id={role_id or '<none>'})")
        rows.append(
            {
                "email": email,
                "langsmith_role": label,
                "workspace_id": workspace_id,
                "workspace_name": workspace_name,
            }
        )

    for member in client.get_paginated("/orgs/current/members/active"):
        if isinstance(member, dict):
            append_row(member, "", "")

    original_workspace = client.session.headers.get("X-Tenant-Id")
    try:
        for workspace in workspaces:
            workspace_id = str(workspace.get("id") or "").strip()
            if not workspace_id:
                continue
            workspace_name = get_workspace_name(workspace)
            client.set_workspace(workspace_id)
            for member in client.get_paginated("/workspaces/current/members/active"):
                if isinstance(member, dict):
                    append_row(member, workspace_id, workspace_name)
    finally:
        client.set_workspace(original_workspace)

    return rows, unresolved


def _write_members_csv(path: str, rows: list[dict]) -> None:
    """Write members CSV rows with the columns the import path expects."""
    fieldnames = ["email", "langsmith_role", "workspace_id", "workspace_name"]
    try:
        with Path(path).open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(rows)
    except OSError as e:
        raise click.ClickException(f"Failed writing members CSV: {e}") from e


def _csv_rows_to_org_members(
    csv_rows: list[dict],
    default_org_role_id: str | None = None,
    *,
    direct_workspace_invites: bool = False,
) -> list[dict]:
    """Build org member payloads from CSV rows.

    Rows with an empty ``workspace_id`` are org-level assignments whose
    ``role_id`` is used directly.  Users who only appear in workspace
    rows (non-empty ``workspace_id``) are assigned *default_org_role_id*
    (typically ORGANIZATION_USER) so they can be invited to the org.

    When ``direct_workspace_invites`` is true, workspace-only users also
    carry through ``workspace_ids`` and ``workspace_role_id`` when all of
    their workspace rows share the same workspace role. This is used by
    single-instance CSV sync so a new org invite can include initial
    workspace access in the same API call.
    """
    org_rows = [r for r in csv_rows if not r.get("workspace_id")]
    ws_rows = [r for r in csv_rows if r.get("workspace_id")]

    members_by_email: dict[str, dict] = {}
    ws_rows_by_email: dict[str, list[dict]] = {}
    for row in ws_rows:
        ws_rows_by_email.setdefault(row["email"], []).append(row)

    for row in org_rows:
        email = row["email"]
        existing = members_by_email.get(email)
        if existing and existing["role_id"] != row["role_id"]:
            raise click.ClickException(
                "Members CSV has conflicting org-level roles for "
                f"{email}: '{existing['role_id']}' vs '{row['role_id']}'"
            )
        if not existing:
            members_by_email[email] = {
                "id": email,
                "email": email,
                "role_id": row["role_id"],
                "full_name": "",
            }

    for row in ws_rows:
        email = row["email"]
        if email not in members_by_email and default_org_role_id:
            member = {
                "id": email,
                "email": email,
                "role_id": default_org_role_id,
                "full_name": "",
            }
            if direct_workspace_invites:
                workspace_rows = ws_rows_by_email.get(email, [])
                workspace_role_ids = _effective_workspace_role_ids_for_rows(
                    email,
                    workspace_rows,
                )
                if len(workspace_role_ids) == 1:
                    member["workspace_ids"] = sorted(
                        {
                            workspace_row["workspace_id"]
                            for workspace_row in workspace_rows
                            if workspace_row.get("workspace_id")
                        }
                    )
                    member["workspace_role_id"] = next(iter(workspace_role_ids))
            members_by_email[email] = member

    if direct_workspace_invites:
        for email, workspace_rows in ws_rows_by_email.items():
            member = members_by_email.get(email)
            if not member:
                continue
            workspace_role_ids = _effective_workspace_role_ids_for_rows(
                email,
                workspace_rows,
            )
            if len(workspace_role_ids) != 1:
                continue
            member.setdefault(
                "workspace_ids",
                sorted(
                    {
                        workspace_row["workspace_id"]
                        for workspace_row in workspace_rows
                        if workspace_row.get("workspace_id")
                    }
                ),
            )
            member.setdefault("workspace_role_id", next(iter(workspace_role_ids)))

    return list(members_by_email.values())


def _csv_rows_for_workspace(csv_rows: list[dict], source_workspace_id: str) -> list[dict]:
    """Build workspace member payloads for a specific source workspace."""
    rows_for_workspace = [row for row in csv_rows if row["workspace_id"] == source_workspace_id]
    rows_by_email: dict[str, list[dict]] = {}
    for row in rows_for_workspace:
        email = row["email"]
        rows_by_email.setdefault(email, []).append(row)

    members_by_email: dict[str, dict] = {}
    for email, rows in rows_by_email.items():
        try:
            role_id = select_effective_workspace_role_id(
                rows,
                email=email,
                workspace_id=source_workspace_id,
            )
        except ValueError as e:
            raise click.ClickException(str(e)) from e
        members_by_email[email] = {
            "id": f"{source_workspace_id}:{email}",
            "email": email,
            "role_id": role_id,
            "full_name": "",
        }
    return list(members_by_email.values())


def _normalize_single_instance_url(url: str) -> str:
    """Normalize base URLs before validating single-instance mode."""
    normalized = (url or "").rstrip("/").lower()
    for suffix in ("/api/v1", "/api/v2"):
        if normalized.endswith(suffix):
            normalized = normalized[: -len(suffix)]
            break
    return normalized.rstrip("/")


def _configure_single_instance(config: Config) -> None:
    """Mirror one resolved connection config onto both clients for single-instance runs."""
    candidates: list[tuple[str, str, str]] = []
    if config.source.api_key:
        candidates.append(("source", config.source.api_key, config.source.base_url))
    if config.destination.api_key:
        candidates.append(("destination", config.destination.api_key, config.destination.base_url))

    if not candidates:
        raise click.ClickException(
            "Single-instance mode requires a target API key and URL. "
            "Pass --api-key and --url, or provide one unambiguous configured connection."
        )

    unique_candidates = {
        (api_key, _normalize_single_instance_url(base_url)): base_url
        for _, api_key, base_url in candidates
    }
    if len(unique_candidates) != 1:
        raise click.ClickException(
            "Single-instance mode found multiple configured LangSmith targets. "
            "Pass --api-key and --url to choose the target instance explicitly."
        )

    canonical_key, _ = next(iter(unique_candidates))
    canonical_url = next(iter(unique_candidates.values()))

    config.source.api_key = canonical_key
    config.destination.api_key = canonical_key
    config.source.base_url = canonical_url
    config.destination.base_url = canonical_url


def _resolve_single_instance_workspace_ids(
    csv_rows: list[dict],
    available_workspace_ids: set[str],
    *,
    source_of_truth: bool,
) -> list[str]:
    """Return workspace IDs to reconcile for a single-instance CSV sync."""
    csv_workspace_ids = {
        (row.get("workspace_id") or "").strip()
        for row in csv_rows
        if (row.get("workspace_id") or "").strip()
    }
    unknown_workspace_ids = sorted(csv_workspace_ids - available_workspace_ids)
    if unknown_workspace_ids:
        raise click.ClickException(
            "Members CSV references unknown workspace_id value(s): "
            + ", ".join(unknown_workspace_ids)
        )

    workspace_ids = (
        available_workspace_ids | csv_workspace_ids if source_of_truth else csv_workspace_ids
    )
    return sorted(workspace_ids)


@dataclass(frozen=True)
class SingleInstanceUsersPlan:
    """Resolved single-instance users CSV plan."""

    workspace_ids: list[str]
    org_members: list[dict]
    workspace_members_by_id: dict[str, list[dict]]
    operator_notes: list[str]


def _workspace_display_names(workspace: dict) -> list[str]:
    """Return all stable names an operator might put in the CSV."""
    names: list[str] = []
    for key in ("display_name", "name", "tenant_handle"):
        name = str(workspace.get(key) or "").strip()
        if name and name not in names:
            names.append(name)
    return names


def _normalize_workspace_name_for_compare(name: str) -> str:
    """Normalize display labels for CSV-vs-target workspace name checks."""
    return " ".join(name.split()).casefold()


def _validate_csv_workspace_names(
    csv_rows: list[dict],
    available_workspaces_by_id: dict[str, dict],
) -> None:
    """Validate optional workspace_name hints against known target workspaces."""
    mismatches: list[str] = []
    for row in csv_rows:
        workspace_id = (row.get("workspace_id") or "").strip()
        csv_name = (row.get("workspace_name") or "").strip()
        if not workspace_id or not csv_name:
            continue

        workspace = available_workspaces_by_id.get(workspace_id) or {}
        target_names = _workspace_display_names(workspace)
        if not target_names:
            continue

        normalized_csv_name = _normalize_workspace_name_for_compare(csv_name)
        normalized_target_names = {
            _normalize_workspace_name_for_compare(name) for name in target_names
        }
        if normalized_csv_name not in normalized_target_names:
            mismatches.append(
                f"{workspace_id}: CSV workspace_name '{csv_name}' does not match "
                f"target workspace name '{target_names[0]}'"
            )

    if mismatches:
        raise click.ClickException("Members CSV workspace_name mismatch: " + "; ".join(mismatches))


def _single_instance_operator_notes(
    csv_rows: list[dict],
    org_members: list[dict],
) -> list[str]:
    """Explain how mixed workspace roles are staged for pending invitees."""
    direct_invite_by_email = {
        member["email"]
        for member in org_members
        if member.get("workspace_ids") and member.get("workspace_role_id")
    }
    workspace_rows_by_email: dict[str, list[dict]] = {}
    for row in csv_rows:
        if (row.get("workspace_id") or "").strip():
            workspace_rows_by_email.setdefault(row["email"], []).append(row)

    notes: list[str] = []
    for email, workspace_rows in sorted(workspace_rows_by_email.items()):
        if email in direct_invite_by_email:
            continue
        workspace_role_ids = {
            (row.get("role_id") or "").strip()
            for row in workspace_rows
            if (row.get("role_id") or "").strip()
        }
        if len(workspace_role_ids) > 1:
            notes.append(
                f"{email} has multiple workspace roles; the initial org invite "
                "uses one workspace role for all included workspaces. "
                "Phase 3 stages each workspace's role separately before acceptance. "
                "Accepting the org invite activates all staged workspace memberships."
            )
    return notes


def _build_single_instance_users_plan(
    csv_rows: list[dict],
    *,
    available_workspaces: list[dict],
    default_org_role_id: str | None,
    source_of_truth: bool,
) -> SingleInstanceUsersPlan:
    """Build all derived single-instance users sync inputs in one place."""
    available_workspaces_by_id = {
        workspace["id"]: workspace for workspace in available_workspaces if workspace.get("id")
    }
    workspace_ids = _resolve_single_instance_workspace_ids(
        csv_rows,
        set(available_workspaces_by_id),
        source_of_truth=source_of_truth,
    )
    _validate_csv_workspace_names(csv_rows, available_workspaces_by_id)
    org_members = _csv_rows_to_org_members(
        csv_rows,
        default_org_role_id=default_org_role_id,
        direct_workspace_invites=True,
    )
    workspace_members_by_id = {
        workspace_id: _csv_rows_for_workspace(csv_rows, workspace_id)
        for workspace_id in workspace_ids
    }

    return SingleInstanceUsersPlan(
        workspace_ids=workspace_ids,
        org_members=org_members,
        workspace_members_by_id=workspace_members_by_id,
        operator_notes=_single_instance_operator_notes(csv_rows, org_members),
    )


def _print_single_instance_users_summary(
    config: Config,
    *,
    csv_rows: list[dict],
    workspace_ids: list[str],
    csv_source_of_truth: bool,
    skip_workspace_members: bool,
    operator_notes: list[str] | None = None,
) -> None:
    """Print a concise, high-signal summary for single-instance CSV sync runs."""
    org_rows = sum(1 for row in csv_rows if not row.get("workspace_id"))
    workspace_rows = len(csv_rows) - org_rows

    console.print("\n[bold]Single-Instance User Sync[/bold]")
    console.print(f"  Target: {config.destination.base_url}")
    console.print(
        f"  CSV rows: {len(csv_rows)} total ({org_rows} org-level, {workspace_rows} workspace-level)"
    )
    console.print(
        f"  Execution: {'dry run (no changes will be sent)' if config.migration.dry_run else 'live apply'}"
    )
    console.print(
        f"  Removals: {'enabled (authoritative CSV sync)' if csv_source_of_truth else 'disabled (add/update only)'}"
    )
    console.print("  Row selection: disabled (all CSV rows will be applied)")
    if skip_workspace_members:
        console.print("  Workspace access: skipped")
    elif csv_source_of_truth:
        console.print(
            f"  Workspace access: authoritative across {len(workspace_ids)} target workspace(s); "
            "memberships missing from the CSV will be removed"
        )
    elif workspace_ids:
        console.print(
            f"  Workspace access: direct target workspace IDs from CSV ({len(workspace_ids)} workspace(s) in scope)"
        )
        console.print(
            "  Missing CSV rows: preserved "
            "(workspace memberships missing from the CSV will be preserved)"
        )
    else:
        console.print("  Workspace access: no workspace rows in the CSV")
    for note in operator_notes or []:
        console.print(f"  [yellow]Note:[/yellow] {note}")


def _workspace_scope_key(orchestrator) -> str:
    """Build a stable preflight scope key for the active workspace pair."""
    pair = _active_workspace_pair(orchestrator)
    source_ws = pair["source"] or "default"
    dest_ws = pair["dest"] or "default"
    return f"{source_ws}->{dest_ws}"


def _probe_lookup_capability(client, endpoint: str) -> tuple[bool, str]:
    """Probe a lookup endpoint without mutating state or exhausting pagination."""
    try:
        client.get(endpoint, params={"limit": 1})
        return True, "ok"
    except Exception as e:  # noqa: BLE001
        return False, str(e)


def _run_preflight(orchestrator, config: Config, resources: Iterable[str]) -> None:
    """Run a read-only capability and dependency preflight for the active workspace pair."""
    state = _ensure_migration_session(orchestrator, config)
    scope_key = _workspace_scope_key(orchestrator)
    resource_list = sorted(set(resources))
    resource_set = set(resource_list)
    workspace_pair = _active_workspace_pair(orchestrator)

    state.record_inventory(
        f"preflight:{scope_key}:workspace_pair",
        workspace_pair,
    )
    state.record_inventory(
        f"preflight:{scope_key}:resources",
        resource_list,
    )

    source_workspace_probe = discover_workspaces(orchestrator.source_client)
    dest_workspace_probe = discover_workspaces(orchestrator.dest_client)
    state.record_inventory(f"preflight:{scope_key}:source_workspaces", source_workspace_probe)
    state.record_inventory(f"preflight:{scope_key}:dest_workspaces", dest_workspace_probe)
    state.record_capability(
        f"workspaces:{scope_key}",
        "source_discovery",
        supported=bool(source_workspace_probe.get("workspaces"))
        or any(probe.get("supported") for probe in source_workspace_probe.get("probes", [])),
        detail="ok" if source_workspace_probe.get("workspaces") else "workspace_probe_completed",
        evidence=source_workspace_probe,
        probe="workspace_discovery",
    )
    state.record_capability(
        f"workspaces:{scope_key}",
        "dest_discovery",
        supported=bool(dest_workspace_probe.get("workspaces"))
        or any(probe.get("supported") for probe in dest_workspace_probe.get("probes", [])),
        detail="ok" if dest_workspace_probe.get("workspaces") else "workspace_probe_completed",
        evidence=dest_workspace_probe,
        probe="workspace_discovery",
    )

    lookup_probes = []
    if {"experiments", "runs", "feedback", "rules", "charts"} & resource_set:
        lookup_probes.append(("project_lookup", "/sessions"))
    if {"datasets", "experiments", "rules"} & resource_set:
        lookup_probes.append(("dataset_lookup", "/datasets"))
    if {"queues", "rules"} & resource_set:
        lookup_probes.append(("queue_lookup", "/annotation-queues"))

    for label, endpoint in lookup_probes:
        source_supported, source_detail = _probe_lookup_capability(
            orchestrator.source_client, endpoint
        )
        dest_supported, dest_detail = _probe_lookup_capability(orchestrator.dest_client, endpoint)
        state.record_capability(
            f"preflight:{scope_key}",
            f"source_{label}",
            supported=source_supported,
            detail=source_detail,
            probe=f"GET {endpoint}",
        )
        state.record_capability(
            f"preflight:{scope_key}",
            f"dest_{label}",
            supported=dest_supported,
            detail=dest_detail,
            probe=f"GET {endpoint}",
        )

    if "users" in resource_list:
        UserRoleMigrator(
            orchestrator.source_client,
            orchestrator.dest_client,
            state,
            config,
        ).probe_capabilities()
    if "prompts" in resource_list or "rules" in resource_list:
        PromptMigrator(
            orchestrator.source_client,
            orchestrator.dest_client,
            state,
            config,
        ).probe_capabilities()
    if "rules" in resource_list:
        RulesMigrator(
            orchestrator.source_client,
            orchestrator.dest_client,
            state,
            config,
        ).probe_capabilities()
    if "charts" in resource_list:
        ChartMigrator(
            orchestrator.source_client,
            orchestrator.dest_client,
            state,
            config,
        ).probe_capabilities()

    dependency_edges = {
        f"experiments:{scope_key}": [f"datasets:{scope_key}"],
        f"runs:{scope_key}": [f"experiments:{scope_key}"],
        f"feedback:{scope_key}": [f"runs:{scope_key}"],
        f"rules:{scope_key}": [
            f"project_lookup:{scope_key}",
            f"dataset_lookup:{scope_key}",
            f"queue_lookup:{scope_key}",
            f"prompts:{scope_key}",
        ],
        f"charts:{scope_key}": [
            f"project_lookup:{scope_key}",
            f"section_scoped_create:{scope_key}",
        ],
        f"workspace_scoped_resources:{scope_key}": [f"workspaces:{scope_key}"],
    }
    for node, dependencies in dependency_edges.items():
        for dependency in dependencies:
            state.add_dependency(node, dependency)

    orchestrator.state_manager.save()


def _display_resolution_summary(orchestrator) -> None:
    """Print a consistent migration resolution summary."""
    if not orchestrator.state:
        return

    stats = orchestrator.state.get_statistics()
    terminal = stats.get("terminal", {})
    bundle_path = orchestrator.state.write_remediation_bundle()
    bundle_display = (
        str(bundle_path.resolve()) if bundle_path else orchestrator.state.remediation_bundle_path
    )

    console.print("\n[bold]Resolution Summary[/bold]")
    console.print(f"  Migrated: {terminal.get(ResolutionOutcome.MIGRATED.value, 0)}")
    console.print(
        f"  Verified downgrade: {terminal.get(ResolutionOutcome.MIGRATED_WITH_VERIFIED_DOWNGRADE.value, 0)}"
    )
    console.print(f"  Blocked: {terminal.get(ResolutionOutcome.BLOCKED_WITH_CHECKPOINT.value, 0)}")
    retryable = len(orchestrator.state.get_failed_items(max_attempts=None))
    if retryable:
        console.print(f"  Retryable with resume: {retryable}")
    captured = terminal.get(ResolutionOutcome.ARCHIVE_CAPTURED.value, 0)
    if captured:
        console.print(f"  Captured to archive: {captured}")
    console.print(
        f"  Exported/manual apply: {terminal.get(ResolutionOutcome.EXPORTED_WITH_MANUAL_APPLY.value, 0)}"
    )
    if bundle_display:
        console.print(f"  Remediation bundle: {bundle_display}")
    console.print("  Resume command: langsmith-migrator resume")

    actionable_groups = orchestrator.state.get_actionable_groups()
    if actionable_groups:
        console.print("\n[bold]Actionable Next Steps[/bold]")
        for group in actionable_groups[:5]:
            item_count = len(group["items"])
            if item_count == 1:
                console.print(f"  • {group['subjects'][0]}: {group['next_action']}")
            else:
                affected = orchestrator.state.format_actionable_subjects(
                    group["subjects"],
                    max_items=3,
                )
                console.print(
                    f"  • {group['label']} ({item_count} items: {affected}): {group['next_action']}"
                )


def _needs_operator_action(state) -> bool:
    """Return True when the session requires manual remediation or follow-up."""
    if state is None:
        return False
    terminal = state.get_terminal_counts()
    return bool(
        terminal.get(ResolutionOutcome.BLOCKED_WITH_CHECKPOINT.value)
        or terminal.get(ResolutionOutcome.EXPORTED_WITH_MANUAL_APPLY.value)
        or state.remediation_queue
        or state.get_failed_items(max_attempts=None)
    )


def _exit_for_remediation_if_needed(ctx, config: Config, orchestrator) -> None:
    """Exit with code 2 in non-interactive mode when manual action is required."""
    if (
        config.migration.non_interactive
        and orchestrator.state
        and _needs_operator_action(orchestrator.state)
    ):
        console.print(
            "\n[yellow]Manual or external follow-up is required. Review the remediation bundle and run `langsmith-migrator resume` after resolving the blockers.[/yellow]"
        )
        ctx.exit(2)


def display_banner():
    """Display minimal banner."""
    console.print("\n[bold]LangSmith Migration Tool[/bold]\n")


def ensure_config(config: Config) -> bool:
    """Ensure configuration is valid, prompting for missing values."""
    is_valid, errors = config.validate()

    if not is_valid:
        # Check if we're missing credentials specifically
        missing_creds = any("API key is required" in error for error in errors)

        if missing_creds and not config.migration.non_interactive:
            # Prompt for missing credentials
            config.prompt_for_credentials(console)

            # Re-validate after prompting
            is_valid, errors = config.validate()

            if not is_valid:
                console.print("[red]Configuration still invalid after prompting:[/red]")
                for error in errors:
                    console.print(f"  • {error}")
                return False

        if config.migration.non_interactive:
            guidance: list[str] = []
            if missing_creds:
                guidance.append(
                    "Provide credentials via CLI flags or environment variables "
                    "before running in --non-interactive mode."
                )
            error_lines = [f"  • {error}" for error in errors]
            if guidance:
                error_lines.extend(f"  • {line}" for line in guidance)
            raise click.ClickException(
                "Configuration is invalid in --non-interactive mode:\n" + "\n".join(error_lines)
            )
        else:
            # Non-credential errors
            for error in errors:
                console.print(f"[red]Error:[/red] {error}")
            return False

    return True


def _is_langsmith_cloud(base_url: str) -> bool:
    """True for every LangSmith Cloud region; BYOC and self-hosted use other domains."""
    host = (urlparse(base_url).hostname or "").lower()
    return host == "smith.langchain.com" or host.endswith(".smith.langchain.com")


def _stdin_is_tty() -> bool:
    return sys.stdin.isatty()


def _confirm_cloud_import(config: Config) -> bool:
    """Ask the user to contact support before importing into LangSmith Cloud."""
    if config.migration.dry_run or not _is_langsmith_cloud(config.destination.base_url):
        return True
    console.print(
        "[bold yellow]Warning: the destination is LangSmith Cloud "
        f"({config.destination.base_url})[/bold yellow]\n"
        "  • Contact LangChain support before you import: https://support.langchain.com\n"
        "  • Imported traces and experiment runs count toward your usage quota and may be billed.\n"
        "  • Large imports can hit API rate limits, which also affects your live tracing."
    )
    if not config.migration.non_interactive and not _stdin_is_tty():
        raise click.ClickException(
            "Importing into LangSmith Cloud needs confirmation, but stdin is not a terminal. "
            "Pass --non-interactive to continue without it: "
            "langsmith-migrator --non-interactive <command>"
        )
    if _confirm_action(
        config,
        "Have you contacted LangChain support about this import?",
        default=False,
        non_interactive_value=True,
    ):
        return True
    console.print("[yellow]Cancelled. Nothing was imported.[/yellow]")
    return False


@click.group()
@click.option(
    "--source-key",
    help="Source API key (env: LANGSMITH_SOURCE_API_KEY; legacy: LANGSMITH_OLD_API_KEY)",
)
@click.option(
    "--dest-key",
    help="Destination API key (env: LANGSMITH_DESTINATION_API_KEY; legacy: LANGSMITH_NEW_API_KEY)",
)
@click.option(
    "--source-url",
    help="Source base URL (env: LANGSMITH_SOURCE_BASE_URL; legacy: LANGSMITH_OLD_BASE_URL)",
)
@click.option(
    "--dest-url",
    help="Destination base URL (env: LANGSMITH_DESTINATION_BASE_URL; legacy: LANGSMITH_NEW_BASE_URL)",
)
@click.option("--no-ssl", is_flag=True, help="Disable SSL verification")
@click.option(
    "--batch-size",
    type=click.IntRange(min=1, max=1000),
    help="Batch size for operations (1-1000, default: 100)",
)
@click.option(
    "--workers",
    type=click.IntRange(min=1, max=10),
    help="Number of concurrent workers (1-10, default: 4)",
)
@click.option("--dry-run", is_flag=True, help="Run in dry-run mode (no changes)")
@click.option(
    "--skip-existing", is_flag=True, help="Skip existing resources instead of updating them"
)
@click.option(
    "--non-interactive",
    is_flag=True,
    help="Disable prompts and emit exit code 2 when remediation is required",
)
@click.option(
    "--preserve-ids",
    is_flag=True,
    help="Create datasets, examples, experiments, runs and feedback with their source IDs "
    "so cross-resource references survive; runs keep their original timestamps",
)
@click.option("--verbose", "-v", is_flag=True, help="Enable verbose output")
@click.pass_context
def cli(
    ctx,
    source_key,
    dest_key,
    source_url,
    dest_url,
    no_ssl,
    batch_size,
    workers,
    dry_run,
    skip_existing,
    non_interactive,
    preserve_ids,
    verbose,
):
    """LangSmith Migration Tool - Migrate data between LangSmith instances."""
    ctx.ensure_object(dict)
    _install_log_filters()

    # Create configuration
    try:
        config = Config(
            source_api_key=source_key,
            dest_api_key=dest_key,
            source_url=source_url,
            dest_url=dest_url,
            verify_ssl=not no_ssl,
            batch_size=batch_size,
            concurrent_workers=workers,
            dry_run=dry_run,
            skip_existing=skip_existing if skip_existing else None,
            non_interactive=non_interactive,
            verbose=verbose,
            preserve_ids=preserve_ids if preserve_ids else None,
        )
    except ValueError as exc:
        raise click.ClickException(str(exc)) from exc

    ctx.obj["config"] = config
    ctx.obj["state_manager"] = StateManager()
    config.state_manager = ctx.obj["state_manager"]


@cli.command()
@ssl_option
@click.pass_context
def test(ctx):
    """Test connections to source and destination instances."""
    config = ctx.obj["config"]

    display_banner()

    if not ensure_config(config):
        return

    config.display_summary(console)

    console.print("Testing connections... ", end="")
    orchestrator = MigrationOrchestrator(config, ctx.obj["state_manager"])

    source_ok, dest_ok, source_error, dest_error = orchestrator.test_connections_detailed()
    if not source_ok or not dest_ok:
        console.print("[red]✗[/red]")
        for label, ok, error in (
            ("Source", source_ok, source_error),
            ("Destination", dest_ok, dest_error),
        ):
            if not ok:
                reason = error or "No error details available"
                console.print(f"[red]{label} connection failed: {escape(reason)}[/red]")
        console.print("[dim]Run with -v before 'test' for request details.[/dim]")
        orchestrator.cleanup()
        ctx.exit(1)
        return
    console.print("[green]✓[/green]")

    # Discover and display workspaces (only when verbose)
    if config.migration.verbose:
        source_ws = _list_workspaces(orchestrator.source_client)
        dest_ws = _list_workspaces(orchestrator.dest_client)
        if source_ws or dest_ws:
            console.print()
            if source_ws:
                display_workspaces(console, source_ws, "Source")
            if dest_ws:
                display_workspaces(console, dest_ws, "Destination")

    orchestrator.cleanup()


@cli.command()
@ssl_option
@click.option("--include-experiments", is_flag=True, help="Include experiments with datasets")
@click.option(
    "--skip-runs",
    is_flag=True,
    help="With --include-experiments, create experiments and feedback but do not replay "
    "their runs; requires --preserve-ids so feedback still points at the source run IDs",
)
@click.option("--all", "select_all", is_flag=True, help="Migrate all datasets")
@click.option(
    "--all-workspaces",
    is_flag=True,
    help="Migrate every source workspace into the destination workspace with the same ID, "
    "without selection prompts",
)
@click.option(
    "--byoc-migration",
    is_flag=True,
    help="Self-hosted to BYOC profile: implies --preserve-ids, --non-interactive, --all, "
    "--all-workspaces, --include-experiments and --skip-runs; skips feedback",
)
@click.option(
    "--dataset",
    "dataset_filters",
    multiple=True,
    help="Dataset name or ID to migrate; repeatable. Only the matched datasets (and, with "
    "--include-experiments, their experiments) are migrated, without selection prompts.",
)
@click.option(
    "--validate",
    is_flag=True,
    help="Only compare the selected datasets' example (and experiment) counts with the "
    "destination; copy nothing. A migration runs the same check when it ends.",
)
@workspace_options
@click.pass_context
def datasets(
    ctx,
    include_experiments,
    skip_runs,
    select_all,
    all_workspaces,
    byoc_migration,
    dataset_filters,
    validate,
    source_workspace,
    dest_workspace,
    map_workspaces,
):
    """Migrate datasets with interactive selection."""
    config = ctx.obj["config"]
    state_manager = ctx.obj["state_manager"]

    display_banner()

    if byoc_migration:
        _apply_byoc_migration_profile(config)
        include_experiments = skip_runs = select_all = all_workspaces = True

    if skip_runs and not config.migration.preserve_ids:
        raise click.ClickException("--skip-runs requires --preserve-ids")
    config.migration.skip_runs = skip_runs

    if not ensure_config(config):
        return
    if not validate and not _confirm_cloud_import(config):
        return

    orchestrator = MigrationOrchestrator(config, state_manager)

    # Test connections first
    console.print("Testing connections... ", end="")
    source_ok, dest_ok, source_error, dest_error = orchestrator.test_connections_detailed()
    if not source_ok:
        console.print("[red]✗ Source connection failed[/red]")
        if source_error:
            console.print(f"[red]  {source_error}[/red]")
        return
    if not dest_ok:
        console.print("[yellow]⚠ Source OK, destination connection failed[/yellow]")
        if dest_error:
            console.print(f"[yellow]  {dest_error}[/yellow]")
        console.print("Continuing with source-only operations...")
    else:
        console.print("[green]✓[/green]")

    # Resolve workspace context
    ws_result = _resolve_workspaces(
        orchestrator,
        source_workspace,
        dest_workspace,
        map_workspaces,
        non_interactive=config.migration.non_interactive,
        all_workspaces=all_workspaces,
    )
    if ws_result is _WS_ABORTED:
        ctx.exit(1)
        return
    if ws_result is _WS_CANCELLED:
        console.print("[yellow]Cancelled[/yellow]")
        return

    ws_pairs = list(ws_result.workspace_mapping.items()) if ws_result else [(None, None)]

    dataset_migrator = DatasetMigrator(
        orchestrator.source_client, orchestrator.dest_client, None, config
    )

    unmatched_filters = set(dataset_filters)
    mismatched = 0

    try:
        for src_ws, dst_ws in ws_pairs:
            if src_ws and dst_ws:
                orchestrator.set_workspace_context(src_ws, dst_ws)
                console.print(f"\n[bold cyan]Workspace: {src_ws} -> {dst_ws}[/bold cyan]")

            _run_preflight(
                orchestrator,
                config,
                ["datasets", "experiments"] if include_experiments else ["datasets"],
            )

            # Get datasets
            console.print("Fetching datasets... ", end="")
            ds = dataset_migrator.list_datasets()

            if not ds:
                console.print("[yellow]none found[/yellow]")
                continue

            console.print(f"found {len(ds)}\n")

            if dataset_filters:
                ds, missing = _filter_datasets(ds, dataset_filters)
                # A selector only counts as missing if no workspace pair contains it.
                unmatched_filters &= set(missing)
                console.print(f"Restricted to {len(ds)} dataset(s) by --dataset")
                if not ds:
                    continue
                select_all = True

            # Select datasets
            selected = _select_or_all(
                config,
                ds,
                select_all=select_all,
                title="Select Datasets to Migrate",
                columns=[
                    {"key": "name", "title": "Name", "width": 40},
                    {"key": "id", "title": "ID", "width": 36},
                    {"key": "description", "title": "Description", "width": 50},
                    {"key": "example_count", "title": "Examples", "width": 10},
                ],
            )

            if not selected:
                console.print("[yellow]No datasets selected[/yellow]")
                continue

            if validate:
                mismatched += _report_dataset_comparison(
                    dataset_migrator, selected, include_experiments
                )
                continue

            inc_exp = include_experiments
            if not inc_exp:
                inc_exp = _confirm_action(
                    config,
                    "\nInclude experiments with datasets?",
                    default=False,
                    non_interactive_value=False,
                )

            console.print(f"\nSelected {len(selected)} dataset(s)")
            if inc_exp and skip_runs and config.migration.skip_feedback:
                console.print("[dim]Including experiment metadata; runs and feedback are not replayed[/dim]")
            elif inc_exp and skip_runs:
                console.print("[dim]Including experiments and feedback; runs are not replayed[/dim]")
            elif inc_exp:
                console.print("[dim]Including experiments, runs, and feedback[/dim]")
            if config.migration.dry_run:
                console.print("[dim]Mode: Dry Run (no changes)[/dim]")

            if not _confirm_action(config, "\nProceed?", default=True, non_interactive_value=True):
                console.print("[yellow]Cancelled[/yellow]")
                continue

            dataset_ids = [d["id"] for d in selected]

            try:
                orchestrator.migrate_datasets_parallel(
                    dataset_ids, include_examples=True, include_experiments=inc_exp
                )

                console.print("\n[green]✓[/green] Migration completed")

                if orchestrator.state:
                    stats = orchestrator.state.get_statistics()
                    if stats["completed"] > 0:
                        console.print(f"  Migrated: {stats['completed']} dataset(s)")
                    if stats["failed"] > 0:
                        console.print(f"  [red]Failed: {stats['failed']}[/red]")
                    if inc_exp and "by_type" in stats and "experiment" in stats["by_type"]:
                        exp_stats = stats["by_type"]["experiment"]
                        console.print(
                            f"  Experiments: {exp_stats['completed']} completed, {exp_stats['failed']} failed"
                        )

            except Exception as e:
                console.print(f"\n[red]Migration failed: {e}[/red]")

            if not config.migration.dry_run:
                mismatched += _report_dataset_comparison(dataset_migrator, selected, inc_exp)

        if ws_result:
            orchestrator.clear_workspace_context()
        if not validate:
            _display_resolution_summary(orchestrator)
            _exit_for_remediation_if_needed(ctx, config, orchestrator)
    except Exception as e:
        console.print(f"\n[red]Migration failed: {e}[/red]")
        ctx.exit(1)
    finally:
        orchestrator.cleanup()

    if unmatched_filters:
        console.print(
            f"[red]--dataset not found in any source workspace: "
            f"{', '.join(sorted(unmatched_filters))}[/red]"
        )
        ctx.exit(1)
    if mismatched:
        ctx.exit(1)


def _report_dataset_comparison(dataset_migrator, datasets_to_check, include_experiments) -> int:
    """Print how the destination copies compare with the source; returns how many differ."""
    console.print("\nValidating datasets against the destination... ", end="")
    results = compare_datasets(dataset_migrator, datasets_to_check, include_experiments)
    differing = [r for r in results if not r.matches]
    if not differing:
        console.print(f"[green]✓ {len(results)} dataset(s) match[/green]")
        return 0
    console.print(f"[red]{len(differing)} of {len(results)} dataset(s) differ[/red]")
    table = Table(show_header=True)
    table.add_column("Dataset")
    table.add_column("Source ID", style="dim")
    table.add_column("Examples (src → dest)")
    if include_experiments:
        table.add_column("Experiments (src → dest)")
    table.add_column("Problem")
    for r in differing:
        problem = r.error or ("missing on destination" if r.dest_id is None else "counts differ")
        row = [r.name, r.source_id, f"{r.source_examples} → {r.dest_examples}"]
        if include_experiments:
            row.append(f"{r.source_experiments} → {r.dest_experiments}")
        table.add_row(*row, problem)
    console.print(table)
    return len(differing)


def _select_resume_session(config: Config, state_manager: StateManager):
    """Return the selected migration session, or None if the user cancels."""
    sessions = state_manager.list_sessions()

    if not sessions:
        console.print("[yellow]No previous migration sessions found[/yellow]")
        return None

    table = Table(title="Available Migration Sessions", show_header=True)
    table.add_column("#", style="cyan", width=3)
    table.add_column("Session ID", style="dim")
    table.add_column("Started", style="green")
    table.add_column("Status", style="yellow")
    table.add_column("Progress", style="blue")

    for idx, session in enumerate(sessions, 1):
        started = time.strftime("%Y-%m-%d %H:%M", time.localtime(session["started_at"]))
        stats = session.get("statistics", {})
        status = f"{stats.get('completed', 0)}/{stats.get('total', 0)}"
        progress = f"{stats.get('completion_percentage', 0):.1f}%"

        table.add_row(
            str(idx),
            session["session_id"],
            started,
            status,
            progress,
        )

    console.print(table)

    if config.migration.non_interactive:
        return sessions[0]

    choice = console.input("\nEnter session number to resume (or 'q' to quit): ")
    if choice.lower() == "q":
        return None

    try:
        session_idx = int(choice) - 1
        if 0 <= session_idx < len(sessions):
            return sessions[session_idx]
        console.print("[red]Invalid selection[/red]")
        return None
    except ValueError:
        console.print("[red]Invalid input[/red]")
        return None


@cli.command("feedback-configs")
@ssl_option
@click.option(
    "--all-workspaces",
    is_flag=True,
    help="Copy every source workspace into the destination workspace with the same ID, "
    "without selection prompts",
)
@click.option(
    "--byoc-migration",
    is_flag=True,
    help="Self-hosted to BYOC profile: pair every workspace by ID, without prompting.",
)
@workspace_options
@click.pass_context
def feedback_configs(ctx, all_workspaces, byoc_migration, source_workspace, dest_workspace, map_workspaces):
    """Copy feedback configs (label types and scales) the destination lacks."""
    config = ctx.obj["config"]
    display_banner()
    if byoc_migration:
        _apply_byoc_migration_profile(config)
        all_workspaces = True
    if not ensure_config(config):
        return
    if not _confirm_cloud_import(config):
        return
    orchestrator = MigrationOrchestrator(config, ctx.obj["state_manager"])
    try:
        if not orchestrator.test_connections():
            console.print("\n[red]Cannot proceed without valid connections[/red]")
            ctx.exit(1)
            return
        ws_result = _resolve_workspaces(
            orchestrator, source_workspace, dest_workspace, map_workspaces,
            non_interactive=config.migration.non_interactive, all_workspaces=all_workspaces,
        )
        if ws_result is _WS_ABORTED:
            ctx.exit(1)
            return
        if ws_result is _WS_CANCELLED:
            console.print("[yellow]Cancelled[/yellow]")
            return
        ws_pairs = list(ws_result.workspace_mapping.items()) if ws_result else [(None, None)]
        migrator = FeedbackConfigMigrator(orchestrator.source_client, orchestrator.dest_client, None, config)
        failed = 0
        for src_ws, dst_ws in ws_pairs:
            if src_ws and dst_ws:
                orchestrator.set_workspace_context(src_ws, dst_ws)
                console.print(f"\n[bold cyan]Workspace: {src_ws} -> {dst_ws}[/bold cyan]")
            result = migrator.migrate_all()
            failed += result["failed"]
            console.print(
                f"Feedback configs: {result['created']} created, {result['existing']} already present"
                + (f", [red]{result['failed']} failed[/red]" if result["failed"] else "")
            )
            for key, err in result["errors"]:
                console.print(f"  [red]✗[/red] {key}: {err}")
        if ws_result:
            orchestrator.clear_workspace_context()
        if failed:
            ctx.exit(1)
    finally:
        orchestrator.cleanup()


@cli.command()
@ssl_option
@click.option(
    "--include-runs",
    is_flag=True,
    hidden=True,
    help="Link each queue's runs to the destination queue (set by --byoc-migration).",
)
@click.option(
    "--all-workspaces",
    is_flag=True,
    help="Migrate every source workspace into the destination workspace with the same ID, "
    "without selection prompts",
)
@click.option(
    "--byoc-migration",
    is_flag=True,
    help="Self-hosted to BYOC profile: pair every workspace by ID, migrate each queue and "
    "link its queued runs, without prompting. Run it after the trace storage migration.",
)
@workspace_options
@click.pass_context
def queues(
    ctx,
    include_runs,
    all_workspaces,
    byoc_migration,
    source_workspace,
    dest_workspace,
    map_workspaces,
):
    """Migrate annotation queues."""
    config = ctx.obj["config"]
    state_manager = ctx.obj["state_manager"]

    display_banner()

    if byoc_migration:
        _apply_byoc_migration_profile(config)
        all_workspaces = include_runs = True

    if not ensure_config(config):
        return
    if not _confirm_cloud_import(config):
        return

    orchestrator = MigrationOrchestrator(config, state_manager)

    # Test connections
    if not orchestrator.test_connections():
        console.print("\n[red]Cannot proceed without valid connections[/red]")
        orchestrator.cleanup()
        return

    # Resolve workspace context
    ws_result = _resolve_workspaces(
        orchestrator,
        source_workspace,
        dest_workspace,
        map_workspaces,
        non_interactive=config.migration.non_interactive,
        all_workspaces=all_workspaces,
    )
    if ws_result is _WS_ABORTED:
        ctx.exit(1)
        return
    if ws_result is _WS_CANCELLED:
        console.print("[yellow]Cancelled[/yellow]")
        orchestrator.cleanup()
        return

    ws_pairs = list(ws_result.workspace_mapping.items()) if ws_result else [(None, None)]

    queue_migrator = AnnotationQueueMigrator(
        orchestrator.source_client, orchestrator.dest_client, None, config
    )

    for src_ws, dst_ws in ws_pairs:
        if src_ws and dst_ws:
            orchestrator.set_workspace_context(src_ws, dst_ws)
            console.print(f"\n[bold cyan]Workspace: {src_ws} -> {dst_ws}[/bold cyan]")

        _run_preflight(orchestrator, config, ["queues"])

        # Get queues
        console.print("\n[bold]Fetching annotation queues from source...[/bold]")

        queues = queue_migrator.list_queues()

        if not queues:
            console.print("[yellow]No annotation queues found[/yellow]")
            continue

        selected_queues = _select_or_all(
            config,
            queues,
            select_all=config.migration.non_interactive,
            title="Select Annotation Queues to Migrate",
            columns=[
                {"key": "name", "title": "Name", "width": 40},
                {"key": "id", "title": "ID", "width": 36},
                {"key": "description", "title": "Description", "width": 50},
            ],
        )

        if not selected_queues:
            console.print("[yellow]No queues selected[/yellow]")
            continue

        console.print(f"\n[bold]Migrating {len(selected_queues)} annotation queue(s)...[/bold]")
        _ensure_migration_session(orchestrator, config)
        queue_migrator.state = orchestrator.state

        # Perform migration
        success_count = 0
        failed_items = []
        queue_run_results = []

        results_lock = threading.Lock()

        def migrate_one(queue: dict) -> None:
            nonlocal success_count
            item_id = _ensure_state_item(
                orchestrator,
                config,
                "queue",
                queue["id"],
                queue["name"],
                metadata={"queue": queue, "include_runs": include_runs},
            )
            try:
                _mark_state_item_started(orchestrator, item_id)
                new_id = queue_migrator.create_queue(queue)
                with results_lock:
                    success_count += 1
                run_result = None
                if include_runs:
                    run_result = _migrate_queue_runs_for_item(
                        orchestrator, queue_migrator, queue, new_id
                    )
                    if run_result is not None:
                        with results_lock:
                            queue_run_results.append((queue["name"], run_result))
                _finish_queue_state_item(orchestrator, item_id, new_id, run_result)
            except Exception as e:
                with results_lock:
                    failed_items.append((queue["name"], str(e)))
                _mark_state_item_failed(orchestrator, item_id, e)

        # Queues are independent, so they run in a pool like datasets do; each
        # queue's run batches post in its own nested pool (MIGRATION_FEEDBACK_WORKERS).
        workers = max(1, min(config.migration.concurrent_workers, len(selected_queues)))
        save_interval = float(getattr(config.migration, "state_save_interval", 0.0) or 0.0)
        with Progress(console=console) as progress, \
                orchestrator.state_manager.throttled_saves(save_interval):
            task = progress.add_task("Migrating queues...", total=len(selected_queues))
            with ThreadPoolExecutor(max_workers=workers) as executor:
                futures = [executor.submit(migrate_one, q) for q in selected_queues]
                try:
                    for future in as_completed(futures):
                        future.result()
                        progress.advance(task)
                except BaseException:
                    # Ctrl-C or a crash: drop queued queues and stop running ones at
                    # their next request, instead of finishing the whole migration.
                    executor.shutdown(wait=False, cancel_futures=True)
                    for client in (orchestrator.source_client, orchestrator.dest_client):
                        cancel = getattr(client, "cancel", None)
                        if callable(cancel):
                            cancel()
                    raise

        console.print(f"Queues: {success_count} migrated, {len(failed_items)} failed")
        if failed_items and config.migration.verbose:
            for name, err in failed_items:
                console.print(f"  [red]✗[/red] {name}: {err}")
        _report_queue_runs(config, queue_run_results)

    if ws_result:
        orchestrator.clear_workspace_context()

    _display_resolution_summary(orchestrator)
    _exit_for_remediation_if_needed(ctx, config, orchestrator)
    orchestrator.cleanup()


@cli.command(name="model-pricing")
@ssl_option
@workspace_options
@click.pass_context
def model_pricing(ctx, source_workspace, dest_workspace, map_workspaces):
    """Migrate custom model pricing (model-price-map) entries."""
    config = ctx.obj["config"]
    state_manager = ctx.obj["state_manager"]

    display_banner()

    if not ensure_config(config):
        return
    if not _confirm_cloud_import(config):
        return

    orchestrator = MigrationOrchestrator(config, state_manager)

    # Test connections
    if not orchestrator.test_connections():
        console.print("\n[red]Cannot proceed without valid connections[/red]")
        orchestrator.cleanup()
        return

    # Resolve workspace context
    ws_result = _resolve_workspaces(
        orchestrator,
        source_workspace,
        dest_workspace,
        map_workspaces,
        non_interactive=config.migration.non_interactive,
    )
    if ws_result is _WS_ABORTED:
        ctx.exit(1)
        return
    if ws_result is _WS_CANCELLED:
        console.print("[yellow]Cancelled[/yellow]")
        orchestrator.cleanup()
        return

    ws_pairs = list(ws_result.workspace_mapping.items()) if ws_result else [(None, None)]

    pricing_migrator = ModelPriceMapMigrator(
        orchestrator.source_client, orchestrator.dest_client, None, config
    )

    for src_ws, dst_ws in ws_pairs:
        if src_ws and dst_ws:
            orchestrator.set_workspace_context(src_ws, dst_ws)
            console.print(f"\n[bold cyan]Workspace: {src_ws} -> {dst_ws}[/bold cyan]")

        # Get custom model pricing entries (built-in/global prices are excluded)
        console.print("\n[bold]Fetching custom model pricing from source...[/bold]")

        price_maps = pricing_migrator.list_price_maps()

        if not price_maps:
            console.print("[yellow]No custom model pricing found[/yellow]")
            continue

        selected_prices = _select_or_all(
            config,
            price_maps,
            select_all=config.migration.non_interactive,
            title="Select Model Pricing Entries to Migrate",
            columns=[
                {"key": "name", "title": "Name", "width": 40},
                {"key": "provider", "title": "Provider", "width": 20},
                {"key": "match_pattern", "title": "Match", "width": 30},
                {"key": "prompt_cost", "title": "Prompt", "width": 14},
                {"key": "completion_cost", "title": "Completion", "width": 14},
            ],
        )

        if not selected_prices:
            console.print("[yellow]No model pricing entries selected[/yellow]")
            continue

        console.print(
            f"\n[bold]Migrating {len(selected_prices)} model pricing entry(ies)...[/bold]"
        )
        _ensure_migration_session(orchestrator, config)
        pricing_migrator.state = orchestrator.state

        # Perform migration
        success_count = 0
        failed_items = []

        with Progress(console=console) as progress:
            task = progress.add_task("Migrating model pricing...", total=len(selected_prices))
            for entry in selected_prices:
                name = entry.get("name", "unnamed")
                item_id = _ensure_state_item(
                    orchestrator,
                    config,
                    "model_price",
                    entry.get("id", name),
                    name,
                    metadata={"model_price": entry},
                )
                try:
                    _mark_state_item_started(orchestrator, item_id)
                    new_id = pricing_migrator.create_price_map(entry)
                    success_count += 1
                    _mark_state_item_completed(orchestrator, item_id, destination_id=new_id)
                except Exception as e:
                    failed_items.append((name, str(e)))
                    _mark_state_item_failed(orchestrator, item_id, e)
                progress.advance(task)

        console.print(
            f"Model pricing: {success_count} migrated, {len(failed_items)} failed"
        )
        if failed_items and config.migration.verbose:
            for name, err in failed_items:
                console.print(f"  [red]✗[/red] {name}: {err}")

    if ws_result:
        orchestrator.clear_workspace_context()

    _display_resolution_summary(orchestrator)
    _exit_for_remediation_if_needed(ctx, config, orchestrator)
    orchestrator.cleanup()


@cli.command()
@ssl_option
@click.option(
    "--dry-run",
    "users_dry_run",
    is_flag=True,
    help="Preview this users sync without making POST/PATCH/DELETE changes. Same as the global --dry-run.",
)
@click.option("--roles-only", is_flag=True, help="Only migrate custom roles (skip members)")
@click.option("--skip-workspace-members", is_flag=True, help="Skip workspace member migration")
@click.option(
    "--single-instance",
    "--instance",
    is_flag=True,
    help="Use one target LangSmith instance for CSV-driven access sync instead of source→destination migration",
)
@click.option(
    "--csv-source-of-truth",
    "--sync",
    is_flag=True,
    help=(
        "Make the CSV authoritative for single-instance sync: any active org "
        "user or pending invite not present in the CSV will be removed, and "
        "workspace memberships not present in the CSV will also be removed. "
        "Without this flag, CSV mode only adds or updates access."
    ),
)
@click.option(
    "--members-csv",
    "--csv",
    "members_csv",
    type=click.Path(exists=True, dir_okay=False, path_type=str),
    help=(
        "CSV file with member details (email, langsmith_role, workspace_id, "
        "workspace_name). Replaces source member API lookups. Rows with an "
        "empty workspace_id are org-level role assignments. Organization "
        "Admin on a workspace row is treated as org-level access only. In "
        "--single-instance mode, all CSV rows are applied automatically."
    ),
)
@click.option(
    "--api-key",
    "instance_key",
    help="API key for the single-instance CSV sync target. Must be provided together with --url.",
)
@click.option(
    "--url",
    "instance_url",
    help="Base URL for the single-instance CSV sync target. Must be provided together with --api-key.",
)
@click.option(
    "--non-interactive",
    "users_non_interactive",
    is_flag=True,
    help="Disable prompts for this users run. Same behavior as the global --non-interactive.",
)
@click.option(
    "--byoc-migration",
    is_flag=True,
    help="Self-hosted to BYOC profile: copy members into every workspace with the same ID, "
    "without prompting. Run it after the workspaces are imported.",
)
@workspace_options
@click.pass_context
def users(
    ctx,
    users_dry_run,
    roles_only,
    skip_workspace_members,
    single_instance,
    csv_source_of_truth,
    members_csv,
    instance_key,
    instance_url,
    users_non_interactive,
    byoc_migration,
    source_workspace,
    dest_workspace,
    map_workspaces,
):
    """Migrate users and roles, or sync one LangSmith instance from a CSV."""
    config = ctx.obj["config"]
    state_manager = ctx.obj["state_manager"]

    display_banner()

    if users_dry_run:
        config.migration.dry_run = True
    if users_non_interactive or byoc_migration:
        config.migration.non_interactive = True
        config.migration.interactive = False

    if bool(instance_key) != bool(instance_url):
        raise click.ClickException(
            "--api-key and --url must be provided together for single-instance CSV sync"
        )

    if instance_key and instance_url:
        config.source.api_key = instance_key
        config.destination.api_key = instance_key
        config.source.base_url = instance_url
        config.destination.base_url = instance_url

    if instance_key or instance_url or csv_source_of_truth:
        single_instance = True
    if byoc_migration and single_instance:
        raise click.ClickException(
            "--byoc-migration copies members between two instances; it cannot be used with "
            "single-instance CSV sync"
        )

    if single_instance and roles_only:
        raise click.ClickException(
            "--roles-only cannot be combined with --single-instance because "
            "single-instance mode only supports CSV-driven member access sync"
        )
    if roles_only and members_csv:
        raise click.ClickException(
            "--roles-only cannot be combined with --members-csv because CSV "
            "input only applies to member migration"
        )
    if csv_source_of_truth and not members_csv:
        raise click.ClickException("--csv-source-of-truth requires --members-csv")
    if csv_source_of_truth and config.migration.skip_existing:
        raise click.ClickException("--csv-source-of-truth cannot be combined with --skip-existing")
    if csv_source_of_truth and skip_workspace_members:
        raise click.ClickException(
            "--csv-source-of-truth cannot be combined with "
            "--skip-workspace-members because authoritative sync must reconcile "
            "workspace access"
        )
    if single_instance:
        if not members_csv:
            raise click.ClickException("--single-instance requires --members-csv")
        if map_workspaces or source_workspace or dest_workspace:
            raise click.ClickException(
                "--single-instance cannot be combined with workspace mapping flags"
            )
        _configure_single_instance(config)

    csv_member_rows = _load_members_csv(members_csv) if members_csv else None
    apply_all_csv_rows = bool(single_instance and csv_member_rows is not None)
    csv_has_workspace_rows = bool(
        csv_member_rows and any(row.get("workspace_id") for row in csv_member_rows)
    )
    if skip_workspace_members and csv_has_workspace_rows:
        raise click.ClickException(
            "--skip-workspace-members cannot be used when the CSV contains "
            "workspace_id values. Remove the flag to apply workspace access, "
            "or remove workspace rows from the CSV."
        )

    if not ensure_config(config):
        return
    if not single_instance and not _confirm_cloud_import(config):
        return

    orchestrator = MigrationOrchestrator(config, state_manager)

    if not orchestrator.test_connections():
        console.print("\n[red]Cannot proceed without valid connections[/red]")
        orchestrator.cleanup()
        return

    available_workspaces: list[dict] = []
    ws_result = None
    if single_instance:
        available_workspaces = _list_workspaces(orchestrator.dest_client)
        ws_pairs = [(None, None)]
    else:
        # Resolve workspace context (needed for phase 3)
        ws_result = _resolve_workspaces(
            orchestrator,
            source_workspace,
            dest_workspace,
            map_workspaces,
            non_interactive=config.migration.non_interactive,
            all_workspaces=byoc_migration,
        )
        if ws_result is _WS_ABORTED:
            ctx.exit(1)
            return
        if ws_result is _WS_CANCELLED:
            console.print("[yellow]Cancelled[/yellow]")
            orchestrator.cleanup()
            return
        ws_pairs = list(ws_result.workspace_mapping.items()) if ws_result else [(None, None)]

    # Clear workspace context for org-scoped phases 1-2
    orchestrator.clear_workspace_context()

    _ensure_migration_session(orchestrator, config)

    user_role_migrator = UserRoleMigrator(
        orchestrator.source_client,
        orchestrator.dest_client,
        orchestrator.state,
        config,
    )

    _run_preflight(orchestrator, config, ["users"])
    if csv_source_of_truth:
        try:
            user_role_migrator.require_destination_org_admin_for_authoritative_sync()
        except Exception as e:  # noqa: BLE001
            console.print(
                f"  [red]Failed to verify destination org-member management permissions: {e}[/red]"
            )
            orchestrator.cleanup()
            ctx.exit(1)

    # ── Phase 1: Role synchronisation ──
    console.print("\n[bold]Phase 1: Synchronising roles...[/bold]")

    custom_role_ids_to_sync: set[str] | None = set()
    if roles_only:
        try:
            custom_roles = user_role_migrator.get_source_custom_roles()
        except Exception as e:
            console.print(f"  [red]Failed to fetch roles: {e}[/red]")
            orchestrator.cleanup()
            return

        if custom_roles:
            role_items = [
                {
                    "id": role["id"],
                    "name": role.get("display_name", role.get("name", "")),
                    "description": role.get("description", ""),
                }
                for role in custom_roles
            ]
            selected_roles = _select_or_all(
                config,
                role_items,
                select_all=config.migration.non_interactive,
                title="Select Custom Roles to Sync",
                columns=[
                    {"key": "name", "title": "Role Name", "width": 40},
                    {"key": "description", "title": "Description", "width": 50},
                ],
            )
            custom_role_ids_to_sync = {role["id"] for role in selected_roles}
            if not custom_role_ids_to_sync:
                console.print("  [yellow]No custom roles selected[/yellow]")

    try:
        role_mapping = user_role_migrator.build_role_mapping(
            custom_role_ids=custom_role_ids_to_sync,
        )
        console.print(f"  [green]{len(role_mapping)} role(s) mapped[/green]")
    except Exception as e:
        console.print(f"  [red]Failed to build role mapping: {e}[/red]")
        orchestrator.cleanup()
        return

    if roles_only:
        console.print("\n[dim]--roles-only: skipping member migration[/dim]")
        orchestrator.cleanup()
        return

    default_org_role_id: str | None = None
    ws_only_emails: set[str] = set()
    org_admin_workspace_row_count = 0
    single_instance_plan: SingleInstanceUsersPlan | None = None

    if csv_member_rows is not None:
        source_roles = user_role_migrator.list_source_roles()
        csv_member_rows, default_org_role_id = _resolve_csv_role_names(
            csv_member_rows, source_roles
        )
        csv_member_rows, org_admin_workspace_row_count = _normalize_csv_role_scopes(csv_member_rows)
        org_emails: set[str] = set()
        ws_emails: set[str] = set()
        for row in csv_member_rows:
            (ws_emails if row.get("workspace_id") else org_emails).add(row["email"])
        ws_only_emails = ws_emails - org_emails

        if default_org_role_id is None:
            if ws_only_emails:
                if single_instance:
                    raise click.ClickException(
                        "Single-instance CSV sync requires an ORGANIZATION_USER "
                        "role when the CSV contains workspace-only users"
                    )
                console.print(
                    f"  [yellow]Warning: no ORGANIZATION_USER role found on source; "
                    f"{len(ws_only_emails)} workspace-only user(s) will not be "
                    f"invited to the org.[/yellow]"
                )

        if single_instance:
            single_instance_plan = _build_single_instance_users_plan(
                csv_member_rows,
                available_workspaces=available_workspaces,
                default_org_role_id=default_org_role_id,
                source_of_truth=csv_source_of_truth,
            )
            ws_pairs = [
                (workspace_id, workspace_id) for workspace_id in single_instance_plan.workspace_ids
            ]

        if org_admin_workspace_row_count:
            console.print(
                "  [cyan]Note:[/cyan] "
                f"{org_admin_workspace_row_count} workspace row(s) used "
                "Organization Admin and were treated as org-level admin access only."
            )

    if apply_all_csv_rows:
        _print_single_instance_users_summary(
            config,
            csv_rows=csv_member_rows,
            workspace_ids=[dst_ws for _, dst_ws in ws_pairs if dst_ws],
            csv_source_of_truth=csv_source_of_truth,
            skip_workspace_members=skip_workspace_members,
            operator_notes=single_instance_plan.operator_notes
            if single_instance_plan is not None
            else [],
        )
        confirm_prompt = (
            "Proceed with authoritative single-instance CSV sync? This will "
            "remove access that is not present in the CSV."
            if csv_source_of_truth
            else "Proceed with single-instance CSV apply? This will add or "
            "update access for every CSV row."
        )
        if not _confirm_action(
            config,
            confirm_prompt,
            default=True,
            non_interactive_value=True,
        ):
            console.print("[yellow]Cancelled[/yellow]")
            orchestrator.cleanup()
            return

    # ── Phase 2: Org member migration ──
    console.print("\n[bold]Phase 2: Migrating organisation members...[/bold]")

    if single_instance_plan is not None:
        all_members = single_instance_plan.org_members
    elif csv_member_rows is not None:
        all_members = _csv_rows_to_org_members(
            csv_member_rows,
            default_org_role_id=default_org_role_id,
            direct_workspace_invites=single_instance,
        )
    else:
        org_members = user_role_migrator.list_source_org_members()
        pending_members = user_role_migrator.list_source_pending_org_members()
        all_members = org_members + [{**p, "_pending": True} for p in pending_members]

    selected_members = []
    if not all_members:
        console.print("  [yellow]No org members found[/yellow]")
    else:
        if apply_all_csv_rows:
            selected_members = all_members
        else:
            selected_members = _select_or_all(
                config,
                all_members,
                select_all=config.migration.non_interactive,
                title="Select Organisation Members to Migrate",
                columns=_MEMBER_COLUMNS,
            )

        if selected_members:
            needed_role_ids = {
                role_id
                for member in selected_members
                for role_id in (
                    (member.get("role_id") or "").strip(),
                    (member.get("workspace_role_id") or "").strip(),
                )
                if role_id and role_id not in role_mapping
            }
            needed_union_role_ids = {
                role_id for role_id in needed_role_ids if is_workspace_role_union_id(role_id)
            }
            needed_regular_role_ids = needed_role_ids - needed_union_role_ids
            if needed_regular_role_ids:
                console.print(
                    f"  Syncing {len(needed_regular_role_ids)} additional role(s) needed by selected members..."
                )
                try:
                    role_mapping.update(
                        user_role_migrator.build_role_mapping(
                            custom_role_ids=needed_regular_role_ids,
                        )
                    )
                except Exception as e:
                    console.print(f"  [yellow]Warning: failed to sync some roles: {e}[/yellow]")
            if needed_union_role_ids:
                console.print(
                    f"  Creating {len(needed_union_role_ids)} managed workspace role union(s)..."
                )
                try:
                    role_mapping.update(
                        user_role_migrator.materialize_workspace_role_unions(
                            needed_union_role_ids,
                        )
                    )
                except Exception as e:
                    console.print(
                        f"  [yellow]Warning: failed to create workspace role union(s): {e}[/yellow]"
                    )

            migrated, skipped, failed = user_role_migrator.migrate_org_members(
                selected_members,
                remove_missing=csv_source_of_truth,
                remove_pending=csv_source_of_truth,
            )
            removal_note = ""
            if csv_source_of_truth:
                removal_note = (
                    f" [dim](includes {user_role_migrator._last_org_member_removals} removed)[/dim]"
                )
            console.print(
                f"  Org members: [green]{migrated} migrated[/green], "
                f"{skipped} skipped, [red]{failed} failed[/red]{removal_note}"
            )
        else:
            console.print("  [yellow]No members selected[/yellow]")

    # ── Phase 3: Workspace member migration ──
    if skip_workspace_members:
        console.print("\n[dim]--skip-workspace-members: skipping workspace member migration[/dim]")
    else:
        has_ws_pairs = any(s and d for s, d in ws_pairs)
        if has_ws_pairs:
            console.print("\n[bold]Phase 3: Migrating workspace members...[/bold]")

            try:
                user_role_migrator.ensure_dest_email_index(force=True)
            except Exception as e:
                console.print(
                    f"  [yellow]Warning: failed to refresh destination org identities: {e}[/yellow]"
                )

            for src_ws, dst_ws in ws_pairs:
                if not src_ws or not dst_ws:
                    continue
                orchestrator.set_workspace_context(src_ws, dst_ws)
                console.print(f"\n  [cyan]Workspace: {src_ws} -> {dst_ws}[/cyan]")

                if single_instance_plan is not None:
                    ws_members = single_instance_plan.workspace_members_by_id.get(src_ws, [])
                elif csv_member_rows is not None:
                    ws_members = _csv_rows_for_workspace(csv_member_rows, src_ws)
                else:
                    ws_members = user_role_migrator.list_source_workspace_members()
                if not ws_members and not csv_source_of_truth:
                    console.print("    [yellow]No workspace members found[/yellow]")
                    continue

                if apply_all_csv_rows:
                    selected_ws_members = ws_members
                else:
                    selected_ws_members = _select_or_all(
                        config,
                        ws_members,
                        select_all=config.migration.non_interactive,
                        title="Select Workspace Members to Migrate",
                        columns=_MEMBER_COLUMNS,
                    )

                if not selected_ws_members and not csv_source_of_truth:
                    console.print("    [yellow]No members selected[/yellow]")
                    continue

                needed_workspace_role_ids = {
                    role_id
                    for member in selected_ws_members
                    if (role_id := (member.get("role_id") or "").strip())
                    and role_id not in role_mapping
                }
                needed_workspace_union_role_ids = {
                    role_id
                    for role_id in needed_workspace_role_ids
                    if is_workspace_role_union_id(role_id)
                }
                needed_regular_workspace_role_ids = (
                    needed_workspace_role_ids - needed_workspace_union_role_ids
                )
                if needed_regular_workspace_role_ids:
                    console.print(
                        "    "
                        f"Syncing {len(needed_regular_workspace_role_ids)} additional role(s) needed by selected workspace members..."
                    )
                    try:
                        role_mapping.update(
                            user_role_migrator.build_role_mapping(
                                custom_role_ids=needed_regular_workspace_role_ids,
                            )
                        )
                    except Exception as e:
                        console.print(
                            "    [yellow]Warning: failed to sync some workspace "
                            f"roles: {e}[/yellow]"
                        )
                if needed_workspace_union_role_ids:
                    console.print(
                        "    "
                        f"Creating {len(needed_workspace_union_role_ids)} managed workspace role union(s)..."
                    )
                    try:
                        role_mapping.update(
                            user_role_migrator.materialize_workspace_role_unions(
                                needed_workspace_union_role_ids,
                            )
                        )
                    except Exception as e:
                        console.print(
                            "    [yellow]Warning: failed to create workspace role "
                            f"union(s): {e}[/yellow]"
                        )

                try:
                    m, s, f = user_role_migrator.migrate_workspace_members(
                        selected_members=selected_ws_members,
                        remove_missing=csv_source_of_truth,
                    )
                    removal_note = ""
                    if csv_source_of_truth:
                        removal_note = f" [dim](includes {user_role_migrator._last_workspace_member_removals} removed)[/dim]"
                    console.print(
                        f"    [green]{m} migrated[/green], {s} skipped, "
                        f"[red]{f} failed[/red]{removal_note}"
                    )
                except Exception as e:
                    console.print(f"    [red]Failed: {e}[/red]")

            orchestrator.clear_workspace_context()
        else:
            console.print(
                "\n[dim]No workspace pairs configured, skipping workspace member migration[/dim]"
            )

    _display_resolution_summary(orchestrator)
    _exit_for_remediation_if_needed(ctx, config, orchestrator)
    orchestrator.cleanup()


@cli.command()
@ssl_option
@click.option("--all", "select_all", is_flag=True, help="Migrate all prompts")
@click.option("--include-all-commits", is_flag=True, help="Include all commit history")
@workspace_options
@click.pass_context
def prompts(ctx, select_all, include_all_commits, source_workspace, dest_workspace, map_workspaces):
    """Migrate prompts with interactive selection."""
    config = ctx.obj["config"]
    state_manager = ctx.obj["state_manager"]

    display_banner()

    if not ensure_config(config):
        return
    if not _confirm_cloud_import(config):
        return

    orchestrator = MigrationOrchestrator(config, state_manager)

    console.print("Testing connections... ", end="")
    source_ok, dest_ok, source_error, dest_error = orchestrator.test_connections_detailed()
    if not source_ok:
        console.print("[red]✗ Source connection failed[/red]")
        orchestrator.cleanup()
        return
    if not dest_ok:
        console.print("[red]✗ Destination connection failed[/red]")
        orchestrator.cleanup()
        return
    console.print("[green]✓[/green]")

    # Resolve workspace context
    ws_result = _resolve_workspaces(
        orchestrator,
        source_workspace,
        dest_workspace,
        map_workspaces,
        non_interactive=config.migration.non_interactive,
    )
    if ws_result is _WS_ABORTED:
        ctx.exit(1)
        return
    if ws_result is _WS_CANCELLED:
        console.print("[yellow]Cancelled[/yellow]")
        orchestrator.cleanup()
        return

    ws_pairs = list(ws_result.workspace_mapping.items()) if ws_result else [(None, None)]

    # Create prompt migrator
    prompt_migrator = PromptMigrator(
        orchestrator.source_client, orchestrator.dest_client, None, config
    )

    for src_ws, dst_ws in ws_pairs:
        if src_ws and dst_ws:
            orchestrator.set_workspace_context(src_ws, dst_ws)
            console.print(f"\n[bold cyan]Workspace: {src_ws} -> {dst_ws}[/bold cyan]")

        _run_preflight(orchestrator, config, ["prompts"])

        # Check if prompts API is available on destination
        console.print("Checking prompts API availability... ", end="")
        api_available, error_msg = prompt_migrator.check_prompts_api_available()
        if not api_available:
            console.print("[red]✗[/red]")
            console.print(f"\n[red]Error:[/red] {error_msg}")
            console.print("\n[yellow]Possible reasons:[/yellow]")
            console.print("  • The destination instance may not have the prompts feature enabled")
            console.print("  • The instance may be running an older version of LangSmith")
            console.print("  • The nginx/proxy configuration may not route prompts endpoints")
            console.print("\n[dim]Please check with your LangSmith administrator.[/dim]")
            continue
        console.print("[green]✓[/green]")

        console.print("Fetching prompts... ", end="")
        prompts = prompt_migrator.list_prompts()

        if not prompts:
            console.print("[yellow]none found[/yellow]")
            continue

        console.print(f"found {len(prompts)}\n")

        # Warning about SDK-based prompt migration
        console.print("[yellow]Note:[/yellow] Prompt migration uses the LangSmith SDK.")
        console.print(
            "[dim]Some prompts (especially those created via API) may not be accessible via the SDK.[/dim]"
        )
        console.print(
            "[dim]If all prompts fail, they may need to be recreated manually in the destination.[/dim]\n"
        )

        selected_prompts = _select_or_all(
            config,
            prompts,
            select_all=select_all,
            title="Select Prompts to Migrate",
            columns=[
                {"key": "repo_handle", "title": "Handle", "width": 40},
                {"key": "description", "title": "Description", "width": 50},
                {"key": "num_commits", "title": "Commits", "width": 10},
                {"key": "is_public", "title": "Public", "width": 8},
            ],
        )

        if not selected_prompts:
            console.print("[yellow]No prompts selected[/yellow]")
            continue

        console.print(f"\nSelected {len(selected_prompts)} prompt(s)")

        if config.migration.dry_run:
            console.print("[dim]Mode: Dry Run (no changes)[/dim]")

        if include_all_commits:
            console.print("[dim]Including all commit history[/dim]")

        if not _confirm_action(config, "\nProceed?", default=True, non_interactive_value=True):
            console.print("[yellow]Cancelled[/yellow]")
            continue

        _ensure_migration_session(orchestrator, config)
        prompt_migrator.state = orchestrator.state

        success_count = 0
        has_405_error = False
        failed_items = []

        with Progress(console=console) as progress:
            task = progress.add_task("Migrating prompts...", total=len(selected_prompts))
            for prompt in selected_prompts:
                try:
                    result = prompt_migrator.migrate_prompt(
                        prompt["repo_handle"], include_all_commits=include_all_commits
                    )
                    if result:
                        success_count += 1
                    else:
                        failed_items.append((prompt["repo_handle"], "migration returned None"))
                except Exception as e:
                    error_msg = str(e)
                    if "405" in error_msg or "Not Allowed" in error_msg:
                        has_405_error = True
                    failed_items.append((prompt["repo_handle"], error_msg))
                progress.advance(task)

        console.print(f"Prompts: {success_count} migrated, {len(failed_items)} failed")
        if failed_items and config.migration.verbose:
            for name, err in failed_items:
                console.print(f"  [red]✗[/red] {name}: {err}")
        if failed_items and has_405_error:
            console.print("\n[yellow]⚠ Some failures were due to 405 Not Allowed errors[/yellow]")
            console.print(
                "[dim]This indicates the destination instance does not support prompt write operations.[/dim]"
            )
            console.print("[dim]Possible solutions:[/dim]")
            console.print("[dim]  • Enable the prompts feature on your LangSmith instance[/dim]")
            console.print(
                "[dim]  • Check nginx/proxy configuration for /api/v1/repos/* endpoints[/dim]"
            )
            console.print("[dim]  • Contact your LangSmith administrator[/dim]")

    if ws_result:
        orchestrator.clear_workspace_context()

    _display_resolution_summary(orchestrator)
    _exit_for_remediation_if_needed(ctx, config, orchestrator)
    orchestrator.cleanup()


@cli.command()
@ssl_option
@click.option("--source", is_flag=True, help="List projects from source instance")
@click.option("--dest", is_flag=True, help="List projects from destination instance")
@click.pass_context
def list_projects(ctx, source, dest):
    """List projects with their IDs to help create project mappings."""
    config = ctx.obj["config"]

    if not source and not dest:
        console.print("[yellow]Specify --source or --dest to list projects[/yellow]")
        return

    if not ensure_config(config):
        return

    orchestrator = MigrationOrchestrator(config, ctx.obj["state_manager"])

    from rich.table import Table

    if source:
        console.print("\n[bold]Source Projects:[/bold]")
        try:
            table = Table(show_header=True)
            table.add_column("Name", style="cyan", width=50)
            table.add_column("ID", style="dim", width=36)

            for project in orchestrator.source_client.get_paginated("/sessions", page_size=100):
                if isinstance(project, dict):
                    table.add_row(project.get("name", "unnamed"), project.get("id", ""))

            console.print(table)
        except Exception as e:
            console.print(f"[red]Failed to list source projects: {e}[/red]")

    if dest:
        console.print("\n[bold]Destination Projects:[/bold]")
        try:
            table = Table(show_header=True)
            table.add_column("Name", style="cyan", width=50)
            table.add_column("ID", style="dim", width=36)

            for project in orchestrator.dest_client.get_paginated("/sessions", page_size=100):
                if isinstance(project, dict):
                    table.add_row(project.get("name", "unnamed"), project.get("id", ""))

            console.print(table)
        except Exception as e:
            console.print(f"[red]Failed to list destination projects: {e}[/red]")

    orchestrator.cleanup()


@cli.command(name="list_workspaces")
@ssl_option
@click.option("--source", is_flag=True, help="List workspaces from source instance")
@click.option("--dest", is_flag=True, help="List workspaces from destination instance")
@click.pass_context
def list_workspaces_cmd(ctx, source, dest):
    """List workspaces accessible to the configured API keys."""
    config = ctx.obj["config"]

    if not source and not dest:
        console.print("[yellow]Specify --source or --dest to list workspaces[/yellow]")
        return

    if not ensure_config(config):
        return

    orchestrator = MigrationOrchestrator(config, ctx.obj["state_manager"])

    if source:
        workspaces = _list_workspaces(orchestrator.source_client)
        display_workspaces(console, workspaces, "Source")

    if dest:
        workspaces = _list_workspaces(orchestrator.dest_client)
        display_workspaces(console, workspaces, "Destination")

    orchestrator.cleanup()


@cli.command(name="export-users")
@ssl_option
@click.option("--source", is_flag=True, help="Export users from the source instance (default)")
@click.option("--dest", is_flag=True, help="Export users from the destination instance")
@click.option(
    "--output",
    "-o",
    "output_path",
    type=click.Path(dir_okay=False, path_type=str),
    default="users.csv",
    show_default=True,
    help="Path of the members CSV file to write",
)
@click.option(
    "--workspace",
    "workspace_ids",
    multiple=True,
    help="Restrict workspace membership export to these workspace IDs (repeatable)",
)
@click.option(
    "--org-only",
    is_flag=True,
    help="Export only org-level memberships and skip workspace memberships",
)
@click.pass_context
def export_users(ctx, source, dest, output_path, workspace_ids, org_only):
    """Export active org and workspace members to a members CSV.

    The CSV uses the same columns the ``users --members-csv`` import expects
    (``email``, ``langsmith_role``, ``workspace_id``, ``workspace_name``), so
    an export from one instance can be imported into another. Only accepted
    memberships are exported; pending invites are excluded.
    """
    config = ctx.obj["config"]

    if source and dest:
        raise click.ClickException("Use only one of --source or --dest")
    if org_only and workspace_ids:
        raise click.ClickException("--org-only cannot be combined with --workspace")

    if not ensure_config(config):
        return

    orchestrator = MigrationOrchestrator(config, ctx.obj["state_manager"])
    client = orchestrator.dest_client if dest else orchestrator.source_client
    side = "destination" if dest else "source"

    try:
        roles = client.get("/orgs/current/roles")
        role_labels = _role_export_labels(roles if isinstance(roles, list) else [])

        if org_only:
            workspaces: list[dict] = []
        else:
            workspaces = _list_workspaces(client)
            if workspace_ids:
                requested = {ws_id.strip() for ws_id in workspace_ids if ws_id.strip()}
                workspaces_by_id = {str(ws.get("id") or ""): ws for ws in workspaces}
                # Unknown IDs are still exported: workspace discovery can miss
                # workspaces the API key only has membership-level access to.
                workspaces = [
                    workspaces_by_id.get(ws_id, {"id": ws_id}) for ws_id in sorted(requested)
                ]

        rows, unresolved = _collect_users_export_rows(client, role_labels, workspaces)
    finally:
        orchestrator.cleanup()

    rows.sort(
        key=lambda row: (
            bool(row["workspace_id"]),
            row["workspace_name"].lower(),
            row["workspace_id"],
            row["email"],
        )
    )
    _write_members_csv(output_path, rows)

    org_row_count = sum(1 for row in rows if not row["workspace_id"])
    console.print(
        f"[green]Exported {org_row_count} org member(s) and "
        f"{len(rows) - org_row_count} workspace membership(s) "
        f"from {side} to {output_path}[/green]"
    )
    if unresolved:
        console.print(
            "[yellow]Some members have roles that could not be mapped to a CSV "
            "role label; fill in langsmith_role for these rows before importing:[/yellow]"
        )
        for description in unresolved:
            console.print(f"  [yellow]- {description}[/yellow]")


@cli.command()
@ssl_option
@click.option("--all", "select_all", is_flag=True, help="Migrate all rules")
@click.option(
    "--strip-projects", is_flag=True, help="Strip project associations and create as global rules"
)
@click.option(
    "--project-mapping",
    type=str,
    help='JSON string or file path with project ID mapping (e.g., \'{"old-id": "new-id"}\')',
)
@click.option(
    "--create-enabled",
    is_flag=True,
    help="Create rules as enabled (default is disabled to bypass API key/secrets validation)",
)
@click.option(
    "--map-projects",
    is_flag=True,
    help="Launch interactive TUI to map source projects to destination projects",
)
@workspace_options
@click.pass_context
def rules(
    ctx,
    select_all,
    strip_projects,
    project_mapping,
    create_enabled,
    map_projects,
    source_workspace,
    dest_workspace,
    map_workspaces,
):
    """Migrate project rules (automation rules)."""
    config = ctx.obj["config"]
    state_manager = ctx.obj["state_manager"]

    display_banner()

    if not ensure_config(config):
        return
    if not _confirm_cloud_import(config):
        return

    orchestrator = MigrationOrchestrator(config, state_manager)

    console.print("Testing connections... ", end="")
    source_ok, dest_ok, source_error, dest_error = orchestrator.test_connections_detailed()
    if not source_ok:
        console.print("[red]✗ Source connection failed[/red]")
        orchestrator.cleanup()
        return
    if not dest_ok:
        console.print("[red]✗ Destination connection failed[/red]")
        orchestrator.cleanup()
        return
    console.print("[green]✓[/green]")

    # Resolve workspace context
    ws_result = _resolve_workspaces(
        orchestrator,
        source_workspace,
        dest_workspace,
        map_workspaces,
        non_interactive=config.migration.non_interactive,
    )
    if ws_result is _WS_ABORTED:
        ctx.exit(1)
        return
    if ws_result is _WS_CANCELLED:
        console.print("[yellow]Cancelled[/yellow]")
        orchestrator.cleanup()
        return

    ws_pairs = list(ws_result.workspace_mapping.items()) if ws_result else [(None, None)]

    # --map-projects and --project-mapping are mutually exclusive
    if map_projects and project_mapping:
        console.print(
            "[red]Error: --map-projects and --project-mapping are mutually exclusive[/red]"
        )
        orchestrator.cleanup()
        return

    # Parse custom project mapping once (outside loop, not workspace-scoped)
    custom_mapping = _load_project_mapping_arg(project_mapping)
    if custom_mapping is _PROJECT_MAPPING_ERROR:
        orchestrator.cleanup()
        return

    for src_ws, dst_ws in ws_pairs:
        if src_ws and dst_ws:
            orchestrator.set_workspace_context(src_ws, dst_ws)
            console.print(f"\n[bold cyan]Workspace: {src_ws} -> {dst_ws}[/bold cyan]")

        _run_preflight(orchestrator, config, ["rules", "prompts"])

        rules_migrator = RulesMigrator(
            orchestrator.source_client, orchestrator.dest_client, None, config
        )

        ws_project_id_map = None
        # Apply headless project mapping (no TUI) when provided via --project-mapping.
        # Explicit CLI mappings take precedence over workspace/TUI mappings.
        if custom_mapping is not None:
            rules_migrator._project_id_map = dict(custom_mapping)
        else:
            ws_project_id_map = _workspace_scoped_project_id_map(orchestrator, ws_result, src_ws)
            if ws_project_id_map:
                rules_migrator._project_id_map = ws_project_id_map

        # Launch interactive TUI project mapper (inside loop for workspace-scoped projects)
        if map_projects and not ws_project_id_map:
            console.print("Fetching projects from both instances... ", end="")
            source_projects = _list_projects(orchestrator.source_client)
            dest_projects = _list_projects(orchestrator.dest_client)
            console.print(
                f"[green]✓[/green] ({len(source_projects)} source, {len(dest_projects)} destination)"
            )

            name_mapping = build_project_mapping_tui(source_projects, dest_projects)
            if name_mapping is None:
                console.print("[yellow]Cancelled[/yellow]")
                continue

            id_map = _name_mapping_to_id_mapping(
                name_mapping,
                source_projects,
                dest_projects,
                source_workspace_id=src_ws,
                dest_workspace_id=dst_ws,
            )
            rules_migrator._project_id_map = id_map
            console.print(f"Using interactive project mapping with {len(id_map)} project(s)")

        console.print("Fetching rules... ", end="")
        rules = rules_migrator.list_rules()

        if not rules:
            console.print("[yellow]none found[/yellow]")
            console.print("\n[yellow]No rules were found on the source instance.[/yellow]")
            console.print("\n[dim]Possible reasons:[/dim]")
            console.print("[dim]  • No rules have been created yet[/dim]")
            console.print("[dim]  • Rules feature is not available on this instance[/dim]")
            console.print("[dim]  • Rules are project-specific (try with a specific project)[/dim]")
            console.print("[dim]  • Rules API uses a different endpoint than expected[/dim]")
            console.print(
                "\n[dim]Tip: Run with -v (verbose) flag to see which endpoints were checked[/dim]"
            )
            continue

        console.print(f"found {len(rules)}\n")

        # Analyze rules for project/dataset associations
        project_specific = [r for r in rules if r.get("session_id")]
        project_only = [r for r in rules if r.get("session_id") and not r.get("dataset_id")]

        if project_specific and not strip_projects:
            console.print(
                f"[yellow]Warning: {len(project_specific)} rule(s) are project-specific[/yellow]"
            )
            console.print(
                "[dim]These rules reference projects that may not exist in the destination.[/dim]"
            )
            if project_only:
                console.print(
                    f"[dim]Note: {len(project_only)} rule(s) have no dataset_id and cannot be migrated without projects.[/dim]"
                )
            console.print("[dim]Options:[/dim]")
            console.print("[dim]  • Migrate projects first, then migrate rules[/dim]")
            console.print("[dim]  • Rules with dataset_id can be migrated without projects[/dim]\n")

        # Enrich rules with association info for display
        rules_for_display = []
        for rule in rules:
            rule_copy = rule.copy()
            if rule.get("session_id") and rule.get("dataset_id"):
                rule_copy["association"] = "Project+Dataset"
            elif rule.get("session_id"):
                rule_copy["association"] = "Project"
            elif rule.get("dataset_id"):
                rule_copy["association"] = "Dataset"
            else:
                rule_copy["association"] = "None"

            if not rule_copy.get("name") and rule_copy.get("display_name"):
                rule_copy["name"] = rule_copy["display_name"]

            rules_for_display.append(rule_copy)

        if select_all or config.migration.non_interactive:
            selected_rules = rules
        else:
            selected_rules = _select_or_all(
                config,
                rules_for_display,
                select_all=False,
                title="Select Rules to Migrate",
                columns=[
                    {"key": "name", "title": "Name", "width": 30},
                    {"key": "rule_type", "title": "Type", "width": 25},
                    {"key": "association", "title": "Association", "width": 15},
                    {"key": "enabled", "title": "Enabled", "width": 10},
                ],
            )

        if not selected_rules:
            console.print("[yellow]No rules selected[/yellow]")
            continue

        console.print(f"\nSelected {len(selected_rules)} rule(s)")

        if config.migration.dry_run:
            console.print("[dim]Mode: Dry Run (no changes)[/dim]")

        if strip_projects:
            console.print(
                "[dim]Mode: Stripping project associations (creating as global rules)[/dim]"
            )

        if not _confirm_action(config, "\nProceed?", default=True, non_interactive_value=True):
            console.print("[yellow]Cancelled[/yellow]")
            continue

        _ensure_migration_session(orchestrator, config)
        rules_migrator.state = orchestrator.state

        success_count = 0
        failed_items = []
        skipped_items = []

        with Progress(console=console) as progress:
            task = progress.add_task("Migrating rules...", total=len(selected_rules))
            for rule in selected_rules:
                rule_name = rule.get("display_name") or rule.get("name", "unnamed")
                item_id = _ensure_state_item(
                    orchestrator,
                    config,
                    "rule",
                    rule.get("id", rule_name),
                    rule_name,
                    metadata={
                        "rule": rule,
                        "strip_projects": strip_projects,
                        "create_disabled": not create_enabled,
                        "project_id_map": dict(rules_migrator._project_id_map or {}),
                    },
                )
                try:
                    _mark_state_item_started(orchestrator, item_id)
                    has_project = bool(rule.get("session_id"))
                    has_dataset = bool(rule.get("dataset_id"))
                    has_evaluators = bool(
                        rule.get("evaluators") or rule.get("evaluator_prompt_handle")
                    )

                    create_disabled = not create_enabled
                    result = rules_migrator.create_rule(
                        rule,
                        strip_project_reference=strip_projects,
                        create_disabled=create_disabled,
                    )
                    if result:
                        success_count += 1
                        _mark_state_item_completed(orchestrator, item_id, destination_id=result)
                    else:
                        if not has_dataset and not has_project:
                            skipped_items.append((rule_name, "no dataset or project"))
                            _mark_state_item_failed(orchestrator, item_id, "no dataset or project")
                        elif has_project and not has_dataset:
                            skipped_items.append((rule_name, "project not found in destination"))
                            _mark_state_item_failed(
                                orchestrator, item_id, "project not found in destination"
                            )
                        elif has_evaluators:
                            failed_items.append((rule_name, "check prompts exist on destination"))
                            _mark_state_item_failed(
                                orchestrator, item_id, "check prompts exist on destination"
                            )
                        else:
                            failed_items.append((rule_name, "see verbose logs"))
                            _mark_state_item_failed(orchestrator, item_id, "see verbose logs")
                except Exception as e:
                    failed_items.append((rule_name, str(e)))
                    _mark_state_item_failed(orchestrator, item_id, e)
                progress.advance(task)

        console.print(
            f"Rules: {success_count} migrated, {len(skipped_items)} skipped, {len(failed_items)} failed"
        )
        if (failed_items or skipped_items) and config.migration.verbose:
            for name, err in skipped_items:
                console.print(f"  [yellow]⊘[/yellow] {name}: {err}")
            for name, err in failed_items:
                console.print(f"  [red]✗[/red] {name}: {err}")

        # Show helpful message about disabled rules
        if success_count > 0 and not create_enabled:
            console.print(
                "\n[cyan]Note:[/cyan] Rules were created as [yellow]disabled[/yellow] to bypass secrets validation."
            )
            console.print("  To enable rules:")
            console.print(
                "  1. Configure required secrets (e.g., OPENAI_API_KEY) in destination workspace settings"
            )
            console.print("  2. Enable each rule in the LangSmith UI or use --create-enabled flag")

    if ws_result:
        orchestrator.clear_workspace_context()

    _display_resolution_summary(orchestrator)
    _exit_for_remediation_if_needed(ctx, config, orchestrator)
    orchestrator.cleanup()


@cli.command()
@ssl_option
@click.option("--all", "select_all", is_flag=True, help="Migrate all issues")
@click.option(
    "--session",
    help="Migrate Engine issues for a specific tracing project/session (by name or ID)",
)
@click.option(
    "--skip-agents",
    is_flag=True,
    help="Skip issues-agent (per-project engine config) migration",
)
@click.option(
    "--skip-issues",
    "skip_detected_issues",
    is_flag=True,
    help="Skip detected issue migration (only migrate issues-agent configs)",
)
@click.option(
    "--project-mapping",
    type=str,
    help='JSON string or file path with project ID mapping (e.g., \'{"old-id": "new-id"}\')',
)
@click.option(
    "--map-projects",
    is_flag=True,
    help="Launch interactive TUI to map source projects to destination projects",
)
@workspace_options
@click.pass_context
def issues(
    ctx,
    select_all,
    session,
    skip_agents,
    skip_detected_issues,
    project_mapping,
    map_projects,
    source_workspace,
    dest_workspace,
    map_workspaces,
):
    """Migrate LangSmith Engine issues and per-project issues-agent configs.

    Detected issues are migrated as metadata only. Linked runs and trace
    deep-links are NOT migrated (trace data is not portable across instances),
    so run Engine on the destination to re-detect run links.
    """
    config = ctx.obj["config"]
    state_manager = ctx.obj["state_manager"]

    display_banner()

    if not ensure_config(config):
        return
    if not _confirm_cloud_import(config):
        return

    orchestrator = MigrationOrchestrator(config, state_manager)

    console.print("Testing connections... ", end="")
    source_ok, dest_ok, source_error, dest_error = orchestrator.test_connections_detailed()
    if not source_ok:
        console.print("[red]✗ Source connection failed[/red]")
        orchestrator.cleanup()
        return
    if not dest_ok:
        console.print("[red]✗ Destination connection failed[/red]")
        orchestrator.cleanup()
        return
    console.print("[green]✓[/green]")

    if skip_agents and skip_detected_issues:
        console.print("[yellow]Both --skip-agents and --skip-issues set; nothing to do[/yellow]")
        orchestrator.cleanup()
        return

    # Resolve workspace context
    ws_result = _resolve_workspaces(
        orchestrator,
        source_workspace,
        dest_workspace,
        map_workspaces,
        non_interactive=config.migration.non_interactive,
    )
    if ws_result is _WS_ABORTED:
        ctx.exit(1)
        return
    if ws_result is _WS_CANCELLED:
        console.print("[yellow]Cancelled[/yellow]")
        orchestrator.cleanup()
        return

    ws_pairs = list(ws_result.workspace_mapping.items()) if ws_result else [(None, None)]

    # --map-projects and --project-mapping are mutually exclusive
    if map_projects and project_mapping:
        console.print(
            "[red]Error: --map-projects and --project-mapping are mutually exclusive[/red]"
        )
        orchestrator.cleanup()
        return

    # Parse custom project mapping once (outside loop, not workspace-scoped)
    custom_mapping = _load_project_mapping_arg(project_mapping)
    if custom_mapping is _PROJECT_MAPPING_ERROR:
        orchestrator.cleanup()
        return

    # Call out the trace-link limitation up front.
    console.print(
        "\n[yellow]Note:[/yellow] Detected issues are migrated as metadata only. "
        "Linked runs and trace deep-links are [bold]not[/bold] migrated because trace "
        "data is not portable across instances."
    )
    console.print(
        "[dim]Run Engine on the destination to re-detect run links. Tip: migrate "
        "datasets/projects first so issues map onto existing projects.[/dim]\n"
    )

    for src_ws, dst_ws in ws_pairs:
        if src_ws and dst_ws:
            orchestrator.set_workspace_context(src_ws, dst_ws)
            console.print(f"\n[bold cyan]Workspace: {src_ws} -> {dst_ws}[/bold cyan]")

        _run_preflight(orchestrator, config, ["issues"])

        issue_migrator = IssueMigrator(
            orchestrator.source_client, orchestrator.dest_client, None, config
        )

        # Resolve project ID mapping (mirrors the `rules` command).
        if custom_mapping is not None:
            issue_migrator._project_id_map = dict(custom_mapping)
        else:
            ws_project_id_map = _workspace_scoped_project_id_map(orchestrator, ws_result, src_ws)
            if ws_project_id_map:
                issue_migrator._project_id_map = ws_project_id_map

        # --session already pins the single project, so the project-mapping TUI
        # would be a redundant one-row prompt; skip it in that case.
        if map_projects and not session and issue_migrator._project_id_map is None:
            console.print("Fetching projects from both instances... ", end="")
            source_projects = _list_projects(orchestrator.source_client)
            dest_projects = _list_projects(orchestrator.dest_client)
            console.print(
                f"[green]✓[/green] ({len(source_projects)} source, {len(dest_projects)} destination)"
            )
            name_mapping = build_project_mapping_tui(source_projects, dest_projects)
            if name_mapping is None:
                console.print("[yellow]Cancelled[/yellow]")
                continue
            id_map = _name_mapping_to_id_mapping(
                name_mapping,
                source_projects,
                dest_projects,
                source_workspace_id=src_ws,
                dest_workspace_id=dst_ws,
            )
            issue_migrator._project_id_map = id_map
            console.print(f"Using interactive project mapping with {len(id_map)} project(s)")

        _ensure_migration_session(orchestrator, config)
        issue_migrator.state = orchestrator.state

        # Resolve --session (name or ID) to a source session ID to scope the
        # migration to a single tracing project.
        target_session_id = None
        if session:
            source_projects = _list_projects(orchestrator.source_client)
            match = next(
                (
                    p
                    for p in source_projects
                    if p.get("id") == session or p.get("name") == session
                ),
                None,
            )
            if not match:
                console.print(f"[red]Project not found in source workspace: {session}[/red]")
                console.print("[yellow]Available projects:[/yellow]")
                for p in source_projects[:10]:
                    console.print(f"  - {p.get('name', 'unnamed')} ({p.get('id', 'no-id')})")
                if len(source_projects) > 10:
                    console.print(f"  ... and {len(source_projects) - 10} more")
                continue
            target_session_id = match["id"]
            console.print(
                f"[dim]Scoped to project '{match.get('name')}' ({target_session_id})[/dim]"
            )

        # Fetch the Engine data FIRST. Projects are created LATER, only for the
        # items the user actually selects -- never for the whole fetched set.
        agents = []
        if not skip_agents:
            console.print("Fetching issues-agent configs... ", end="")
            agents = issue_migrator.list_issue_agents(target_session_id)
            console.print(f"found {len(agents)}" if agents else "[yellow]none found[/yellow]")

        detected = []
        if not skip_detected_issues:
            console.print("Fetching detected issues... ", end="")
            detected = issue_migrator.list_issues(target_session_id)
            console.print(f"found {len(detected)}" if detected else "[yellow]none found[/yellow]")

        # --- Select first (before any project is created) ---
        # An interactive selection of agent configs also scopes which projects'
        # detected issues are migrated, so "select one project" migrates only
        # that project's issues (not every project's).
        selected_agents = []
        selected_project_ids: Optional[set] = None
        if not skip_agents and agents:
            if select_all or config.migration.non_interactive:
                selected_agents = agents
            else:
                selected_agents = _select_or_all(
                    config,
                    agents,
                    select_all=False,
                    title="Select Issues-Agent Configs to Migrate",
                    columns=[
                        {"key": "session_name", "title": "Project", "width": 30},
                        {"key": "issue_count", "title": "Issues", "width": 10},
                        {"key": "cron_enabled", "title": "Scheduled", "width": 12},
                    ],
                )
                # Scope issues to the projects the user chose.
                selected_project_ids = {
                    a.get("session_id") for a in selected_agents if a.get("session_id")
                }

        if selected_project_ids is not None:
            detected = [
                i for i in detected if i.get("session_id") in selected_project_ids
            ]

        selected_issues = []
        if not skip_detected_issues and detected:
            if select_all or config.migration.non_interactive:
                selected_issues = detected
            else:
                selected_issues = _select_or_all(
                    config,
                    detected,
                    select_all=False,
                    title="Select Issues to Migrate",
                    columns=[
                        {"key": "name", "title": "Name", "width": 40},
                        {"key": "severity", "title": "Severity", "width": 10},
                        {"key": "status", "title": "Status", "width": 12},
                    ],
                )

        # --- Map/create only the projects referenced by the SELECTED items ---
        # (never the whole fetched set). An explicit --project-mapping /
        # --map-projects already populated the map above; this fills in any
        # selected sessions it does not cover.
        referenced_session_ids = {
            a.get("session_id") for a in selected_agents if a.get("session_id")
        } | {i.get("session_id") for i in selected_issues if i.get("session_id")}
        if referenced_session_ids:
            issue_migrator.map_projects_for_sessions(
                referenced_session_ids, create_missing=True
            )

        # --- Migrate issues-agent configs ---
        if selected_agents:
            if _confirm_action(
                config, "\nProceed with issues-agent configs?", default=True, non_interactive_value=True
            ):
                a_success, a_failed, a_skipped = _migrate_issue_agents(
                    orchestrator, config, issue_migrator, selected_agents
                )
                console.print(
                    f"Issues-agent configs: {a_success} migrated, "
                    f"{len(a_skipped)} skipped, {len(a_failed)} failed"
                )
                _report_issue_items(config, a_skipped, a_failed)

        # --- Migrate detected issues ---
        if selected_issues:
            if _confirm_action(
                config, "\nProceed with detected issues?", default=True, non_interactive_value=True
            ):
                i_success, i_failed, i_skipped = _migrate_detected_issues(
                    orchestrator, config, issue_migrator, selected_issues
                )
                console.print(
                    f"Detected issues: {i_success} migrated, "
                    f"{len(i_skipped)} skipped, {len(i_failed)} failed"
                )
                _report_issue_items(config, i_skipped, i_failed)

    if ws_result:
        orchestrator.clear_workspace_context()

    _display_resolution_summary(orchestrator)
    _exit_for_remediation_if_needed(ctx, config, orchestrator)
    orchestrator.cleanup()


@cli.command()
@ssl_option
@click.option("--skip-users", is_flag=True, help="Skip user and role migration")
@click.option("--skip-datasets", is_flag=True, help="Skip dataset migration")
@click.option("--skip-experiments", is_flag=True, help="Skip experiment migration")
@click.option("--skip-prompts", is_flag=True, help="Skip prompt migration")
@click.option("--skip-queues", is_flag=True, help="Skip annotation queue migration")
@click.option("--skip-rules", is_flag=True, help="Skip rules migration")
@click.option("--skip-charts", is_flag=True, help="Skip chart migration")
@click.option("--skip-model-pricing", is_flag=True, help="Skip custom model pricing migration")
@click.option("--skip-issues", is_flag=True, help="Skip LangSmith Engine issue migration")
@click.option("--skip-fleet", is_flag=True, help="Skip Fleet resource migration")
@click.option("--skip-contexts", is_flag=True, help="Skip Context Hub (agents & skills) migration")
@click.option("--include-all-commits", is_flag=True, help="Include all prompt commit history")
@click.option("--strip-projects", is_flag=True, help="Strip project associations from rules")
@click.option(
    "--map-projects",
    is_flag=True,
    help="Launch interactive TUI to map source projects to destination projects",
)
@click.option(
    "--project-mapping",
    type=str,
    help=(
        "JSON string or file path with source->destination project ID mapping "
        '(e.g., \'{"<source-project-id>": "<dest-project-id>"}\'). Runs project '
        "mapping headlessly with no TUI. Mutually exclusive with --map-projects."
    ),
)
@click.option(
    "--rules-create-enabled",
    "rules_create_enabled",
    flag_value=True,
    default=None,
    help="Create migrated rules as enabled (default: disabled). If omitted, migrate-all asks interactively (default: No)",
)
@workspace_options
@click.pass_context
def migrate_all(
    ctx,
    skip_users,
    skip_datasets,
    skip_experiments,
    skip_prompts,
    skip_queues,
    skip_rules,
    skip_charts,
    skip_model_pricing,
    skip_issues,
    skip_fleet,
    skip_contexts,
    include_all_commits,
    strip_projects,
    map_projects,
    project_mapping,
    rules_create_enabled,
    source_workspace,
    dest_workspace,
    map_workspaces,
):
    """Migrate all resources interactively."""
    config = ctx.obj["config"]
    state_manager = ctx.obj["state_manager"]

    display_banner()

    if not ensure_config(config):
        return
    if not _confirm_cloud_import(config):
        return

    orchestrator = MigrationOrchestrator(config, state_manager)

    # Test connections first
    console.print("Testing connections... ", end="")
    source_ok, dest_ok, source_error, dest_error = orchestrator.test_connections_detailed()
    if not source_ok:
        console.print("[red]✗ Source connection failed[/red]")
        orchestrator.cleanup()
        return
    if not dest_ok:
        console.print("[red]✗ Destination connection failed[/red]")
        orchestrator.cleanup()
        return
    console.print("[green]✓[/green]\n")

    # Resolve workspace context (runs before asset discovery)
    ws_result = _resolve_workspaces(
        orchestrator,
        source_workspace,
        dest_workspace,
        map_workspaces,
        non_interactive=config.migration.non_interactive,
    )
    if ws_result is _WS_ABORTED:
        ctx.exit(1)
        return
    if ws_result is _WS_CANCELLED:
        console.print("[yellow]Cancelled[/yellow]")
        orchestrator.cleanup()
        return

    # --map-projects (TUI) and --project-mapping (headless JSON) are mutually exclusive
    if map_projects and project_mapping:
        console.print(
            "[red]Error: --map-projects and --project-mapping are mutually exclusive[/red]"
        )
        orchestrator.cleanup()
        return

    # Parse headless project mapping once (shared across all workspace pairs)
    custom_project_mapping = _load_project_mapping_arg(project_mapping)
    if custom_project_mapping is _PROJECT_MAPPING_ERROR:
        orchestrator.cleanup()
        return

    console.print("[bold cyan]LangSmith Data Migration Wizard[/bold cyan]\n")
    console.print("This wizard will guide you through migrating all your data.\n")

    # Step 0: Users & Roles (org-scoped, runs once before workspace loop)
    if not skip_users:
        console.print("[bold]Step 0: Users & Roles[/bold]")

        # Clear workspace context for org-scoped phases
        orchestrator.clear_workspace_context()
        _ensure_migration_session(orchestrator, config)

        user_role_migrator = UserRoleMigrator(
            orchestrator.source_client,
            orchestrator.dest_client,
            orchestrator.state,
            config,
        )

        # Phase 1: Roles
        console.print("  Synchronising roles... ", end="")
        try:
            role_mapping = user_role_migrator.build_role_mapping()
            console.print(f"[green]{len(role_mapping)} mapped[/green]")
        except Exception as e:
            console.print(f"[red]failed: {e}[/red]")
            role_mapping = {}

        # Phase 2: Org members
        if role_mapping:
            org_members = user_role_migrator.list_source_org_members()
            if org_members:
                if _confirm_action(
                    config,
                    f"Migrate {len(org_members)} org member(s)?",
                    default=True,
                    non_interactive_value=True,
                ):
                    migrated, skipped, failed = user_role_migrator.migrate_org_members(org_members)
                    console.print(
                        f"  Org members: [green]{migrated} migrated[/green], "
                        f"{skipped} skipped, [red]{failed} failed[/red]"
                    )
                else:
                    console.print("  [yellow]Skipped org members[/yellow]")
            else:
                console.print("  [yellow]No org members found[/yellow]")

        console.print()
    else:
        console.print("[dim]Skipping users (--skip-users)[/dim]\n")

    # If multi-workspace, iterate per pair; otherwise run once
    ws_pairs = list(ws_result.workspace_mapping.items()) if ws_result else [(None, None)]

    for ws_idx, (src_ws, dst_ws) in enumerate(ws_pairs):
        if src_ws and dst_ws:
            orchestrator.set_workspace_context(src_ws, dst_ws)
            console.print(
                f"\n[bold cyan]━━━ Workspace {ws_idx + 1}/{len(ws_pairs)}: {src_ws} -> {dst_ws} ━━━[/bold cyan]\n"
            )

        preflight_resources = []
        if not skip_datasets:
            preflight_resources.append("datasets")
            if not skip_experiments:
                preflight_resources.append("experiments")
        if not skip_prompts:
            preflight_resources.append("prompts")
        if not skip_queues:
            preflight_resources.append("queues")
        if not skip_rules:
            preflight_resources.append("rules")
        if not skip_charts:
            preflight_resources.append("charts")
        _run_preflight(orchestrator, config, preflight_resources)

        # Use per-workspace project mapping from the TUI if available
        ws_project_mapping = None
        if ws_result and src_ws and src_ws in ws_result.project_mappings:
            ws_project_mapping = ws_result.project_mappings[src_ws]

        _migrate_all_for_workspace(
            ctx,
            orchestrator,
            config,
            skip_datasets,
            skip_experiments,
            skip_prompts,
            skip_queues,
            skip_rules,
            skip_charts,
            include_all_commits,
            strip_projects,
            map_projects,
            rules_create_enabled,
            ws_project_mapping,
            src_ws,
            dst_ws,
            custom_project_mapping,
            skip_issues=skip_issues,
            skip_fleet=skip_fleet,
            skip_contexts=skip_contexts,
            skip_model_pricing=skip_model_pricing,
        )

    if ws_result:
        orchestrator.clear_workspace_context()

    console.print("\n[bold green]Migration wizard completed![/bold green]")
    _display_resolution_summary(orchestrator)
    _exit_for_remediation_if_needed(ctx, config, orchestrator)
    orchestrator.cleanup()


def _migrate_all_for_workspace(
    ctx,
    orchestrator,
    config,
    skip_datasets,
    skip_experiments,
    skip_prompts,
    skip_queues,
    skip_rules,
    skip_charts,
    include_all_commits,
    strip_projects,
    map_projects,
    rules_create_enabled=None,
    ws_project_mapping=None,
    source_workspace_id=None,
    dest_workspace_id=None,
    custom_project_mapping=None,
    skip_issues=True,
    skip_fleet=True,
    skip_contexts=True,
    skip_model_pricing=True,
):
    """Run the full migrate_all flow for a single workspace pair (or no workspace).

    Args:
        rules_create_enabled: If True, create rules enabled. If None, ask interactively
            (default prompt answer is No, i.e. rules disabled).
        ws_project_mapping: Optional name-based project mapping from workspace TUI.
            If provided, --map-projects is skipped (already done at workspace level).
        custom_project_mapping: Optional explicit source->destination project ID dict
            from the headless --project-mapping flag. If provided, the interactive
            mapping flows are skipped entirely.
    """

    # Launch interactive TUI project mapper if requested (and not already done at workspace level)
    project_id_map = None
    source_projects_for_mapping = []
    dest_projects_for_mapping = []
    project_name_mapping = None
    if custom_project_mapping is not None:
        # Headless mapping supplied via --project-mapping: apply directly, no TUI.
        project_id_map = dict(custom_project_mapping)
        _persist_project_id_map(orchestrator, config, project_id_map)
        console.print(
            "Using custom project mapping with "
            f"{len(project_id_map)} source ID mapping(s)\n"
        )
    elif ws_project_mapping:
        project_name_mapping = ws_project_mapping
        # Convert the name mapping from the workspace TUI to an ID mapping
        console.print("Fetching projects for project mapping... ", end="")
        source_projects = _list_projects(orchestrator.source_client)
        dest_projects = _list_projects(orchestrator.dest_client)
        source_projects_for_mapping = source_projects
        dest_projects_for_mapping = dest_projects
        console.print(
            f"[green]✓[/green] ({len(source_projects)} source, {len(dest_projects)} destination)"
        )
        project_id_map = _mapping_result_to_project_id_map(
            ws_project_mapping,
            source_projects,
            dest_projects,
            source_workspace_id=source_workspace_id,
            dest_workspace_id=dest_workspace_id,
        )
        _persist_project_id_map(orchestrator, config, project_id_map)
        console.print(
            "Using workspace-scoped project mapping with "
            f"{len(project_id_map)} source ID mapping(s)\n"
        )
    elif map_projects:
        console.print("Fetching projects from both instances... ", end="")
        source_projects = _list_projects(orchestrator.source_client)
        dest_projects = _list_projects(orchestrator.dest_client)
        source_projects_for_mapping = source_projects
        dest_projects_for_mapping = dest_projects
        console.print(
            f"[green]✓[/green] ({len(source_projects)} source, {len(dest_projects)} destination)"
        )

        mapping_result = build_project_id_mapping_tui(source_projects, dest_projects)
        if mapping_result is None:
            console.print("[yellow]Cancelled[/yellow]")
            return
        if mapping_result and not (set(mapping_result) & set(_project_by_id(source_projects))):
            project_name_mapping = mapping_result

        project_id_map = _mapping_result_to_project_id_map(
            mapping_result,
            source_projects,
            dest_projects,
            source_workspace_id=source_workspace_id,
            dest_workspace_id=dest_workspace_id,
        )
        _persist_project_id_map(orchestrator, config, project_id_map)
        console.print(
            "Using interactive project mapping with "
            f"{len(source_projects)} fetched source project record(s), "
            f"{len([p for p in source_projects if p.get('id') and p.get('name')])} visible TUI row(s), "
            f"{len(project_id_map)} source ID mapping(s)\n"
        )

    # Track dataset ID mappings for use in rules migration
    dataset_id_mapping = {}

    # 1. Datasets and Experiments
    if not skip_datasets:
        console.print("[bold]Step 1: Datasets[/bold]")
        console.print("Fetching datasets... ", end="")
        from ..core.migrators import DatasetMigrator

        dataset_migrator = DatasetMigrator(
            orchestrator.source_client, orchestrator.dest_client, None, config
        )
        datasets = dataset_migrator.list_datasets()

        if datasets:
            console.print(f"found {len(datasets)}")

            if _confirm_action(
                config,
                f"Migrate {len(datasets)} dataset(s)?",
                default=True,
                non_interactive_value=True,
            ):
                include_exp = False
                if not skip_experiments:
                    include_exp = _confirm_action(
                        config,
                        "Include experiments with datasets?",
                        default=True,
                        non_interactive_value=True,
                    )

                try:
                    dataset_ids = [d["id"] for d in datasets]
                    dataset_id_mapping = orchestrator.migrate_datasets_parallel(
                        dataset_ids, include_examples=True, include_experiments=include_exp
                    )
                    console.print("[green]✓ Datasets migrated successfully[/green]\n")
                except Exception as e:
                    console.print(f"[red]✗ Dataset migration failed: {e}[/red]\n")
            else:
                console.print("[yellow]Skipped datasets[/yellow]\n")
        else:
            console.print("[yellow]none found[/yellow]\n")
    else:
        console.print("[dim]Skipping datasets (--skip-datasets)[/dim]\n")

    # 2. Prompts
    if not skip_prompts:
        console.print("[bold]Step 2: Prompts[/bold]")
        console.print("Fetching prompts... ", end="")
        from ..core.migrators import PromptMigrator

        prompt_migrator = PromptMigrator(
            orchestrator.source_client, orchestrator.dest_client, None, config
        )
        prompts = prompt_migrator.list_prompts()

        if prompts:
            console.print(f"found {len(prompts)}")
            console.print(
                "[dim]Note: Prompt migration uses the SDK. API-created prompts may not be accessible.[/dim]"
            )

            if _confirm_action(
                config,
                f"Migrate {len(prompts)} prompt(s)?",
                default=True,
                non_interactive_value=True,
            ):
                include_history = include_all_commits or _confirm_action(
                    config,
                    "Include full commit history?",
                    default=False,
                    non_interactive_value=include_all_commits,
                )
                _ensure_migration_session(orchestrator, config)
                prompt_migrator.state = orchestrator.state

                success_count = 0
                failed_items = []

                with Progress(console=console) as progress:
                    task = progress.add_task("Migrating prompts...", total=len(prompts))
                    for prompt in prompts:
                        try:
                            result = prompt_migrator.migrate_prompt(
                                prompt["repo_handle"], include_all_commits=include_history
                            )
                            if result:
                                success_count += 1
                            else:
                                failed_items.append(
                                    (prompt["repo_handle"], "migration returned None")
                                )
                        except Exception as e:
                            failed_items.append((prompt["repo_handle"], str(e)))
                        progress.advance(task)

                console.print(f"Prompts: {success_count} migrated, {len(failed_items)} failed")
                if failed_items and config.migration.verbose:
                    for name, err in failed_items:
                        console.print(f"  [red]✗[/red] {name}: {err}")
                console.print()
            else:
                console.print("[yellow]Skipped prompts[/yellow]\n")
        else:
            console.print("[yellow]none found[/yellow]\n")
    else:
        console.print("[dim]Skipping prompts (--skip-prompts)[/dim]\n")

    # 3. Annotation Queues
    if not skip_queues:
        console.print("[bold]Step 3: Annotation Queues[/bold]")
        console.print("Fetching annotation queues... ", end="")
        from ..core.migrators import AnnotationQueueMigrator

        queue_migrator = AnnotationQueueMigrator(
            orchestrator.source_client, orchestrator.dest_client, None, config
        )
        queues = queue_migrator.list_queues()

        if queues:
            console.print(f"found {len(queues)}")

            if _confirm_action(
                config,
                f"Migrate {len(queues)} annotation queue(s)?",
                default=True,
                non_interactive_value=True,
            ):
                _ensure_migration_session(orchestrator, config)
                queue_migrator.state = orchestrator.state
                success_count = 0
                failed_items = []

                with Progress(console=console) as progress:
                    task = progress.add_task("Migrating queues...", total=len(queues))
                    for queue in queues:
                        item_id = _ensure_state_item(
                            orchestrator,
                            config,
                            "queue",
                            queue["id"],
                            queue["name"],
                            metadata={"queue": queue},
                        )
                        try:
                            _mark_state_item_started(orchestrator, item_id)
                            new_id = queue_migrator.create_queue(queue)
                            success_count += 1
                            _mark_state_item_completed(orchestrator, item_id, destination_id=new_id)
                        except Exception as e:
                            failed_items.append((queue["name"], str(e)))
                            _mark_state_item_failed(orchestrator, item_id, e)
                        progress.advance(task)

                console.print(f"Queues: {success_count} migrated, {len(failed_items)} failed")
                if failed_items and config.migration.verbose:
                    for name, err in failed_items:
                        console.print(f"  [red]✗[/red] {name}: {err}")
                console.print()
            else:
                console.print("[yellow]Skipped queues[/yellow]\n")
        else:
            console.print("[yellow]none found[/yellow]\n")
    else:
        console.print("[dim]Skipping queues (--skip-queues)[/dim]\n")

    # 4. Rules (evaluators)
    if not skip_rules:
        console.print("[bold]Step 4: Rules (Evaluators)[/bold]")
        console.print(
            "[dim]Note: LLM evaluators reference prompts via hub_ref. Prompts were migrated in Step 2.[/dim]"
        )
        console.print("Fetching rules... ", end="")
        from ..core.migrators import RulesMigrator

        rules_migrator = RulesMigrator(
            orchestrator.source_client, orchestrator.dest_client, None, config
        )

        # Pass dataset ID mapping from Step 1 so rules can reference correct destination datasets
        if dataset_id_mapping:
            rules_migrator._dataset_id_map = dataset_id_mapping
            console.print(
                f"[dim]Using dataset mapping from Step 1 ({len(dataset_id_mapping)} dataset(s))[/dim]"
            )

        # Apply interactive project mapping if provided
        if project_id_map:
            rules_migrator._project_id_map = project_id_map
            console.print(
                f"[dim]Using interactive project mapping ({len(project_id_map)} project(s))[/dim]"
            )

        rules = rules_migrator.list_rules()

        if rules:
            console.print(f"found {len(rules)}")

            # Check for rules with LLM evaluators
            rules_with_evaluators = [
                r for r in rules if r.get("evaluators") or r.get("evaluator_prompt_handle")
            ]
            rules_with_code_evaluators = [r for r in rules if r.get("code_evaluators")]
            if rules_with_evaluators:
                console.print(
                    f"[dim]  - {len(rules_with_evaluators)} rule(s) have LLM evaluators[/dim]"
                )
            if rules_with_code_evaluators:
                console.print(
                    f"[dim]  - {len(rules_with_code_evaluators)} rule(s) have code evaluators[/dim]"
                )

            # Check for project-specific rules
            project_specific = [r for r in rules if r.get("session_id")]
            if project_specific:
                console.print(
                    f"[yellow]Note: {len(project_specific)} rule(s) are project-specific[/yellow]"
                )

            if _confirm_action(
                config, f"Migrate {len(rules)} rule(s)?", default=True, non_interactive_value=True
            ):
                strip = strip_projects
                ensure_projects = False
                create_enabled = rules_create_enabled

                if project_specific and not strip:
                    strip = _confirm_action(
                        config,
                        "Convert project-specific rules to global rules?",
                        default=False,
                        non_interactive_value=strip_projects,
                    )
                    if not strip:
                        ensure_projects = _confirm_action(
                            config,
                            "Create corresponding projects for project-specific rules?",
                            default=True,
                            non_interactive_value=True,
                        )
                if create_enabled is None:
                    create_enabled = _confirm_action(
                        config,
                        "Create migrated rules as enabled?",
                        default=False,
                        non_interactive_value=False,
                    )
                create_disabled = not create_enabled

                success_count = 0
                failed_items = []
                skipped_items = []
                _ensure_migration_session(orchestrator, config)
                rules_migrator.state = orchestrator.state

                with Progress(console=console) as progress:
                    task = progress.add_task("Migrating rules...", total=len(rules))
                    for rule in rules:
                        rule_name = rule.get("display_name") or rule.get("name", "unnamed")
                        item_id = _ensure_state_item(
                            orchestrator,
                            config,
                            "rule",
                            rule.get("id", rule_name),
                            rule_name,
                            metadata={
                                "rule": rule,
                                "strip_projects": strip,
                                "ensure_project": ensure_projects,
                                "project_id_map": dict(rules_migrator._project_id_map or {}),
                            },
                        )
                        try:
                            _mark_state_item_started(orchestrator, item_id)
                            has_project = bool(rule.get("session_id"))
                            has_dataset = bool(rule.get("dataset_id"))
                            has_evaluators = bool(
                                rule.get("evaluators") or rule.get("evaluator_prompt_handle")
                            )

                            result = rules_migrator.create_rule(
                                rule,
                                strip_project_reference=strip,
                                ensure_project=ensure_projects,
                                create_disabled=create_disabled,
                            )
                            if result:
                                success_count += 1
                                _mark_state_item_completed(
                                    orchestrator, item_id, destination_id=result
                                )
                            else:
                                if not has_dataset and not has_project:
                                    skipped_items.append((rule_name, "no dataset or project"))
                                    _mark_state_item_failed(
                                        orchestrator, item_id, "no dataset or project"
                                    )
                                elif has_project and not has_dataset and not ensure_projects:
                                    skipped_items.append(
                                        (rule_name, "project not found in destination")
                                    )
                                    _mark_state_item_failed(
                                        orchestrator, item_id, "project not found in destination"
                                    )
                                elif has_evaluators:
                                    failed_items.append(
                                        (rule_name, "check prompts exist on destination")
                                    )
                                    _mark_state_item_failed(
                                        orchestrator, item_id, "check prompts exist on destination"
                                    )
                                else:
                                    failed_items.append((rule_name, "see verbose logs"))
                                    _mark_state_item_failed(
                                        orchestrator, item_id, "see verbose logs"
                                    )
                        except Exception as e:
                            failed_items.append((rule_name, str(e)))
                            _mark_state_item_failed(orchestrator, item_id, e)
                        progress.advance(task)

                console.print(
                    f"Rules: {success_count} migrated, {len(skipped_items)} skipped, {len(failed_items)} failed"
                )
                if success_count > 0 and create_disabled:
                    console.print(
                        "\n[cyan]Note:[/cyan] Rules were created as [yellow]disabled[/yellow] to bypass secrets validation."
                    )
                    console.print("  To enable rules:")
                    console.print(
                        "  1. Configure required secrets (e.g., OPENAI_API_KEY) in destination workspace settings"
                    )
                    console.print(
                        "  2. Enable each rule in the LangSmith UI or rerun with --rules-create-enabled"
                    )
                if (failed_items or skipped_items) and config.migration.verbose:
                    for name, err in skipped_items:
                        console.print(f"  [yellow]⊘[/yellow] {name}: {err}")
                    for name, err in failed_items:
                        console.print(f"  [red]✗[/red] {name}: {err}")
                console.print()
            else:
                console.print("[yellow]Skipped rules[/yellow]\n")
        else:
            console.print("[yellow]none found[/yellow]\n")
    else:
        console.print("[dim]Skipping rules (--skip-rules)[/dim]\n")

    # 5. Charts
    if not skip_charts:
        console.print("[bold]Step 5: Charts[/bold]")
        from ..core.migrators import ChartMigrator

        chart_migrator = ChartMigrator(
            orchestrator.source_client, orchestrator.dest_client, orchestrator.state, config
        )

        if project_id_map:
            chart_migrator._project_id_map = dict(project_id_map)
            console.print(
                f"[dim]Using interactive project mapping ({len(project_id_map)} project(s))[/dim]"
            )

        workspace_pair = _active_workspace_pair(orchestrator)
        same_instance = _auto_detect_chart_same_instance(
            config,
            source_workspace_id=workspace_pair["source"],
            dest_workspace_id=workspace_pair["dest"],
        )

        source_charts = chart_migrator.list_charts()
        if source_charts:
            console.print(f"found {len(source_charts)}")
            if _confirm_action(
                config,
                f"Migrate {len(source_charts)} chart(s)?",
                default=True,
                non_interactive_value=True,
            ):
                _ensure_migration_session(orchestrator, config)
                chart_migrator.state = orchestrator.state
                if not same_instance:
                    (
                        source_projects_for_mapping,
                        dest_projects_for_mapping,
                    ) = _ensure_chart_dependency_project_records(
                        orchestrator,
                        source_projects_for_mapping,
                        dest_projects_for_mapping,
                    )
                    chart_dependency_ids = _chart_project_dependency_ids(
                        source_charts,
                        source_projects_for_mapping,
                    )
                    if project_id_map is not None:
                        project_id_map = _complete_chart_project_id_map(
                            project_id_map,
                            source_projects=source_projects_for_mapping,
                            dest_projects=dest_projects_for_mapping,
                            chart_dependency_ids=chart_dependency_ids,
                            name_mapping=project_name_mapping,
                            dest_workspace_id=dest_workspace_id,
                        )
                        chart_migrator._project_id_map = dict(project_id_map)
                        _persist_project_id_map(orchestrator, config, project_id_map)
                    if chart_dependency_ids:
                        console.print(
                            "[dim]Chart dependency validation: "
                            f"{len(chart_dependency_ids)} dependency ID(s), "
                            f"{len(chart_migrator._project_id_map or {})} source ID mapping(s)[/dim]"
                        )

                    missing_project_ids = _unresolved_chart_project_dependencies(
                        chart_migrator,
                        chart_dependency_ids,
                        same_instance=False,
                        dest_projects=dest_projects_for_mapping,
                    )
                    if missing_project_ids:
                        _block_unresolved_chart_project_dependencies(
                            orchestrator,
                            config,
                            missing_project_ids,
                            chart_migrator._project_id_map,
                        )
                        console.print(
                            "[yellow]Skipped charts until mappings are resolved[/yellow]\n"
                        )
                        return
                    _mark_chart_project_dependencies_resolved(
                        orchestrator,
                        config,
                        chart_dependency_ids,
                        chart_migrator._project_id_map,
                    )

                tracked_chart_items = {}

                for chart in source_charts:
                    chart_id = chart.get("id")
                    if not chart_id:
                        continue
                    chart_title = chart.get("title") or chart.get("name") or "Untitled Chart"
                    source_session_id = chart_migrator._extract_session_id(chart)
                    dest_session_id = chart_migrator.resolve_destination_session_id(
                        source_session_id,
                        same_instance=same_instance,
                    )
                    item_id = _ensure_state_item(
                        orchestrator,
                        config,
                        "chart",
                        chart_id,
                        chart_title,
                        metadata={
                            "chart": chart,
                            "dest_session_id": dest_session_id,
                            "same_instance": same_instance,
                        },
                    )
                    tracked_chart_items[chart_id] = item_id
                    _mark_state_item_started(orchestrator, item_id)

                all_mappings = chart_migrator.migrate_all_charts(same_instance=same_instance)
                flat_chart_map = {}
                for session_chart_map in all_mappings.values():
                    flat_chart_map.update(session_chart_map)

                for chart_id, item_id in tracked_chart_items.items():
                    if chart_id in flat_chart_map:
                        _mark_state_item_completed(
                            orchestrator,
                            item_id,
                            destination_id=flat_chart_map[chart_id],
                        )
                    else:
                        _mark_state_item_failed(
                            orchestrator,
                            item_id,
                            "chart migration returned None",
                        )

                console.print(
                    f"Charts: {len(flat_chart_map)} migrated, {len(tracked_chart_items) - len(flat_chart_map)} failed"
                )
                _migrate_dashboard_agent_links(chart_migrator, config, same_instance=same_instance)
                console.print()
            else:
                console.print("[yellow]Skipped charts[/yellow]\n")
        else:
            console.print("[yellow]none found[/yellow]\n")
    else:
        console.print("[dim]Skipping charts (--skip-charts)[/dim]\n")

    # 6. LangSmith Engine issues
    if not skip_issues:
        console.print("[bold]Step 6: Engine Issues[/bold]")
        console.print(
            "[dim]Note: detected issues are migrated as metadata only. Linked runs "
            "and trace deep-links are not migrated (trace data is not portable across "
            "instances); run Engine on the destination to re-detect run links.[/dim]"
        )

        issue_migrator = IssueMigrator(
            orchestrator.source_client, orchestrator.dest_client, orchestrator.state, config
        )
        if project_id_map:
            issue_migrator._project_id_map = dict(project_id_map)
            console.print(
                f"[dim]Using project mapping ({len(project_id_map)} project(s))[/dim]"
            )

        _ensure_migration_session(orchestrator, config)
        issue_migrator.state = orchestrator.state

        # Fetch Engine data first, then map/create only the projects it
        # references -- not every tracing project in the workspace.
        agents = issue_migrator.list_issue_agents()
        detected = issue_migrator.list_issues()
        referenced_session_ids = {
            a.get("session_id") for a in agents if a.get("session_id")
        } | {i.get("session_id") for i in detected if i.get("session_id")}
        if referenced_session_ids:
            issue_migrator.map_projects_for_sessions(
                referenced_session_ids, create_missing=True
            )

        if agents and _confirm_action(
            config,
            f"Migrate {len(agents)} issues-agent config(s)?",
            default=True,
            non_interactive_value=True,
        ):
            a_success, a_failed, a_skipped = _migrate_issue_agents(
                orchestrator, config, issue_migrator, agents
            )
            console.print(
                f"Issues-agent configs: {a_success} migrated, "
                f"{len(a_skipped)} skipped, {len(a_failed)} failed"
            )
            _report_issue_items(config, a_skipped, a_failed)
        elif not agents:
            console.print("[dim]No issues-agent configs found[/dim]")

        if detected and _confirm_action(
            config,
            f"Migrate {len(detected)} detected issue(s) (metadata only)?",
            default=True,
            non_interactive_value=True,
        ):
            i_success, i_failed, i_skipped = _migrate_detected_issues(
                orchestrator, config, issue_migrator, detected
            )
            console.print(
                f"Detected issues: {i_success} migrated, "
                f"{len(i_skipped)} skipped, {len(i_failed)} failed"
            )
            _report_issue_items(config, i_skipped, i_failed)
        elif not detected:
            console.print("[dim]No detected issues found[/dim]")
        console.print()
    else:
        console.print("[dim]Skipping engine issues (--skip-issues)[/dim]\n")

    # 7. Fleet resources
    if not skip_fleet:
        _migrate_fleet_for_workspace(orchestrator, config)
    else:
        console.print("[dim]Skipping Fleet (--skip-fleet)[/dim]\n")

    # 7. Context Hub (agents & skills)
    if not skip_contexts:
        console.print("[bold]Step 7: Context Hub (agents & skills)[/bold]")
        console.print("Fetching contexts... ", end="")

        context_migrator = ContextHubMigrator(
            orchestrator.source_client, orchestrator.dest_client, None, config
        )
        try:
            context_list = context_migrator.list_contexts()
        except Exception as e:
            console.print(f"[red]failed: {e}[/red]\n")
            context_list = []

        if context_list:
            console.print(f"found {len(context_list)}")
            if _confirm_action(
                config,
                f"Migrate {len(context_list)} context(s)?",
                default=True,
                non_interactive_value=True,
            ):
                _ensure_migration_session(orchestrator, config)
                context_migrator.state = orchestrator.state
                success_count = 0
                failed_items = []

                with Progress(console=console) as progress:
                    task = progress.add_task("Migrating contexts...", total=len(context_list))
                    for summary in context_list:
                        item_id = _ensure_state_item(
                            orchestrator,
                            config,
                            "context",
                            summary["id"],
                            summary["repo_handle"],
                            metadata={"context": summary},
                        )
                        try:
                            _mark_state_item_started(orchestrator, item_id)
                            url = context_migrator.create_context(summary, item_id=item_id)
                            success_count += 1
                            _mark_state_item_completed(
                                orchestrator, item_id, destination_id=url
                            )
                        except Exception as e:
                            failed_items.append((summary["repo_handle"], str(e)))
                            _mark_state_item_failed(orchestrator, item_id, e)
                        progress.advance(task)

                console.print(
                    f"Contexts: {success_count} migrated, {len(failed_items)} failed"
                )
                if failed_items and config.migration.verbose:
                    for name, err in failed_items:
                        console.print(f"  [red]✗[/red] {name}: {err}")
                console.print()
            else:
                console.print("[yellow]Skipped contexts[/yellow]\n")
        else:
            console.print("[yellow]none found[/yellow]\n")
    else:
        console.print("[dim]Skipping contexts (--skip-contexts)[/dim]\n")

    # 8. Custom Model Pricing (model-price-map)
    if not skip_model_pricing:
        console.print("[bold]Step 8: Custom Model Pricing[/bold]")
        console.print("Fetching custom model pricing... ", end="")

        pricing_migrator = ModelPriceMapMigrator(
            orchestrator.source_client, orchestrator.dest_client, None, config
        )
        price_maps = pricing_migrator.list_price_maps()

        if price_maps:
            console.print(f"found {len(price_maps)}")
            if _confirm_action(
                config,
                f"Migrate {len(price_maps)} model pricing entry(ies)?",
                default=True,
                non_interactive_value=True,
            ):
                _ensure_migration_session(orchestrator, config)
                pricing_migrator.state = orchestrator.state
                success_count = 0
                failed_items = []

                with Progress(console=console) as progress:
                    task = progress.add_task(
                        "Migrating model pricing...", total=len(price_maps)
                    )
                    for entry in price_maps:
                        name = entry.get("name", "unnamed")
                        item_id = _ensure_state_item(
                            orchestrator,
                            config,
                            "model_price",
                            entry.get("id", name),
                            name,
                            metadata={"model_price": entry},
                        )
                        try:
                            _mark_state_item_started(orchestrator, item_id)
                            new_id = pricing_migrator.create_price_map(entry)
                            success_count += 1
                            _mark_state_item_completed(
                                orchestrator, item_id, destination_id=new_id
                            )
                        except Exception as e:
                            failed_items.append((name, str(e)))
                            _mark_state_item_failed(orchestrator, item_id, e)
                        progress.advance(task)

                console.print(
                    f"Model pricing: {success_count} migrated, {len(failed_items)} failed"
                )
                if failed_items and config.migration.verbose:
                    for name, err in failed_items:
                        console.print(f"  [red]✗[/red] {name}: {err}")
                console.print()
            else:
                console.print("[yellow]Skipped model pricing[/yellow]\n")
        else:
            console.print("[yellow]none found[/yellow]\n")
    else:
        console.print("[dim]Skipping model pricing (--skip-model-pricing)[/dim]\n")


@cli.command()
@ssl_option
@click.option("--session", help="Migrate charts for a specific session/project (by name or ID)")
@click.option(
    "--same-instance",
    is_flag=True,
    help="Reuse source project/session IDs on destination (only when both sides truly share IDs)",
)
@click.option(
    "--map-projects",
    is_flag=True,
    help="Launch interactive TUI to map source projects to destination projects",
)
@click.option(
    "--project-mapping",
    type=str,
    help=(
        "JSON string or file path with source->destination project ID mapping "
        '(e.g., \'{"<source-project-id>": "<dest-project-id>"}\'). Runs the '
        "mapping headlessly with no TUI. Mutually exclusive with --map-projects."
    ),
)
@workspace_options
@click.pass_context
def charts(
    ctx,
    session,
    same_instance,
    map_projects,
    project_mapping,
    source_workspace,
    dest_workspace,
    map_workspaces,
):
    """Migrate monitoring charts from sessions/projects."""
    config = ctx.obj["config"]
    state_manager = ctx.obj["state_manager"]

    display_banner()

    if not ensure_config(config):
        return
    if not _confirm_cloud_import(config):
        return

    orchestrator = MigrationOrchestrator(config, state_manager)

    console.print("Testing connections... ", end="")
    source_ok, dest_ok, source_error, dest_error = orchestrator.test_connections_detailed()
    if not source_ok:
        console.print("[red]✗ Source connection failed[/red]")
        orchestrator.cleanup()
        return
    if not dest_ok:
        console.print("[red]✗ Destination connection failed[/red]")
        orchestrator.cleanup()
        return
    console.print("[green]✓[/green]")

    # Resolve workspace context
    ws_result = _resolve_workspaces(
        orchestrator,
        source_workspace,
        dest_workspace,
        map_workspaces,
        non_interactive=config.migration.non_interactive,
    )
    if ws_result is _WS_ABORTED:
        ctx.exit(1)
        return
    if ws_result is _WS_CANCELLED:
        console.print("[yellow]Cancelled[/yellow]")
        orchestrator.cleanup()
        return

    ws_pairs = list(ws_result.workspace_mapping.items()) if ws_result else [(None, None)]

    # --map-projects (TUI) and --project-mapping (headless JSON) are mutually exclusive
    if map_projects and project_mapping:
        console.print(
            "[red]Error: --map-projects and --project-mapping are mutually exclusive[/red]"
        )
        orchestrator.cleanup()
        return

    # Parse headless project mapping once (outside loop, not workspace-scoped)
    custom_mapping = _load_project_mapping_arg(project_mapping)
    if custom_mapping is _PROJECT_MAPPING_ERROR:
        orchestrator.cleanup()
        return

    for src_ws, dst_ws in ws_pairs:
        if src_ws and dst_ws:
            orchestrator.set_workspace_context(src_ws, dst_ws)
            console.print(f"\n[bold cyan]Workspace: {src_ws} -> {dst_ws}[/bold cyan]")

        effective_same_instance = same_instance
        if not effective_same_instance:
            effective_same_instance = _auto_detect_chart_same_instance(
                config,
                source_workspace_id=src_ws,
                dest_workspace_id=dst_ws,
            )

        _run_preflight(orchestrator, config, ["charts"])

        chart_migrator = ChartMigrator(
            orchestrator.source_client, orchestrator.dest_client, orchestrator.state, config
        )
        source_projects_for_mapping = []
        dest_projects_for_mapping = []
        project_name_mapping = None

        ws_project_id_map = None
        # Apply headless project mapping (no TUI) when provided via --project-mapping.
        # Explicit CLI mappings take precedence over workspace/TUI mappings.
        if custom_mapping is not None:
            chart_migrator._project_id_map = dict(custom_mapping)
            _persist_project_id_map(orchestrator, config, custom_mapping)
            console.print(
                f"Using custom project mapping with {len(custom_mapping)} source ID mapping(s)"
            )
        else:
            ws_project_id_map = _workspace_scoped_project_id_map(orchestrator, ws_result, src_ws)

        if ws_project_id_map:
            chart_migrator._project_id_map = ws_project_id_map
            _persist_project_id_map(orchestrator, config, ws_project_id_map)
            if ws_result and src_ws:
                project_name_mapping = ws_result.project_mappings.get(src_ws)

        # Launch interactive TUI project mapper (inside loop for workspace-scoped projects)
        if map_projects and not ws_project_id_map:
            console.print("Fetching projects from both instances... ", end="")
            source_projects = _list_projects(orchestrator.source_client)
            dest_projects = _list_projects(orchestrator.dest_client)
            source_projects_for_mapping = source_projects
            dest_projects_for_mapping = dest_projects
            console.print(
                f"[green]✓[/green] ({len(source_projects)} source, {len(dest_projects)} destination)"
            )

            mapping_result = build_project_id_mapping_tui(source_projects, dest_projects)
            if mapping_result is None:
                console.print("[yellow]Cancelled[/yellow]")
                continue
            if mapping_result and not (set(mapping_result) & set(_project_by_id(source_projects))):
                project_name_mapping = mapping_result

            id_map = _mapping_result_to_project_id_map(
                mapping_result,
                source_projects,
                dest_projects,
                source_workspace_id=src_ws,
                dest_workspace_id=dst_ws,
            )
            chart_migrator._project_id_map = id_map
            _persist_project_id_map(orchestrator, config, id_map)
            console.print(
                "Using interactive project mapping with "
                f"{len(source_projects)} fetched source project record(s), "
                f"{len([p for p in source_projects if p.get('id') and p.get('name')])} visible TUI row(s), "
                f"{len(id_map)} source ID mapping(s)"
            )

        if session:
            # Migrate charts for a specific session
            console.print(f"\n[bold]Migrating charts for session: {session}[/bold]\n")

            console.print("Looking up session... ", end="")
            sessions = chart_migrator.list_sessions()

            if not sessions:
                console.print("[red]✗[/red]")
                console.print("[red]No sessions found in source[/red]")
                continue

            target_session = None
            for s in sessions:
                if s.get("id") == session or s.get("name") == session:
                    target_session = s
                    break

            if not target_session:
                console.print("[red]✗[/red]")
                console.print(f"[red]Session not found: {session}[/red]")
                console.print("\n[yellow]Available sessions:[/yellow]")
                for s in sessions[:10]:
                    console.print(f"  - {s.get('name', 'unnamed')} ({s.get('id', 'no-id')})")
                if len(sessions) > 10:
                    console.print(f"  ... and {len(sessions) - 10} more")
                continue

            console.print(f"[green]✓[/green] Found: {target_session.get('name', 'unnamed')}")
            source_session_id = target_session["id"]

            dest_session_id = chart_migrator.resolve_destination_session_id(
                source_session_id,
                same_instance=effective_same_instance,
            )
            if not dest_session_id:
                console.print(f"[red]No destination mapping found for session {session}[/red]")
                console.print(
                    "\n[yellow]The project/session could not be resolved on the destination.[/yellow]"
                )
                console.print("[yellow]Options:[/yellow]")
                console.print("  1. Migrate projects first so state contains project mappings")
                console.print(
                    "  2. Use --map-projects to provide a project mapping for this workspace pair"
                )
                continue
            if effective_same_instance:
                console.print("[dim]Using same session ID for destination[/dim]\n")
            else:
                console.print(
                    f"[dim]Mapped to destination session: {dest_session_id[:8]}...[/dim]\n"
                )

            _ensure_migration_session(orchestrator, config)
            chart_migrator.state = orchestrator.state
            tracked_chart_items = {}
            for chart in chart_migrator.list_charts(source_session_id):
                chart_id = chart.get("id")
                if not chart_id:
                    continue
                chart_title = chart.get("title") or chart.get("name") or "Untitled Chart"
                item_id = _ensure_state_item(
                    orchestrator,
                    config,
                    "chart",
                    chart_id,
                    chart_title,
                    metadata={
                        "chart": chart,
                        "dest_session_id": dest_session_id,
                        "same_instance": effective_same_instance,
                    },
                )
                tracked_chart_items[chart_id] = item_id
                _mark_state_item_started(orchestrator, item_id)

            chart_mappings = chart_migrator.migrate_session_charts(
                source_session_id,
                dest_session_id,
                same_instance=effective_same_instance,
            )

            for chart_id, item_id in tracked_chart_items.items():
                if chart_id in chart_mappings:
                    _mark_state_item_completed(
                        orchestrator,
                        item_id,
                        destination_id=chart_mappings[chart_id],
                    )
                else:
                    _mark_state_item_failed(
                        orchestrator,
                        item_id,
                        "chart migration returned None",
                    )

            console.print(f"\n[green]✓[/green] Migrated {len(chart_mappings)} chart(s)")
            _migrate_dashboard_agent_links(
                chart_migrator,
                config,
                same_instance=effective_same_instance,
                source_session_id=source_session_id,
            )

        else:
            # Migrate all charts from all sessions
            console.print("\n[bold]Migrating charts from all sessions...[/bold]")

            if effective_same_instance:
                console.print("[dim]Mode: Same instance (using same session IDs)[/dim]")
            else:
                console.print(
                    "[dim]Mode: Remapped project/session IDs (source IDs are not reused)[/dim]"
                )

            console.print()

            if not _confirm_action(
                config, "Proceed with migration?", default=True, non_interactive_value=True
            ):
                console.print("[yellow]Cancelled[/yellow]")
                continue

            console.print()
            _ensure_migration_session(orchestrator, config)
            chart_migrator.state = orchestrator.state
            tracked_chart_items = {}
            source_charts = chart_migrator.list_charts()
            if not effective_same_instance:
                (
                    source_projects_for_mapping,
                    dest_projects_for_mapping,
                ) = _ensure_chart_dependency_project_records(
                    orchestrator,
                    source_projects_for_mapping,
                    dest_projects_for_mapping,
                )

                chart_dependency_ids = _chart_project_dependency_ids(
                    source_charts,
                    source_projects_for_mapping,
                )
                if chart_migrator._project_id_map is not None:
                    completed_map = _complete_chart_project_id_map(
                        chart_migrator._project_id_map,
                        source_projects=source_projects_for_mapping,
                        dest_projects=dest_projects_for_mapping,
                        chart_dependency_ids=chart_dependency_ids,
                        name_mapping=project_name_mapping,
                        dest_workspace_id=dst_ws,
                    )
                    chart_migrator._project_id_map = completed_map
                    _persist_project_id_map(orchestrator, config, completed_map)
                if chart_dependency_ids:
                    console.print(
                        "[dim]Chart dependency validation: "
                        f"{len(chart_dependency_ids)} dependency ID(s), "
                        f"{len(chart_migrator._project_id_map or {})} source ID mapping(s)[/dim]"
                    )

                missing_project_ids = _unresolved_chart_project_dependencies(
                    chart_migrator,
                    chart_dependency_ids,
                    same_instance=False,
                    dest_projects=dest_projects_for_mapping,
                )
                if missing_project_ids:
                    _block_unresolved_chart_project_dependencies(
                        orchestrator,
                        config,
                        missing_project_ids,
                        chart_migrator._project_id_map,
                    )
                    console.print("[yellow]Skipped charts until mappings are resolved[/yellow]")
                    continue
                _mark_chart_project_dependencies_resolved(
                    orchestrator,
                    config,
                    chart_dependency_ids,
                    chart_migrator._project_id_map,
                )

            for chart in source_charts:
                chart_id = chart.get("id")
                if not chart_id:
                    continue
                chart_title = chart.get("title") or chart.get("name") or "Untitled Chart"
                source_session_id = chart_migrator._extract_session_id(chart)
                dest_session_id = chart_migrator.resolve_destination_session_id(
                    source_session_id,
                    same_instance=effective_same_instance,
                )
                item_id = _ensure_state_item(
                    orchestrator,
                    config,
                    "chart",
                    chart_id,
                    chart_title,
                    metadata={
                        "chart": chart,
                        "dest_session_id": dest_session_id,
                        "same_instance": effective_same_instance,
                    },
                )
                tracked_chart_items[chart_id] = item_id
                _mark_state_item_started(orchestrator, item_id)
            all_mappings = chart_migrator.migrate_all_charts(same_instance=effective_same_instance)
            flat_chart_map = {}
            for session_chart_map in all_mappings.values():
                flat_chart_map.update(session_chart_map)
            for chart_id, item_id in tracked_chart_items.items():
                if chart_id in flat_chart_map:
                    _mark_state_item_completed(
                        orchestrator,
                        item_id,
                        destination_id=flat_chart_map[chart_id],
                    )
                else:
                    _mark_state_item_failed(
                        orchestrator,
                        item_id,
                        "chart migration returned None",
                    )

            if all_mappings:
                console.print("\n[green]✓ Chart migration completed successfully[/green]")
            else:
                console.print("\n[yellow]No charts were migrated[/yellow]")
            _migrate_dashboard_agent_links(
                chart_migrator, config, same_instance=effective_same_instance
            )

            if config.migration.verbose and all_mappings:
                console.print("\n[dim]Detailed chart mappings:[/dim]")
                for session_id, chart_map in all_mappings.items():
                    console.print(f"  Session {session_id[:8]}...: {len(chart_map)} charts")

    if ws_result:
        orchestrator.clear_workspace_context()

    _display_resolution_summary(orchestrator)
    _exit_for_remediation_if_needed(ctx, config, orchestrator)
    orchestrator.cleanup()


@cli.command()
@click.pass_context
def clean(ctx):
    """Clean up old migration sessions."""
    state_manager = ctx.obj["state_manager"]

    sessions = state_manager.list_sessions()

    if not sessions:
        console.print("[yellow]No migration sessions to clean[/yellow]")
        return

    console.print(f"Found {len(sessions)} migration session(s)")

    if Confirm.ask("Delete all migration sessions?"):
        for session in sessions:
            state_manager.delete_session(session["session_id"])
        console.print("[green]✓ All sessions deleted[/green]")
    else:
        console.print("[yellow]Cleanup cancelled[/yellow]")


# ---------------------------------------------------------------------------
# Fleet migration
# ---------------------------------------------------------------------------


def _fetch_dest_user_ids(orchestrator) -> Optional[set]:
    """Fetch the set of ls_user_id values for active members on the destination workspace.

    Returns None if the members list could not be fetched (so callers can
    distinguish "no members" from "fetch failed").
    """
    try:
        members = list(orchestrator.dest_client.get_paginated(
            "/workspaces/current/members/active"
        ))
        return {
            m.get("ls_user_id")
            for m in members
            if isinstance(m, dict) and m.get("ls_user_id")
        }
    except Exception:
        return None


def _fleet_migrate_items(
    orchestrator,
    config,
    state,
    items,
    item_type,
    label,
    migrate_fn,
    *,
    id_field="id",
    name_field="name",
    id_mapping_key=None,
):
    """Run a Fleet migration loop with progress output.

    Args:
        items: List of source resource dicts to migrate.
        item_type: State item type (e.g. "fleet_skill").
        label: Human-readable label for the progress bar (e.g. "skills").
        migrate_fn: Callable(item) -> dest_id_or_None.
        id_field: Field name for the source ID.
        name_field: Field name for the display name.
        id_mapping_key: If set, stores source_id -> dest_id in state.id_mappings.

    Returns the count of successfully migrated items.
    """
    if not items:
        console.print(f"  [dim]No {label} found[/dim]")
        return 0

    created = 0
    with Progress(console=console) as progress:
        task = progress.add_task(f"Migrating {label}...", total=len(items))
        for item in items:
            source_id = item.get(id_field, "")
            name = item.get(name_field, source_id)
            item_id = _ensure_state_item(
                orchestrator, config, item_type, source_id, name,
            )
            try:
                _mark_state_item_started(orchestrator, item_id)
                dest_id = migrate_fn(item)
                if dest_id:
                    created += 1
                    if id_mapping_key:
                        state.set_mapped_id(id_mapping_key, source_id, dest_id)
                    _mark_state_item_completed(orchestrator, item_id, destination_id=dest_id)
                else:
                    _mark_state_item_completed(orchestrator, item_id)
            except Exception as e:
                _mark_state_item_failed(orchestrator, item_id, e)
            progress.advance(task)
    console.print(f"  [green]{created} migrated[/green]")
    return created


def _migrate_fleet_for_workspace(
    orchestrator,
    config,
    skip_secrets=False,
    skip_auth_providers=False,
    skip_mcp_servers=False,
    skip_skills=False,
    skip_agents=False,
    skip_schedules=False,
    skip_triggers=False,
    skip_webhooks=False,
    skip_usage_limits=False,
    skip_sandbox_policies=False,
    agents_selected=None,
    agents_owned_only=False,
):
    """Run the Fleet migration flow for a single workspace pair.

    Resources are migrated in dependency order. ID mappings from earlier
    phases are stored in ``state.id_mappings`` and consumed by later
    phases for cross-reference remapping.

    ``agents_selected`` (a set of agent names or IDs) and
    ``agents_owned_only`` scope Phase 6 to a subset of source agents.
    Because schedules, triggers, and usage limits key off the resulting
    ``agent_id_map``, they automatically scope to the selected agents too.
    """
    _ensure_migration_session(orchestrator, config)
    state = orchestrator.state

    id_mappings = state.id_mappings

    # Warn if the destination API key is not a PAT. Fleet agent ownership
    # is determined by the authenticated user's LSUserID, which is only set
    # for PATs (lsv2_pt_*). Workspace API keys (lsv2_sk_*) produce an empty
    # owner, which creates orphaned agents that are invisible to everyone.
    if not skip_agents:
        dest_key = config.destination.api_key
        if dest_key and not dest_key.startswith("lsv2_pt_"):
            console.print(
                "[yellow]Warning: Destination API key is not a Personal Access Token (lsv2_pt_*).[/yellow]"
            )
            console.print(
                "[yellow]Fleet agents will be created with no owner and will be invisible.[/yellow]"
            )
            console.print(
                "[yellow]Use a PAT for LANGSMITH_DESTINATION_API_KEY to assign agent ownership.[/yellow]\n"
            )

    # Cascade: if agents are skipped, schedules/triggers/usage-limits are
    # meaningless without their parent agents.
    if skip_agents:
        if not skip_schedules:
            console.print("[dim]Skipping schedules (agents skipped)[/dim]")
            skip_schedules = True
        if not skip_triggers:
            console.print("[dim]Skipping triggers (agents skipped)[/dim]")
            skip_triggers = True
        if not skip_usage_limits:
            console.print("[dim]Skipping usage limits (agents skipped)[/dim]")
            skip_usage_limits = True

    # --- Phase 1: Secrets (names only, values are write-only) ---
    if not skip_secrets:
        console.print("\n[bold]Fleet: Secrets[/bold]")
        secret_migrator = FleetSecretMigrator(
            orchestrator.source_client, orchestrator.dest_client, state, config
        )
        secrets = secret_migrator.list_secrets()
        if secrets:
            console.print(f"  Found {len(secrets)} secret(s)")
            dest_names = set(secret_migrator.list_dest_secrets())
            to_create = [s for s in secrets if s.get("name") and s.get("name") not in dest_names]
            if to_create:
                created = 0
                failed = 0
                with Progress(console=console) as progress:
                    task = progress.add_task("Migrating secrets...", total=len(to_create))
                    for secret in to_create:
                        name = secret.get("name", "")
                        item_id = _ensure_state_item(
                            orchestrator, config, "fleet_secret", name, name,
                        )
                        try:
                            _mark_state_item_started(orchestrator, item_id)
                            if secret_migrator.create_secret_placeholder(name):
                                created += 1
                                state.mark_terminal(
                                    item_id,
                                    ResolutionOutcome.EXPORTED_WITH_MANUAL_APPLY,
                                    "secret_value_write_only",
                                    verification_state=VerificationState.EXPORTED,
                                    next_action=f"Re-enter value for secret '{name}' on destination.",
                                    evidence={"name": name},
                                )
                                _mark_state_item_completed(orchestrator, item_id)
                            else:
                                failed += 1
                                _mark_state_item_failed(
                                    orchestrator,
                                    item_id,
                                    f"Destination rejected the placeholder for secret '{name}' "
                                    f"(the API key may lack the workspaces:manage-secrets permission).",
                                )
                        except Exception as e:
                            failed += 1
                            _mark_state_item_failed(orchestrator, item_id, e)
                        progress.advance(task)
                console.print(
                    f"  [green]{created} created[/green] (placeholders, values must be re-entered)"
                )
                if failed:
                    console.print(
                        f"  [red]{failed} failed[/red] (destination rejected the create; "
                        f"check the API key's workspaces:manage-secrets permission)"
                    )
                if created:
                    console.print(
                        "  [yellow]Manual step: re-enter secret values on destination[/yellow]"
                    )
            else:
                console.print("  [dim]All secrets already exist on destination[/dim]")
        else:
            console.print("  [dim]No secrets found[/dim]")

    # --- Phase 2: Auth providers (org-scoped, client_secret is write-only) ---
    if not skip_auth_providers:
        console.print("\n[bold]Fleet: Auth Providers[/bold]")
        console.print("  [dim]Auth providers are org-scoped, not workspace-scoped[/dim]")
        auth_migrator = FleetAuthProviderMigrator(
            orchestrator.source_client, orchestrator.dest_client, state, config
        )
        providers = auth_migrator.list_providers()
        if providers:
            console.print(f"  Found {len(providers)} auth provider(s)")
            dest_base_url = config.destination.base_url
            created = 0
            with Progress(console=console) as progress:
                task = progress.add_task("Migrating auth providers...", total=len(providers))
                for provider in providers:
                    slug = provider.get("provider_slug", "")
                    item_id = _ensure_state_item(
                        orchestrator, config, "fleet_auth_provider", slug, slug,
                    )
                    try:
                        _mark_state_item_started(orchestrator, item_id)
                        dest_slug = auth_migrator.create_provider(provider, dest_base_url)
                        if dest_slug:
                            state.set_mapped_id("fleet_auth_providers", slug, dest_slug)
                            created += 1
                            state.mark_terminal(
                                item_id,
                                ResolutionOutcome.EXPORTED_WITH_MANUAL_APPLY,
                                "client_secret_write_only",
                                verification_state=VerificationState.EXPORTED,
                                next_action=f"Re-enter client_secret for auth provider '{slug}' on destination.",
                                evidence={"provider_slug": slug},
                            )
                            _mark_state_item_completed(orchestrator, item_id)
                        else:
                            state.mark_terminal(
                                item_id,
                                ResolutionOutcome.EXPORTED_WITH_MANUAL_APPLY,
                                "auth_provider_create_failed",
                                verification_state=VerificationState.EXPORTED,
                                next_action=(
                                    f"Create auth provider '{slug}' manually on destination. "
                                    f"It may conflict with a built-in slug or the auth_url "
                                    f"may be blocked by SSRF policy."
                                ),
                                evidence={"provider_slug": slug},
                            )
                            _mark_state_item_completed(orchestrator, item_id)
                    except Exception as e:
                        _mark_state_item_failed(orchestrator, item_id, e)
                    progress.advance(task)
            console.print(
                f"  [green]{created} migrated[/green] (client_secret must be re-entered)"
            )
        else:
            console.print("  [dim]No auth providers found[/dim]")

    # --- Phase 3: Sandbox policies ---
    if not skip_sandbox_policies:
        console.print("\n[bold]Fleet: Sandbox Policies[/bold]")
        sandbox_migrator = FleetSandboxPolicyMigrator(
            orchestrator.source_client, orchestrator.dest_client, state, config
        )
        policies = sandbox_migrator.list_policies()
        if policies:
            console.print(f"  Found {len(policies)} sandbox polic(ies)")
            _fleet_migrate_items(
                orchestrator, config, state, policies,
                "fleet_sandbox_policy", "sandbox policies",
                lambda p: sandbox_migrator.create_policy(p),
                name_field="name",
                id_mapping_key="fleet_sandbox_policies",
            )
        else:
            console.print("  [dim]No sandbox policies found[/dim]")

    # --- Phase 4: MCP servers + integrations ---
    if not skip_mcp_servers:
        console.print("\n[bold]Fleet: MCP Servers & Integrations[/bold]")
        mcp_migrator = FleetMcpServerMigrator(
            orchestrator.source_client, orchestrator.dest_client, state, config
        )

        # MCP servers
        servers = mcp_migrator.list_mcp_servers()
        if servers:
            console.print(f"  Found {len(servers)} MCP server(s)")
            oauth_map = id_mappings.get("fleet_auth_providers", {})
            _fleet_migrate_items(
                orchestrator, config, state, servers,
                "fleet_mcp_server", "MCP servers",
                lambda s: mcp_migrator.create_mcp_server(s, oauth_map),
                id_mapping_key="fleet_mcp_servers",
            )
        else:
            console.print("  [dim]No MCP servers found[/dim]")

        # Integrations (workspace-owned only)
        integrations = mcp_migrator.list_integrations()
        if integrations:
            console.print(f"  Found {len(integrations)} integration(s)")
            _fleet_migrate_items(
                orchestrator, config, state, integrations,
                "fleet_integration", "integrations",
                lambda i: mcp_migrator.create_integration(i),
            )
        else:
            console.print("  [dim]No integrations found[/dim]")
    # --- Phase 5: Skills ---
    if not skip_skills:
        console.print("\n[bold]Fleet: Shared Skills[/bold]")
        skill_migrator = FleetSkillMigrator(
            orchestrator.source_client, orchestrator.dest_client, state, config
        )
        skills = skill_migrator.list_skills()
        if skills:
            console.print(f"  Found {len(skills)} skill(s)")

            def _migrate_skill(skill):
                if not skill.get("files"):
                    skill.update(skill_migrator.get_skill(skill.get("id", "")))
                return skill_migrator.create_skill(skill)

            _fleet_migrate_items(
                orchestrator, config, state, skills,
                "fleet_skill", "skills",
                _migrate_skill,
                id_mapping_key="fleet_skills",
            )
        else:
            console.print("  [dim]No skills found[/dim]")
    else:
        if not skip_agents:
            console.print(
                "[yellow]Warning: Skills skipped, agent skill references will be stripped.[/yellow]"
            )

    # --- Phase 6: Agents ---
    agent_id_map = {}
    if not skip_agents:
        console.print("\n[bold]Fleet: Agents[/bold]")
        agent_migrator = FleetAgentMigrator(
            orchestrator.source_client, orchestrator.dest_client, state, config
        )
        audiences = ("user",) if agents_owned_only else ("user", "tenant")
        agents = agent_migrator.list_agents(
            audiences=audiences,
            select=agents_selected or None,
        )
        if agents:
            console.print(f"  Found {len(agents)} agent(s)")
            console.print("  Fetching destination model catalog... ", end="")
            dest_model_ids = agent_migrator.list_dest_models()
            if dest_model_ids:
                console.print(f"[green]{len(dest_model_ids)} available[/green]")
            else:
                console.print("[yellow]could not fetch (model validation skipped)[/yellow]")

            # Learn every source agent's built-in tool server up front, so an
            # agent without its own tools_url still gets those rows fixed.
            agent_migrator.collect_source_tool_servers(agents)

            console.print("  Fetching destination workspace members... ", end="")
            dest_user_ids = _fetch_dest_user_ids(orchestrator)
            if dest_user_ids is not None:
                console.print(f"[green]{len(dest_user_ids)} members[/green]")
            else:
                console.print("[yellow]could not fetch (shared_users validation skipped)[/yellow]")

            created = 0
            with Progress(console=console) as progress:
                task = progress.add_task("Migrating agents...", total=len(agents))
                for agent_summary in agents:
                    agent_id = agent_summary.get("id", "")
                    name = agent_summary.get("name", "")
                    item_id = _ensure_state_item(
                        orchestrator, config, "fleet_agent", agent_id, name,
                    )
                    try:
                        _mark_state_item_started(orchestrator, item_id)
                        agent = agent_migrator.get_agent(agent_id)
                        dest_id = agent_migrator.create_agent(
                            agent,
                            id_mappings,
                            skip_skills=skip_skills,
                            dest_model_ids=dest_model_ids if dest_model_ids else None,
                            dest_user_ids=dest_user_ids,
                        )
                        if dest_id:
                            agent_id_map[agent_id] = dest_id
                            state.set_mapped_id("fleet_agents", agent_id, dest_id)
                            created += 1
                            _mark_state_item_completed(orchestrator, item_id, destination_id=dest_id)
                    except Exception as e:
                        _mark_state_item_failed(orchestrator, item_id, e)
                    progress.advance(task)
            console.print(f"  [green]{created} migrated[/green]")

            # --- Phase 7: Schedules (depends on agent mapping) ---
            if not skip_schedules:
                console.print("\n[bold]Fleet: Schedules[/bold]")
                schedule_migrator = FleetScheduleMigrator(
                    orchestrator.source_client, orchestrator.dest_client, state, config
                )
                all_schedules = []
                for src_agent_id, dest_agent_id in agent_id_map.items():
                    for schedule in schedule_migrator.list_schedules(src_agent_id):
                        all_schedules.append((dest_agent_id, schedule))
                if all_schedules:
                    created = 0
                    with Progress(console=console) as progress:
                        task = progress.add_task("Migrating schedules...", total=len(all_schedules))
                        for dest_agent_id, schedule in all_schedules:
                            item_id = _ensure_state_item(
                                orchestrator, config, "fleet_schedule",
                                schedule.get("id", ""), schedule.get("display_name", ""),
                            )
                            try:
                                _mark_state_item_started(orchestrator, item_id)
                                dest_id = schedule_migrator.create_schedule(dest_agent_id, schedule)
                                if dest_id:
                                    created += 1
                                    _mark_state_item_completed(orchestrator, item_id, destination_id=dest_id)
                            except Exception as e:
                                _mark_state_item_failed(orchestrator, item_id, e)
                            progress.advance(task)
                    console.print(f"  [green]{created} migrated[/green]")
                else:
                    console.print("  [dim]No schedules found[/dim]")

            # --- Phase 8: Triggers (depends on agent mapping) ---
            if not skip_triggers:
                console.print("\n[bold]Fleet: Triggers[/bold]")
                trigger_migrator = FleetTriggerMigrator(
                    orchestrator.source_client, orchestrator.dest_client, state, config
                )
                triggers = trigger_migrator.list_triggers()
                if triggers:
                    created = 0
                    with Progress(console=console) as progress:
                        task = progress.add_task("Migrating triggers...", total=len(triggers))
                        for trigger in triggers:
                            item_id = _ensure_state_item(
                                orchestrator, config, "fleet_trigger",
                                trigger.get("id", ""), trigger.get("name", ""),
                            )
                            try:
                                _mark_state_item_started(orchestrator, item_id)
                                dest_id = trigger_migrator.create_trigger(trigger, agent_id_map)
                                if dest_id:
                                    created += 1
                                    _mark_state_item_completed(orchestrator, item_id, destination_id=dest_id)
                            except Exception as e:
                                _mark_state_item_failed(orchestrator, item_id, e)
                            progress.advance(task)
                    console.print(f"  [green]{created} migrated[/green]")
                else:
                    console.print("  [dim]No triggers found[/dim]")
        else:
            console.print("  [dim]No agents found[/dim]")

    # --- Phase 9: Webhooks (independent of agents) ---
    if not skip_webhooks:
        console.print("\n[bold]Fleet: Webhooks[/bold]")
        webhook_migrator = FleetWebhookMigrator(
            orchestrator.source_client, orchestrator.dest_client, state, config
        )
        webhooks = webhook_migrator.list_webhooks()
        if webhooks:
            console.print(f"  Found {len(webhooks)} webhook(s)")
            _fleet_migrate_items(
                orchestrator, config, state, webhooks,
                "fleet_webhook", "webhooks",
                lambda w: webhook_migrator.create_webhook(w),
            )
        else:
            console.print("  [dim]No webhooks found[/dim]")

    # --- Phase 10: Usage limits (depends on agent mapping) ---
    if not skip_usage_limits:
        console.print("\n[bold]Fleet: Usage Limits[/bold]")
        limit_migrator = FleetUsageLimitMigrator(
            orchestrator.source_client, orchestrator.dest_client, state, config
        )
        limits = limit_migrator.list_limits()
        if limits:
            console.print(f"  Found {len(limits)} spend limit(s)")
            created = 0
            with Progress(console=console) as progress:
                task = progress.add_task("Migrating usage limits...", total=len(limits))
                for limit in limits:
                    item_id = _ensure_state_item(
                        orchestrator, config, "fleet_usage_limit",
                        limit.get("id", ""),
                        f"{limit.get('subject_type', '')}:{limit.get('subject_id', 'global')}",
                    )
                    try:
                        _mark_state_item_started(orchestrator, item_id)
                        dest_id = limit_migrator.create_limit(limit, agent_id_map)
                        if dest_id:
                            created += 1
                            _mark_state_item_completed(orchestrator, item_id, destination_id=dest_id)
                    except Exception as e:
                        _mark_state_item_failed(orchestrator, item_id, e)
                    progress.advance(task)
            console.print(f"  [green]{created} migrated[/green]")
        else:
            console.print("  [dim]No usage limits found[/dim]")

    orchestrator.state_manager.save()


@cli.command()
@ssl_option
@click.option("--skip-secrets", is_flag=True, help="Skip Fleet workspace secrets")
@click.option("--skip-auth-providers", is_flag=True, help="Skip Fleet auth providers")
@click.option("--skip-mcp-servers", is_flag=True, help="Skip MCP servers and integrations")
@click.option("--skip-skills", is_flag=True, help="Skip shared skills")
@click.option("--skip-agents", is_flag=True, help="Skip Fleet agents")
@click.option("--skip-schedules", is_flag=True, help="Skip agent schedules")
@click.option("--skip-triggers", is_flag=True, help="Skip triggers")
@click.option("--skip-webhooks", is_flag=True, help="Skip webhooks")
@click.option("--skip-usage-limits", is_flag=True, help="Skip spend limits")
@click.option("--skip-sandbox-policies", is_flag=True, help="Skip sandbox policies")
@click.option(
    "--agent",
    "agents_selected",
    multiple=True,
    help=(
        "Only migrate the agent(s) with this name or ID. Repeat the flag to "
        "select several. When omitted, all agents in scope are migrated. "
        "Schedules, triggers, and usage limits are scoped to the selected "
        "agents automatically."
    ),
)
@click.option(
    "--agents-owned-only",
    is_flag=True,
    help=(
        "Only migrate agents owned by or directly shared with the "
        "authenticated source user (Fleet 'user' audience), skipping "
        "workspace-shared agents owned by others."
    ),
)
@workspace_options
@click.pass_context
def fleet(
    ctx,
    skip_secrets,
    skip_auth_providers,
    skip_mcp_servers,
    skip_skills,
    skip_agents,
    skip_schedules,
    skip_triggers,
    skip_webhooks,
    skip_usage_limits,
    skip_sandbox_policies,
    agents_selected,
    agents_owned_only,
    source_workspace,
    dest_workspace,
    map_workspaces,
):
    """Migrate Fleet resources (agents, skills, MCP servers, etc.)."""
    config = ctx.obj["config"]
    state_manager = ctx.obj["state_manager"]

    display_banner()

    agents_selected = set(agents_selected)
    if skip_agents and (agents_selected or agents_owned_only):
        console.print(
            "[red]Error: --skip-agents cannot be combined with --agent or "
            "--agents-owned-only[/red]"
        )
        return

    if not ensure_config(config):
        return
    if not _confirm_cloud_import(config):
        return

    orchestrator = MigrationOrchestrator(config, state_manager)

    # Test connections
    console.print("Testing connections... ", end="")
    source_ok, dest_ok, source_error, dest_error = orchestrator.test_connections_detailed()
    if not source_ok:
        console.print("[red]✗ Source connection failed[/red]")
        if source_error:
            console.print(f"[red]  {source_error}[/red]")
        orchestrator.cleanup()
        return
    if not dest_ok:
        console.print("[red]✗ Destination connection failed[/red]")
        if dest_error:
            console.print(f"[red]  {dest_error}[/red]")
        orchestrator.cleanup()
        return
    console.print("[green]✓[/green]\n")

    # Resolve workspace context
    ws_result = _resolve_workspaces(
        orchestrator,
        source_workspace,
        dest_workspace,
        map_workspaces,
        non_interactive=config.migration.non_interactive,
    )
    if ws_result is _WS_ABORTED:
        ctx.exit(1)
        return
    if ws_result is _WS_CANCELLED:
        console.print("[yellow]Cancelled[/yellow]")
        orchestrator.cleanup()
        return

    ws_pairs = list(ws_result.workspace_mapping.items()) if ws_result else [(None, None)]

    for src_ws, dst_ws in ws_pairs:
        if src_ws and dst_ws:
            orchestrator.set_workspace_context(src_ws, dst_ws)
            console.print(f"\n[bold cyan]Workspace: {src_ws} -> {dst_ws}[/bold cyan]")

        _run_preflight(orchestrator, config, ["fleet"])

        _migrate_fleet_for_workspace(
            orchestrator,
            config,
            skip_secrets=skip_secrets,
            skip_auth_providers=skip_auth_providers,
            skip_mcp_servers=skip_mcp_servers,
            skip_skills=skip_skills,
            skip_agents=skip_agents,
            skip_schedules=skip_schedules,
            skip_triggers=skip_triggers,
            skip_webhooks=skip_webhooks,
            skip_usage_limits=skip_usage_limits,
            skip_sandbox_policies=skip_sandbox_policies,
            agents_selected=agents_selected,
            agents_owned_only=agents_owned_only,
        )

    if ws_result:
        orchestrator.clear_workspace_context()

    _display_resolution_summary(orchestrator)
    _exit_for_remediation_if_needed(ctx, config, orchestrator)
    orchestrator.cleanup()


@cli.command()
@click.option("--all", "select_all", is_flag=True, help="Migrate all contexts without selection prompts")
@click.option(
    "--agents-only",
    is_flag=True,
    help="Migrate only agent contexts (skip skills)",
)
@click.option(
    "--skills-only",
    is_flag=True,
    help="Migrate only skill contexts (skip agents)",
)
@click.option(
    "--same-instance",
    is_flag=True,
    help=(
        "Preserve source identifiers verbatim (linked repo commit pins). Use "
        "only when source and destination share the same backend; otherwise "
        "link pins are stripped so links resolve to the destination's latest "
        "commit of each linked repo."
    ),
)
@click.option(
    "--include-external",
    is_flag=True,
    help=(
        "Also migrate externally-sourced contexts (source=external, e.g. "
        "Agent Builder drafts with UUID handles). By default these are hidden "
        "to match the Context Hub UI, which lists only internal/authored "
        "contexts."
    ),
)
@click.option(
    "--latest-only",
    is_flag=True,
    help=(
        "Copy only each context's latest commit as a single fresh commit. By "
        "default the full source commit history is replayed so the destination "
        "reproduces the source's commit chain."
    ),
)
@click.option(
    "--no-tags",
    is_flag=True,
    help=(
        "Do not migrate commit tags. By default all commit tags (including the "
        "production/staging environment tags behind the Context Hub promote "
        "feature) are re-created on the destination pointing at the same commit."
    ),
)
@ssl_option
@workspace_options
@click.pass_context
def contexts(
    ctx,
    select_all,
    agents_only,
    skills_only,
    same_instance,
    include_external,
    latest_only,
    no_tags,
    source_workspace,
    dest_workspace,
    map_workspaces,
):
    """Migrate Context Hub agents and skills (full commit history by default)."""
    config = ctx.obj["config"]
    state_manager = ctx.obj["state_manager"]

    display_banner()

    if agents_only and skills_only:
        console.print("[red]Error: --agents-only and --skills-only are mutually exclusive[/red]")
        return

    if not ensure_config(config):
        return
    if not _confirm_cloud_import(config):
        return

    orchestrator = MigrationOrchestrator(config, state_manager)

    # Test connections
    console.print("Testing connections... ", end="")
    source_ok, dest_ok, source_error, dest_error = orchestrator.test_connections_detailed()
    if not source_ok:
        console.print("[red]✗ Source connection failed[/red]")
        if source_error:
            console.print(f"[red]  {source_error}[/red]")
        orchestrator.cleanup()
        return
    if not dest_ok:
        console.print("[red]✗ Destination connection failed[/red]")
        if dest_error:
            console.print(f"[red]  {dest_error}[/red]")
        orchestrator.cleanup()
        return
    console.print("[green]✓[/green]\n")

    ws_result = _resolve_workspaces(
        orchestrator,
        source_workspace,
        dest_workspace,
        map_workspaces,
        non_interactive=config.migration.non_interactive,
    )
    if ws_result is _WS_ABORTED:
        ctx.exit(1)
        return
    if ws_result is _WS_CANCELLED:
        console.print("[yellow]Cancelled[/yellow]")
        orchestrator.cleanup()
        return

    ws_pairs = list(ws_result.workspace_mapping.items()) if ws_result else [(None, None)]

    context_migrator = ContextHubMigrator(
        orchestrator.source_client,
        orchestrator.dest_client,
        None,
        config,
        same_instance=same_instance,
        include_external=include_external,
        include_all_commits=not latest_only,
        migrate_tags=not no_tags,
    )
    if same_instance:
        console.print("[dim]Same-instance mode: preserving linked repo commit pins verbatim[/dim]")
    if include_external:
        console.print("[dim]Including externally-sourced contexts (source=external)[/dim]")
    if latest_only:
        console.print("[dim]Latest-only mode: copying only each context's latest commit[/dim]")
    if no_tags:
        console.print("[dim]Skipping commit tags (--no-tags)[/dim]")

    include_agents = not skills_only
    include_skills = not agents_only

    for src_ws, dst_ws in ws_pairs:
        if src_ws and dst_ws:
            orchestrator.set_workspace_context(src_ws, dst_ws)
            console.print(f"\n[bold cyan]Workspace: {src_ws} -> {dst_ws}[/bold cyan]")

        console.print("\n[bold]Fetching contexts from source...[/bold]")
        try:
            context_list = context_migrator.list_contexts(
                include_agents=include_agents,
                include_skills=include_skills,
            )
        except Exception as e:
            console.print(f"[red]Failed to list contexts: {e}[/red]")
            continue

        if not context_list:
            console.print("[yellow]No contexts found[/yellow]")
            continue

        selected = _select_or_all(
            config,
            context_list,
            select_all=select_all or config.migration.non_interactive,
            title="Select Contexts to Migrate",
            columns=[
                {"key": "repo_handle", "title": "Handle", "width": 32},
                {"key": "repo_type", "title": "Type", "width": 8},
                {"key": "description", "title": "Description", "width": 48},
            ],
        )

        if not selected:
            console.print("[yellow]No contexts selected[/yellow]")
            continue

        console.print(f"\n[bold]Migrating {len(selected)} context(s)...[/bold]")
        _ensure_migration_session(orchestrator, config)
        context_migrator.state = orchestrator.state

        success_count = 0
        failed_items = []

        with Progress(console=console) as progress:
            task = progress.add_task("Migrating contexts...", total=len(selected))
            for summary in selected:
                item_id = _ensure_state_item(
                    orchestrator,
                    config,
                    "context",
                    summary["id"],
                    summary["repo_handle"],
                    metadata={"context": summary},
                )
                try:
                    _mark_state_item_started(orchestrator, item_id)
                    url = context_migrator.create_context(summary, item_id=item_id)
                    success_count += 1
                    _mark_state_item_completed(orchestrator, item_id, destination_id=url)
                except Exception as e:
                    failed_items.append((summary["repo_handle"], str(e)))
                    _mark_state_item_failed(orchestrator, item_id, e)
                progress.advance(task)

        console.print(f"Contexts: {success_count} migrated, {len(failed_items)} failed")
        if failed_items and config.migration.verbose:
            for name, err in failed_items:
                console.print(f"  [red]✗[/red] {name}: {err}")

    if ws_result:
        orchestrator.clear_workspace_context()

    _display_resolution_summary(orchestrator)
    _exit_for_remediation_if_needed(ctx, config, orchestrator)
    orchestrator.cleanup()


@cli.command()
@click.option("--project", "projects", multiple=True, help="Tracing project (session) name or ID; repeatable")
@click.option("--all", "select_all", is_flag=True, help="Migrate all tracing projects without selection prompts")
@click.option(
    "--since",
    required=True,
    help=(
        "Oldest trace to take, as an absolute stamp: 2026-08-27 or "
        "2026-08-27T18:00:00Z. Bounds a trace root's start_time. Absolute on "
        "purpose - a relative age denotes a different instant every time it is "
        "evaluated, which slides the whole window grid."
    ),
)
@click.option(
    "--until",
    required=True,
    help="Youngest trace to take, as an absolute stamp. Same form as --since.",
)
@click.option(
    "--window",
    "window_hours",
    type=float,
    default=24.0,
    show_default=True,
    help=(
        "Size in hours of one slice of the range. Fractions are fine (1.5). It "
        "bounds how much a prepare worker holds in memory and, for an archive, "
        "is the only control over file size - a heavy project wants ~1.7."
    ),
)
@click.option(
    "--max-field-bytes",
    type=int,
    default=25 * 1024 * 1024,
    show_default=True,
    help=(
        "Destination MAX_FIELD_SIZE_BYTES. Not advertised by the destination, so it must be "
        "supplied; a larger re-inlined payload is reported instead of being silently stubbed."
    ),
)
@click.option("--no-verify", is_flag=True, help="Skip the confirming re-query after ingest (the pre-diff still runs)")
@click.option("--verify-content-sample", type=int, default=100, show_default=True, help="Runs per window to content-check")
@click.option("--skip-attachments", is_flag=True, help="Migrate runs without their attachments (recorded as degraded)")
@click.option(
    "--compress-level",
    type=click.IntRange(1, 22),
    default=DEFAULT_COMPRESS_LEVEL,
    show_default=True,
    help=(
        "zstd level for the ingest body. 3 is nearly free; >=15 trades roughly "
        "30x the CPU for ~16% fewer bytes, worth it only when bandwidth-bound."
    ),
)
@click.option("--no-compress-upload", is_flag=True, help="Send the ingest body uncompressed")
@click.option(
    "--prefetch-windows",
    type=click.IntRange(1, 32),
    default=4,
    show_default=True,
    help=(
        "How many windows to retrieve concurrently. Ingest stays serial and in "
        "window order regardless. Peak memory is this many windows of payloads "
        "plus the one being written, so shrink --window if it is too much."
    ),
)
@click.option(
    "--to-archive",
    help=(
        "Write windows here as one .tar.zst per (project, window) instead of "
        "ingesting into a destination: a directory, or s3://bucket/prefix. "
        "Give every run its own location."
    ),
)
@click.option(
    "--from-archive",
    help="Replay window files from this directory or s3://bucket/prefix instead of the source deployment",
)
@click.option(
    "--allow-incomplete",
    is_flag=True,
    help="Replay a truncated (.partial) window file; without this such a file is refused. Local archives only",
)
@click.option("--s3-part-bytes", type=int, help="Multipart part size [env: MIGRATION_S3_PART_BYTES; default 8 MiB, S3 floor 5 MiB]")
@click.option("--s3-upload-concurrency", type=int, help="Parts in flight per window [env: MIGRATION_S3_UPLOAD_CONCURRENCY; default 4, measured optimum]")
@click.option("--s3-download-concurrency", type=int, help="Ranges in flight per window on replay [env: MIGRATION_S3_DOWNLOAD_CONCURRENCY; default 4]")
@click.option("--s3-download-chunk-bytes", type=int, help="Range size on replay [env: MIGRATION_S3_DOWNLOAD_CHUNK_BYTES; default 2 MiB]")
@click.option("--s3-endpoint-url", help="S3-compatible endpoint (MinIO/Ceph) [env: MIGRATION_S3_ENDPOINT_URL]. Redirects where trace data is written - it is printed in the settings table")
@click.option("--s3-sse", help="Server-side encryption: AES256 or aws:kms [env: MIGRATION_S3_SSE]")
@click.option("--s3-kms-key-id", help="KMS key for --s3-sse aws:kms [env: MIGRATION_S3_SSE_KMS_KEY_ID]")
@click.option("--s3-storage-class", help="e.g. STANDARD_IA [env: MIGRATION_S3_STORAGE_CLASS]")
@click.option("--map-projects", is_flag=True, help="Interactively map source projects to destination projects")
@click.option("--project-mapping", help='Headless project mapping: JSON object or file, {"src-id": "dest-id"}')
@click.option(
    "--restore-session-tier/--no-restore-session-tier",
    default=None,
    help="Restore each destination project's trace tier after verifying it. Defaults on when the source project was not long-lived.",
)
@click.option("--into-session-suffix", help="Migrate into a separate long-lived project named with this suffix, leaving the live one's tier alone")
@click.option("--emit-upgrade-list", type=click.Path(dir_okay=False), help="Leave project tiers alone and write (dest_session_id, trace_id, start_time) per trace for an operator upgrade")
@ssl_option
@workspace_options
@click.pass_context
def traces(
    ctx,
    projects,
    select_all,
    since,
    until,
    window_hours,
    max_field_bytes,
    no_verify,
    verify_content_sample,
    skip_attachments,
    compress_level,
    no_compress_upload,
    prefetch_windows,
    to_archive,
    from_archive,
    allow_incomplete,
    s3_part_bytes,
    s3_upload_concurrency,
    s3_download_concurrency,
    s3_download_chunk_bytes,
    s3_endpoint_url,
    s3_sse,
    s3_kms_key_id,
    s3_storage_class,
    map_projects,
    project_mapping,
    restore_session_tier,
    into_session_suffix,
    emit_upgrade_list,
    source_workspace,
    dest_workspace,
    map_workspaces,
):
    """Migrate long-lived traces between deployments.

    Run IDs and timestamps are preserved verbatim; tracing projects (sessions)
    are mapped. Stateless: there is no resume, just re-run the command.
    Run `model-pricing` first so migrated runs' costs are computed against the
    right price map.

    Self-hosted destinations only in practice. Writing historical timestamps
    needs the destination's ingest time-window enforcement to be warn-only
    (V1_INGEST_ENFORCE_TIME_WINDOW_EXCLUDED_ORGS, which defaults to ["*"] and
    is a deployment-level setting). On LangChain-managed SaaS that list is an
    allowlist you cannot configure, so only about the last 24 hours of traces
    are accepted and the pre-flight canary stops with
    historical_ingest_rejected. Exporting out of SaaS with --to-archive is
    unaffected. See the README limitation for details.
    """
    config = ctx.obj["config"]
    state_manager = ctx.obj["state_manager"]

    display_banner()
    if to_archive and from_archive:
        console.print("[red]Error: --to-archive and --from-archive are mutually exclusive[/red]")
        ctx.exit(1)
        return
    if from_archive and map_workspaces:
        console.print(
            "[red]Error: --map-workspaces has no source deployment to map from on a "
            "replay; pass --source-workspace (which part of the archive) and "
            "--dest-workspace (where it goes)[/red]"
        )
        ctx.exit(1)
        return
    if to_archive and (into_session_suffix or emit_upgrade_list):
        console.print("[red]Error: --to-archive writes no destination, so project-tier options do not apply[/red]")
        ctx.exit(1)
        return
    archive = to_archive or from_archive
    # The flags take a plain string now that they accept s3:// URLs, so the
    # path checks Click used to make have to happen here for local ones.
    if archive and not is_s3(archive):
        location = Path(archive)
        if location.exists() and not location.is_dir():
            console.print(f"[red]Error: {archive} is not a directory[/red]")
            ctx.exit(1)
            return
        if from_archive and not location.is_dir():
            console.print(f"[red]Error: --from-archive {archive} does not exist[/red]")
            ctx.exit(1)
            return
    if is_s3(archive):
        if allow_incomplete:
            # An incomplete multipart upload is not a readable object: there is
            # no s3 equivalent of a .partial file to salvage.
            console.print(
                "[red]Error: --allow-incomplete is local-only. An interrupted s3 window "
                "leaves an aborted upload, not a readable partial object[/red]"
            )
            ctx.exit(1)
            return
        try:
            s3_config = S3Config.from_env(
                part_bytes=s3_part_bytes,
                upload_concurrency=s3_upload_concurrency,
                download_concurrency=s3_download_concurrency,
                download_chunk_bytes=s3_download_chunk_bytes,
                endpoint_url=s3_endpoint_url,
                sse=s3_sse,
                sse_kms_key_id=s3_kms_key_id,
                storage_class=s3_storage_class,
            ).validate(MAX_WINDOW_BYTES).size_pool(prefetch_windows * (s3_upload_concurrency or 4))
        except (ValueError, ArchiveError) as exc:
            console.print(f"[red]Error: {exc}[/red]")
            ctx.exit(1)
            return
        for note in s3_config.notes:
            console.print(f"[yellow]note:[/yellow] {note}")
    elif any((s3_part_bytes, s3_upload_concurrency, s3_download_concurrency,
              s3_download_chunk_bytes, s3_endpoint_url, s3_sse, s3_kms_key_id,
              s3_storage_class)):
        console.print("[yellow]note:[/yellow] --s3-* options are ignored unless the archive is an s3:// location")
        s3_config = None
    else:
        s3_config = None
    store_kwargs = s3_config.store_kwargs() if s3_config else {}

    # An archive mode uses one deployment. Pointing the unused side at the one
    # in play means the shared validation, credential prompt and workspace
    # discovery all keep working without ever requiring or contacting a
    # deployment this run has no business touching. Unconditional: a configured
    # destination is still not a destination an export writes to.
    if to_archive:
        config.destination.api_key = config.source.api_key
        config.destination.base_url = config.source.base_url
        dest_workspace = dest_workspace or source_workspace
    elif from_archive:
        config.source.api_key = config.destination.api_key
        config.source.base_url = config.destination.base_url
    if not ensure_config(config):
        return
    if not to_archive and not _confirm_cloud_import(config):
        return

    try:
        range_start, range_end = _parse_stamp(since, "--since"), _parse_stamp(until, "--until")
    except ValueError as exc:
        console.print(f"[red]Error: {exc}[/red]")
        ctx.exit(1)
        return
    if range_start >= range_end:
        console.print("[red]Error: --since must be earlier than --until[/red]")
        ctx.exit(1)
        return

    project_id_map = _load_project_mapping_arg(project_mapping)
    if project_id_map is _PROJECT_MAPPING_ERROR:
        ctx.exit(1)
        return

    orchestrator = MigrationOrchestrator(config, state_manager)

    # An archive mode uses one deployment: an export never writes to a
    # destination, a replay never reads from a source. Requiring or contacting
    # the unused side would make an offline mode need credentials it never uses.
    console.print("Testing connections... ", end="")
    sides = []
    if not from_archive:
        sides.append(("Source", orchestrator.source_client))
    if not to_archive:
        sides.append(("Destination", orchestrator.dest_client))
    for label, client in sides:
        ok, error = client.test_connection()
        if not ok:
            reason = error or "No error details available"
            console.print(f"[red]✗ {label} connection failed: {escape(reason)}[/red]")
            console.print("[dim]Run with -v before 'traces' for request details.[/dim]")
            orchestrator.cleanup()
            ctx.exit(1)
            return
    console.print("[green]✓[/green]\n")

    # Resolved before the workspace resolver, which refuses one side without
    # the other - a replay only ever gets told the destination.
    archive_workspace = None
    if from_archive:
        try:
            archive_workspace, source_workspace = _archive_replay_workspaces(
                from_archive, source_workspace, dest_workspace,
                allow_incomplete=allow_incomplete, store_kwargs=store_kwargs,
            )
        except ArchiveError as exc:
            console.print(f"[red]Error: {exc}[/red]")
            orchestrator.cleanup()
            ctx.exit(1)
            return
        if archive_workspace:
            console.print(f"[dim]Archive workspace: {archive_workspace}[/dim]")

    if from_archive and not dest_workspace:
        # A replay has no source deployment to map *from*, so the source->dest
        # mapping TUI does not apply - it would offer the destination as both
        # sides and wait for an answer. The destination is either unambiguous
        # or has to be named.
        available = _list_workspaces(orchestrator.dest_client)
        if len(available) > 1:
            console.print(
                f"[red]Error: the destination has {len(available)} workspaces; pass "
                "--dest-workspace to say which one to replay into[/red]"
            )
            orchestrator.cleanup()
            ctx.exit(1)
            return
        ws_result = None
    else:
        ws_result = _resolve_workspaces(
            orchestrator, source_workspace, dest_workspace, map_workspaces,
            non_interactive=config.migration.non_interactive,
        )
    if ws_result is _WS_ABORTED:
        ctx.exit(1)
        return
    if ws_result is _WS_CANCELLED:
        console.print("[yellow]Cancelled[/yellow]")
        orchestrator.cleanup()
        return

    ws_pairs = list(ws_result.workspace_mapping.items()) if ws_result else [(None, None)]

    # A workspace *mapping* cannot say which part of an archive goes where, so
    # every pair would replay all of it. One pair at a time.
    if from_archive and len(ws_pairs) > 1:
        console.print(
            f"[red]Error: a replay covers one workspace pair at a time, got "
            f"{len(ws_pairs)}. Re-run with an explicit --source-workspace (which part "
            "of the archive) and --dest-workspace (where it goes).[/red]"
        )
        orchestrator.cleanup()
        ctx.exit(1)
        return

    # Run identity on the destination is (tenant, session, start_time, id), so
    # re-ingesting preserved IDs into the same tenant duplicates rather than
    # replaces - whatever the session mapping says. Cross-workspace on one
    # deployment is fine.
    # Only applies when the *source deployment* is being read: an export writes
    # no destination, and a replay reads a directory.
    if not (to_archive or from_archive) and _is_same_deployment(config) and any(
        src == dst for src, dst in ws_pairs
    ):
        console.print(
            "[red]Refusing to migrate traces into the same deployment and workspace they were read from.[/red]\n"
            "[red]Runs keep their original IDs, so the destination would duplicate or overwrite the source.[/red]"
        )
        orchestrator.cleanup()
        ctx.exit(1)
        return

    _ensure_migration_session(orchestrator, config)
    upgrade_rows = []
    session_reports = []
    fidelity_notes = set()
    failed_projects = []
    interrupted = False
    archives_written = archives_skipped = 0
    archive_bytes = archive_source_bytes = 0

    for src_ws, dst_ws in ws_pairs:
        if interrupted:
            console.print("[yellow]Stopped; remaining workspace pairs were not started[/yellow]")
            break
        if src_ws and dst_ws:
            orchestrator.set_workspace_context(src_ws, dst_ws)
            console.print(f"\n[bold cyan]Workspace: {src_ws} -> {dst_ws}[/bold cyan]")

        archive_sink = (
            ArchiveSink(
                to_archive,
                compress_level=compress_level,
                dry_run=config.migration.dry_run,
                workspace=_source_workspace_ref(orchestrator, src_ws),
                **store_kwargs,
            )
            if to_archive
            else None
        )
        archive_source = (
            ArchiveSource(
                from_archive,
                allow_incomplete=allow_incomplete,
                range_start=range_start,
                range_end=None,
                workspace=archive_workspace,
                **store_kwargs,
            )
            if from_archive
            else None
        )
        migrator = TraceMigrator(
            orchestrator.source_client,
            orchestrator.dest_client,
            orchestrator.state,
            config,
            range_start=range_start,
            range_end=range_end,
            window_hours=window_hours,
            max_field_bytes=max_field_bytes,
            # An export has no destination to confirm against or compare with;
            # verification belongs to replay, where one can answer.
            verify=not (no_verify or to_archive),
            verify_content_sample=0 if to_archive else verify_content_sample,
            skip_attachments=skip_attachments,
            restore_session_tier=restore_session_tier,
            into_session_suffix=into_session_suffix,
            emit_upgrade_list=emit_upgrade_list,
            compress_level=None if no_compress_upload else compress_level,
            prefetch_windows=prefetch_windows,
            run_sink=archive_sink,
            run_source=archive_source,
            project_id_map=project_id_map
            or _workspace_scoped_project_id_map(orchestrator, ws_result, src_ws)
            or (build_project_id_mapping_tui(orchestrator.source_client, orchestrator.dest_client) if map_projects else None),
        )
        if archive_source is not None:
            # Deferred: a replayed window is re-batched and compiled against the
            # live destination, which is the migrator this source was handed to.
            archive_source.bind(migrator)
            # --since / --until select *which* archived windows are replayed.
            # That is the lever for a destination that only accepts a recent
            # ingest window.
            archive_source.range_start = migrator.resolved_range_start()
            archive_source.range_end = migrator.walk_end()
        _print_trace_preflight(
            migrator, config, window_hours, max_field_bytes, no_verify, into_session_suffix,
            to_archive=to_archive, from_archive=from_archive, s3_config=s3_config,
            projects=len(projects) or None,
        )

        try:
            # An export writes no runs anywhere, so there is no ingest window to
            # prove and no scratch project to create.
            if not to_archive:
                migrator.canary()
        except Exception as exc:
            # Any pre-flight failure, not just a refused timestamp: a 403 on the
            # scratch project used to escape as a raw traceback with no recorded
            # outcome.
            console.print(f"[red]Pre-flight failed: {exc}[/red]")
            console.print("[red]Nothing was migrated.[/red]")
            if not isinstance(exc, TracePreflightError):
                migrator.record_issue(
                    "blocked",
                    "trace_preflight_failed",
                    f"Pre-flight failed before any run was migrated: {str(exc)[:200]}",
                    evidence={"error": str(exc)[:500]},
                )
            _display_resolution_summary(orchestrator)
            orchestrator.cleanup()
            ctx.exit(1)
            return

        try:
            selected = _select_trace_sessions(config, migrator, projects, select_all)
        except Exception as e:
            # Not a skip: an explicitly named project that could not be
            # resolved must not exit zero looking like a clean no-op run.
            console.print(f"[red]Failed to resolve tracing projects: {e}[/red]")
            if projects:
                orchestrator.cleanup()
                ctx.exit(1)
                return
            continue
        if projects and not selected:
            console.print("[red]None of the requested --project values resolved to a tracing project[/red]")
            orchestrator.cleanup()
            ctx.exit(1)
            return
        if not selected:
            console.print("[yellow]No tracing projects selected[/yellow]")
            continue

        if archive_sink is not None:
            # Resolved once for the whole run, and recorded in every manifest, so
            # "meant to cover 180 days, stopped at day 47" is distinguishable
            # from "meant to cover 47 days". A resumed run legitimately writes a
            # later range_end, and the latest one is the authoritative target.
            archive_sink.intent = {
                "range_start": migrator.resolved_range_start().isoformat(),
                "range_end": migrator.walk_end().isoformat(),
                "window_hours": window_hours,
                "projects": sorted(_trace_session_label(s) for s in selected),
            }

        try:
            with migrator.graceful_stop():
                _run_trace_projects(
                    ctx, orchestrator, config, migrator, selected,
                    session_reports, failed_projects,
                    verified=not (no_verify or to_archive) and not config.migration.dry_run,
                    to_archive=to_archive,
                )
        except KeyboardInterrupt:
            console.print("\n[yellow]Abandoned.[/yellow]")
            interrupted = True
        finally:
            interrupted = interrupted or migrator.stop_requested
            if archive_sink is not None:
                for removed in archive_sink.discard_staged():
                    console.print(f"[yellow]Discarded incomplete window {removed}[/yellow]")
                archives_written += len(archive_sink.written)
                archives_skipped += migrator.skipped_windows
                # A dry run encodes for real, so it can report the size and
                # ratio an actual export would produce.
                archive_bytes += archive_sink.projected_bytes
                archive_source_bytes += archive_sink.source_bytes

        upgrade_rows.extend(migrator.upgrade_rows)
        fidelity_notes |= migrator.fidelity_reduced

    if ws_result:
        orchestrator.clear_workspace_context()

    if emit_upgrade_list and upgrade_rows:
        _write_upgrade_list(emit_upgrade_list, upgrade_rows)

    _print_trace_summary(session_reports, fidelity_notes, no_verify, failed_projects)
    if to_archive:
        verb = "would be written" if config.migration.dry_run else "written"
        measured = ""
        if config.migration.dry_run and archive_bytes:
            ratio = f", {archive_source_bytes / archive_bytes:.1f}x" if archive_bytes else ""
            measured = f" ({_human_bytes(archive_bytes)} compressed{ratio})"
        console.print(
            f"Archive: {archives_written} window file(s) {verb}{measured}, "
            f"{archives_skipped} already captured and skipped, under {to_archive}"
        )
    if to_archive and (interrupted or failed_projects):
        _print_archive_resume(
            to_archive, projects,
            window_hours=window_hours, since=since, until=until,
            compress_level=compress_level,
            prefetch_windows=prefetch_windows,
            source_workspace=source_workspace, captured=archives_written,
        )
    _display_resolution_summary(orchestrator)
    _exit_for_remediation_if_needed(ctx, config, orchestrator)
    orchestrator.cleanup()
    if interrupted:
        ctx.exit(130)
    if failed_projects:
        ctx.exit(1)


def _source_workspace_ref(orchestrator, workspace_id):
    """``{"id", "name"}`` for the source workspace an archive is filed under.

    The name is what the operator reads, so a failure to resolve it must not
    stop an export: it degrades to the ID, and then to nothing at all on a
    deployment with no workspace endpoint.
    """
    try:
        workspaces = _list_workspaces(orchestrator.source_client)
    except Exception:
        workspaces = []
    if workspace_id:
        match = next((w for w in workspaces if str(w.get("id")) == str(workspace_id)), None)
        return {"id": str(workspace_id), "name": get_workspace_name(match) if match else None}
    # No explicit --source-workspace: unambiguous only when there is one.
    if len(workspaces) == 1:
        return {"id": str(workspaces[0].get("id")), "name": get_workspace_name(workspaces[0])}
    return None


def _run_trace_projects(
    ctx, orchestrator, config, migrator, selected, session_reports, failed_projects,
    *, verified: bool, to_archive=None,
) -> None:
    """Migrate each selected project, recording every outcome.

    Extracted from ``traces`` so the graceful-stop context and the archive's
    ``.partial`` cleanup can wrap the whole loop without reindenting it.
    """
    for source_session in selected:
        label = _trace_session_label(source_session)
        console.print(f"\n[bold]{label}[/bold] ({source_session['id']})")
        # The migrator is shared across every project in this workspace pair,
        # so its window counters are running totals; each project reports the
        # delta it is responsible for.
        before = (migrator.windows_scanned, migrator.windows_empty, migrator.skipped_windows)
        try:
            report = migrator.migrate_session(source_session)
        except KeyboardInterrupt:
            raise
        except Exception as exc:
            # Not just printed: a project that failed must leave a blocked
            # outcome behind and fail the exit code, or a run that migrated
            # nothing looks indistinguishable from a clean one.
            blocked = isinstance(exc, TracePreflightError)
            console.print(f"  [red]{'blocked' if blocked else 'failed'}: {exc}[/red]")
            if isinstance(exc, RateLimitError):
                console.print(
                    "  [yellow]the source kept rate-limiting us; lower --prefetch-windows "
                    "and re-run - captured windows are skipped[/yellow]"
                )
            failed_projects.append((label, str(exc)))
            _record_trace_session_failure(
                orchestrator, config, migrator, source_session,
                "trace_session_blocked" if blocked else "trace_session_failed", exc,
            )
            continue
        if report is None:
            console.print("  [yellow]skipped: supply an explicit --project-mapping for this project[/yellow]")
            failed_projects.append((label, "unresolved destination project"))
            continue
        for reason in migrator.blocked_reasons:
            console.print(f"  [red]blocked:[/red] {reason}")
        del migrator.blocked_reasons[:]
        session_reports.append((source_session.get("name"), report))
        _record_trace_session_outcome(
            orchestrator, config, migrator, source_session, report, archive=to_archive
        )
        _print_trace_reconciliation(
            report, migrator.batch_limits()[0], verified=verified,
            scanned=migrator.windows_scanned - before[0],
            empty=migrator.windows_empty - before[1],
            skipped=migrator.skipped_windows - before[2],
        )


# Only parameters that differ from these end up in a printed resume command, so
# the line stays short enough to copy.
_TRACE_DEFAULTS = {
    "--window": 24.0, "--compress-level": DEFAULT_COMPRESS_LEVEL, "--prefetch-windows": 4,
}


def _print_archive_resume(archive, projects, *, captured: int, **params) -> None:
    """Say exactly how to continue an interrupted export.

    Rebuilt from an allow-list of parameters, never echoed from ``sys.argv``:
    ``--api-key`` exists as a flag on this CLI, so the raw invocation can carry
    a live credential into a terminal, a CI log, or a scrollback that outlives
    the session. Credentials come from the environment on the resumed run, as
    they did on the first.

    The command is the *same* command - a window whose file is already on disk
    is skipped - so there is no stamp to substitute and nothing to clean up.
    """
    parts = ["langsmith-migrator traces", f"--to-archive {shlex.quote(str(archive))}"]
    parts += [f"--project {shlex.quote(str(name))}" for name in projects]
    for flag, key in (
        ("--window", "window_hours"), ("--since", "since"), ("--until", "until"),
        ("--compress-level", "compress_level"), ("--prefetch-windows", "prefetch_windows"),
        ("--source-workspace", "source_workspace"),
    ):
        value = params.get(key)
        if value in (None, "", _TRACE_DEFAULTS.get(flag)):
            continue
        parts.append(f"{flag} {shlex.quote(str(value))}")
    if captured:
        console.print(f"\n[yellow]Interrupted after {captured} window file(s).[/yellow]")
    else:
        console.print("\n[yellow]Interrupted: 0 windows captured.[/yellow]")
    console.print("To continue, re-run the same command - captured windows are skipped:")
    console.print("  [bold]" + " \\\n    ".join(parts) + "[/bold]")


def _select_trace_sessions(config: Config, migrator, projects, select_all: bool) -> list:
    """Resolve ``--project`` (name or ID), else offer the TUI over all projects.

    A project given by ID is fetched directly. Enumerating every tracing
    project on a busy deployment takes minutes, and naming one is the common
    case for a trace migration.
    """
    if migrator.run_source is not migrator:
        # An archive's project list is a directory listing, so name/ID selection
        # is a filter over it rather than a lookup against a deployment.
        available = migrator.run_source.sessions()
        if not projects:
            if len(available) == 1:
                console.print(f"[dim]Using only project: {available[0].get('name')}[/dim]")
                return available
            return _select_or_all(
                config, available, select_all=select_all,
                title="Select Archived Projects to Replay",
                columns=[
                    {"key": "name", "title": "Project", "width": 44},
                    {"key": "id", "title": "ID", "width": 38},
                ],
            )
        wanted = {str(v) for v in projects}
        chosen = [s for s in available if str(s["id"]) in wanted or str(s.get("name")) in wanted]
        for missing in wanted - {str(s["id"]) for s in chosen} - {str(s.get("name")) for s in chosen}:
            console.print(f"[yellow]No archived project matched '{missing}'[/yellow]")
        return chosen
    if projects:
        chosen = []
        for value in projects:
            session, reason = migrator.find_source_session(value)
            if session:
                chosen.append(session)
            elif reason == "ambiguous":
                console.print(
                    f"[yellow]More than one source tracing project is named '{value}'; "
                    f"pass its ID instead[/yellow]"
                )
            else:
                console.print(f"[yellow]No source tracing project matched '{value}'[/yellow]")
        return chosen
    available = migrator.list_source_sessions()
    if len(available) == 1:
        console.print(f"[dim]Using only project: {available[0].get('name')}[/dim]")
        return available
    return _select_or_all(
        config,
        available,
        select_all=select_all,
        title="Select Tracing Projects to Migrate",
        columns=[
            {"key": "name", "title": "Project", "width": 44},
            {"key": "trace_tier", "title": "Tier", "width": 12},
            {"key": "id", "title": "ID", "width": 38},
        ],
    )


def _human_bytes(size: float) -> str:
    for unit in ("B", "KiB", "MiB", "GiB"):
        if size < 1024 or unit == "GiB":
            return f"{size:,.0f} {unit}" if unit == "B" else f"{size:,.1f} {unit}"
        size /= 1024
    return f"{size:,.1f} GiB"


def _human_duration(hours: float) -> str:
    """``0.24`` -> ``14m24s``. str(timedelta) would say ``0:14:24``."""
    total = int(round(hours * 3600))
    if total <= 0:
        return "0s"
    d, rem = divmod(total, 86400)
    h, rem = divmod(rem, 3600)
    m, sec = divmod(rem, 60)
    return "".join(f"{v}{u}" for v, u in ((d, "d"), (h, "h"), (m, "m"), (sec, "s")) if v)


def _print_trace_preflight(
    migrator, config, window_hours, max_field_bytes, no_verify, into_session_suffix,
    *, to_archive=None, from_archive=None, projects=None, s3_config=None,
):
    """Report the destination's configuration before writing anything."""
    max_runs, max_bytes = migrator.batch_limits()
    table = Table(title="Destination pre-flight", show_header=True)
    table.add_column("Setting")
    table.add_column("Value")
    table.add_column("Source")
    table.add_row("Batch runs per request", str(max_runs), "GET /info (BATCH_INGEST_SIZE_LIMIT)")
    table.add_row("Batch bytes per request", f"{max_bytes:,}", "GET /info (BATCH_INGEST_SIZE_LIMIT_BYTES)")
    table.add_row("Max field bytes", f"{max_field_bytes:,}", "--max-field-bytes (not advertised by the destination)")
    table.add_row(
        "Range / window",
        f"{migrator.resolved_range_start().isoformat()} ->\n{migrator.walk_end().isoformat()}\n"
        f"window {window_hours:g}h = {_human_duration(window_hours)}",
        "--since / --until / --window",
    )
    table.add_row("Trace tier", "longlived" if not migrator.emit_upgrade_list else "left as-is (--emit-upgrade-list)", "destination session")
    table.add_row(
        "Ingest compression",
        f"zstd level {migrator.compress_level}" if migrator.compress_level else "off",
        migrator.compress_unavailable or "--compress-level / --no-compress-upload",
    )
    table.add_row("Page size", f"{migrator._page_limit['source']:,} runs", "/runs/query (lowered if capped)")
    table.add_row(
        "Window prefetch",
        (
            f"{migrator.prefetch_windows} concurrent\n"
            f"up to {migrator.prefetch_windows + 1} windows resident"
            if migrator.prefetch_windows > 1
            else "serial"
        ),
        "--prefetch-windows (ingest stays serial and in order)",
    )
    if to_archive:
        table.add_row("Archive", str(to_archive), "--to-archive (no destination is written)")
        table.add_row("Archive compression", f"zstd level {migrator.run_sink.compress_level}", "--compress-level")
    if from_archive:
        table.add_row("Replaying from", str(from_archive), "--from-archive (the source deployment is not read)")
    if s3_config:
        # Printed so a run records what it was tuned to, and - for the endpoint
        # - where the data actually went. A benchmark result a week later cannot
        # be attributed to a configuration that was never written down.
        table.add_row(
            "S3 transfer",
            f"part {s3_config.part_bytes // 1024**2} MiB x {s3_config.upload_concurrency} up\n"
            f"range {s3_config.download_chunk_bytes // 1024**2} MiB x "
            f"{s3_config.download_concurrency} down\n"
            f"pool {s3_config.max_pool_connections}"
            + (f"\nSSE {s3_config.sse}" if s3_config.sse else "")
            + (f"\nclass {s3_config.storage_class}" if s3_config.storage_class else ""),
            "--s3-* / MIGRATION_S3_*",
        )
        table.add_row(
            "S3 endpoint",
            s3_config.endpoint_url or "aws (default)",
            "--s3-endpoint-url" if s3_config.endpoint_url else "",
        )
    console.print(table)
    if to_archive:
        range_hours = (migrator.walk_end() - migrator.resolved_range_start()).total_seconds() / 3600
        files = projected_file_count(range_hours, window_hours, projects or 1)
        console.print(f"[dim]Projected window files: ~{files:,} ({_human_duration(window_hours)} each)[/dim]")
        if files > 100_000:
            suggested = range_hours * (projects or 1) / 100_000
            console.print(
                f"[yellow]That is a lot of files for one filesystem. --window {suggested:.3g} "
                f"would keep it under 100,000. Continuing anyway.[/yellow]"
            )
        console.print(
            "[yellow]An archive is plaintext trace data - inputs, outputs and attachments - with "
            "no encryption at rest. Window files are 0o600 and each project's own "
            "directory 0o700; parents the tool creates get your umask.[/yellow]"
        )
    if config.migration.dry_run:
        console.print("[yellow]Dry run: no session creation, no canary, no ingest[/yellow]")
    if no_verify:
        console.print("[yellow]--no-verify: runs are reported as ingested, not verified; the completeness guarantee is off[/yellow]")
    if into_session_suffix:
        console.print(f"[dim]Migrating into separate projects suffixed '{into_session_suffix}'[/dim]")


def _record_trace_session_outcome(
    orchestrator, config, migrator, source_session, report, *, archive=None
) -> None:
    """One state item per project, carrying its reconciliation.

    Deliberately not one per run: state is rewritten on every update, and the
    per-run detail is already in the reconciliation counts.
    """
    item_id = _trace_item_id(orchestrator, config, source_session,
                             metadata={"dest_session_id": report.dest_session_id})
    evidence = {
        "source_total": report.source_total,
        "ingested": report.ingested,
        "already_present": report.already_present,
        "degraded": report.degraded,
        "blocked": report.blocked,
        "dest_session_id": report.dest_session_id,
    }
    if config.migration.dry_run:
        # A preview wrote nothing, so it has no terminal outcome to claim.
        return
    if report.blocked:
        migrator.mark_blocked(item_id, "run_not_ingested", next_action="", evidence=evidence)
    elif archive:
        # Nothing reached a destination, so this is neither a verified migration
        # nor an export awaiting a manual apply - the latter reads as
        # remediation and would fail a clean export's exit code.
        migrator.mark_captured(
            item_id,
            "archived_with_reduced_fidelity" if report.degraded else "archived_to_file",
            export_path=str(archive), degraded=bool(report.degraded), evidence=evidence,
        )
    elif report.degraded:
        migrator.mark_degraded(item_id, "migrated_with_reduced_fidelity", evidence=evidence)
    else:
        migrator.mark_migrated(item_id, evidence=evidence)


def _trace_session_label(source_session) -> str:
    return source_session.get("name") or str(source_session["id"])


def _trace_item_id(orchestrator, config, source_session, metadata=None):
    return _ensure_state_item(
        orchestrator,
        config,
        "trace_session",
        str(source_session["id"]),
        _trace_session_label(source_session),
        metadata=metadata,
    )


def _record_trace_session_failure(orchestrator, config, migrator, source_session, code, exc) -> None:
    """Persist a blocked outcome so remediation and the exit code can see it."""
    migrator.mark_blocked(
        _trace_item_id(orchestrator, config, source_session),
        code,
        next_action="",  # the tool reports what happened, not what to do about it
        evidence={"error": str(exc)[:500]},
    )


def _print_trace_reconciliation(
    report, batch_runs: int, verified: bool = True, *, scanned: int = 0, empty: int = 0, skipped: int = 0
) -> None:
    console.print(
        f"  source {report.source_total} = ingested {report.ingested}"
        f" + already present {report.already_present}"
        f" + degraded {report.degraded} + blocked {report.blocked}"
        + (f"  [dim](destination also holds {report.extra_on_dest} run(s) the source did not)[/dim]" if report.extra_on_dest else "")
    )
    # Says what the requests were for. Without it a project with nothing in it
    # reports "source 0" after a run of unexplained POSTs, and the only way to
    # learn that each was one window's scan is to count them by hand.
    if scanned or skipped:
        parts = [f"{scanned} window(s) scanned"]
        if empty:
            parts.append(f"{empty} empty" + (" (project had no runs in range)" if empty == scanned else ""))
        if skipped:
            parts.append(f"{skipped} already captured")
        console.print(f"  [dim]{', '.join(parts)}[/dim]")
    _print_trace_watermark(report, batch_runs, verified)


def _parse_stamp(value: str, flag: str):
    """Parse a range bound as an ISO date or datetime; naive is read as UTC.

    Only the lower bound is required to be in the past: an upper bound beyond
    now simply selects everything written so far, and refusing it would make
    "up to the present" unexpressible.
    """
    import datetime as _dt

    try:
        stamp = _dt.datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        raise ValueError(f"{flag} is not an ISO date/datetime: {value!r}") from None
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=_dt.timezone.utc)
    if flag == "--since" and stamp >= _dt.datetime.now(_dt.timezone.utc):
        raise ValueError(f"{flag} must be in the past, got {stamp.isoformat()}")
    return stamp


def _print_trace_watermark(report, batch_runs: int, verified: bool = True) -> None:
    """Report the confirmed-complete span, and how to resume from it.

    The resume point is the *latest* verified run, pulled back by the time one
    ingest batch occupied: enough overlap that a boundary run cannot be
    skipped, without re-walking the whole verified span. The overlap is sized
    from the observed run density rather than guessed, and falls back to the
    earliest timestamp when the whole span is smaller than one batch.
    """
    if not report.earliest:
        # Only explain a *fidelity* reason here. With --dry-run or --no-verify
        # there is simply nothing verified, and the run already said so at the
        # top - claiming "degraded or blocked runs" would send the operator
        # looking for problems that do not exist.
        if report.source_total and verified:
            console.print(
                "  [yellow]no verified watermark: this project had degraded or blocked runs, "
                "so no span can be claimed complete[/yellow]"
            )
        return
    import datetime as _dt

    earliest = _dt.datetime.fromisoformat(report.earliest)
    latest = _dt.datetime.fromisoformat(report.latest)
    fraction = 1.0
    if report.verified_runs > batch_runs:
        fraction = batch_runs / report.verified_runs
    resume = latest - (latest - earliest) * fraction
    console.print(
        f"  verified complete from [bold]{report.earliest}[/bold] to {report.latest} "
        f"({report.verified_runs} run(s))"
    )
    overlap = "the whole span" if fraction == 1.0 else f"~{batch_runs} run(s), one ingest batch"
    console.print(f"  [dim]to continue from here: --since {resume.isoformat()} (redoing {overlap})[/dim]")


def _print_trace_summary(session_reports, fidelity_notes, no_verify, failed_projects=()) -> None:
    for name, err in failed_projects:
        console.print(f"[red]x[/red] {name} did not migrate: {err[:160]}")
    if not session_reports:
        console.print("\n[yellow]No traces migrated[/yellow]")
        return
    table = Table(title="Trace migration", show_header=True)
    for column in (
        "Project", "Source", "Ingested", "Already present", "Degraded", "Blocked", "Verified from"
    ):
        table.add_column(column)
    for name, r in session_reports:
        table.add_row(name or "?", str(r.source_total), str(r.ingested), str(r.already_present),
                      str(r.degraded), str(r.blocked), r.earliest or "-")
    console.print(table)
    if no_verify:
        console.print("[yellow]Completeness was not verified (--no-verify).[/yellow]")
    if fidelity_notes:
        console.print("[yellow]Fidelity was reduced: " + "; ".join(sorted(fidelity_notes)) + ".[/yellow]")


def _write_upgrade_list(path: str, rows) -> None:
    """Owner-only file of (dest_session_id, trace_id, start_time). No payload values."""
    import os

    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(str(target), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["dest_session_id", "trace_id", "start_time"])
        writer.writerows(sorted(set(rows)))
    console.print(f"Wrote {len(set(rows))} trace(s) to {target} for operator upgrade")
    console.print(
        "[yellow]Long-lived retention is NOT yet in effect for these traces: destination project tiers "
        "were left as they were. Feed the list to POST /internal/runs/upgrade-trace-tier.[/yellow]"
    )


@cli.command()
@ssl_option
@click.option(
    "--retry-exhausted",
    is_flag=True,
    help="Also retry items that have used up their retry budget",
)
@click.pass_context
def resume(ctx, retry_exhausted):
    """Resume a previous migration session (retry pending/failed items)."""
    config = ctx.obj["config"]
    state_manager = ctx.obj["state_manager"]

    display_banner()

    if not ensure_config(config):
        return
    if not _confirm_cloud_import(config):
        return

    selected_session = _select_resume_session(config, state_manager)
    if not selected_session:
        return

    session_id = selected_session["session_id"]
    console.print(f"\nLoading session: {session_id[:16]}...")

    state = state_manager.load_session(session_id)
    if not state:
        console.print(f"[red]Failed to load session {session_id}[/red]")
        return

    # Trace migration derives its work from a destination diff per time window,
    # so there is no checkpoint to resume from.
    if any(item.type == "trace_session" for item in state.items.values()):
        console.print(
            "[yellow]This session migrated traces, which is stateless - there is no checkpoint to resume.[/yellow]\n"
            "Re-run `langsmith-migrator traces` with the same options; finished windows produce an empty diff."
        )
        return

    orchestrator = MigrationOrchestrator(config, state_manager)
    try:
        # Test connections first
        console.print("Testing connections... ", end="")
        source_ok, dest_ok, source_error, dest_error = orchestrator.test_connections_detailed()
        if not source_ok:
            console.print("[red]✗ Source connection failed[/red]")
            if source_error:
                console.print(f"[red]  {source_error}[/red]")
            return
        if not dest_ok:
            console.print("[yellow]⚠ Source OK, destination connection failed[/yellow]")
            if dest_error:
                console.print(f"[yellow]  {dest_error}[/yellow]")
            console.print("Continuing with source-only operations...")
        else:
            console.print("[green]✓[/green]")

        # Attach state to orchestrator
        orchestrator.state = state
        orchestrator.state_manager.current_state = state
        config.state_manager = state_manager

        # Get resumable items
        resume_items = state.get_resume_items(
            max_attempts=None if retry_exhausted else 3
        )
        if retry_exhausted:
            console.print("[dim]Including items that used up their retry budget[/dim]")
        manual_items = [
            item
            for item in state.items.values()
            if item.terminal_state
            in (
                ResolutionOutcome.BLOCKED_WITH_CHECKPOINT.value,
                ResolutionOutcome.EXPORTED_WITH_MANUAL_APPLY.value,
            )
        ]

        console.print(f"\nResumable items: {len(resume_items)}")
        console.print(f"Checkpoint/manual items: {len(manual_items)}")

        if manual_items:
            console.print("\n[bold]Items that did not migrate:[/bold]")
            for item in manual_items[:10]:
                console.print(f"  • {item.name or item.id}: {item.outcome_code or item.terminal_state}")

        if not resume_items:
            console.print("\n[yellow]No items to resume automatically.[/yellow]")
            return

        # Show what will be resumed
        console.print(f"\n[bold]Items to resume ({len(resume_items)}):[/bold]")
        type_counts: dict[str, int] = {}
        for item in resume_items:
            type_counts[item.type] = type_counts.get(item.type, 0) + 1
        for item_type, count in sorted(type_counts.items()):
            console.print(f"  {item_type}: {count}")

        if not _confirm_action(
            config, "\nProceed with resume?", default=True, non_interactive_value=True
        ):
            console.print("[yellow]Cancelled[/yellow]")
            return

        # Run resume
        console.print(f"\n[bold]Resuming migration of {len(resume_items)} items[/bold]")
        results = orchestrator.resume_items(resume_items)

        # Save state
        state_manager.save()

        console.print("[green]Resume processing completed[/green]")

        # Report results
        resumed = results.get("resumed", [])
        blocked = results.get("blocked", [])
        console.print("\n[bold]Resume Results:[/bold]")
        console.print(f"  [green]Resumed successfully: {len(resumed)}[/green]")
        console.print(f"  [yellow]Blocked/needs attention: {len(blocked)}[/yellow]")

        if blocked and config.migration.verbose:
            console.print("\n[dim]Blocked items:[/dim]")
            for item_ref in blocked[:20]:
                console.print(f"  • {item_ref}")

        _display_resolution_summary(orchestrator)
        _exit_for_remediation_if_needed(ctx, config, orchestrator)
    finally:
        orchestrator.cleanup()


def main():
    """Main entry point."""
    try:
        cli()
    except KeyboardInterrupt:
        console.print("\n[yellow]Migration interrupted by user[/yellow]")
        exit(1)
    except Exception as e:
        console.print(f"\n[red]Unexpected error: {e}[/red]")
        exit(1)


if __name__ == "__main__":
    main()
