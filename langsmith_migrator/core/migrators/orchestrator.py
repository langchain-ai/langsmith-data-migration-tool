"""Migration orchestrator for coordinating migration operations."""

import threading
from contextlib import contextmanager
from datetime import timedelta
from typing import Any, Dict, List, Optional, Tuple
from concurrent.futures import ThreadPoolExecutor, as_completed
from rich.console import Console
from rich.markup import escape
from rich.progress import Progress

from ..api_client import EnhancedAPIClient
from ...utils.state import (
    SAVED_MIGRATION_SETTINGS,
    MigrationItem,
    MigrationStatus,
    ResolutionOutcome,
    StateManager,
    VerificationState,
    saved_migration_settings,
)
from ...utils.chart_mode import should_reuse_chart_ids
from ...utils.time_shift import compute_delta
from .dataset import DatasetMigrator
from .experiment import ExperimentMigrator
from .feedback import FeedbackMigrator


_TIME_SHIFT_SECONDS_KEY = "time_shift_seconds"


class MigrationOrchestrator:
    """Orchestrates the entire migration process."""

    def __init__(self, config, state_manager: StateManager):
        """Initialize the orchestrator."""
        self.config = config
        self.state_manager = state_manager
        self.console = Console()

        # Thread lock for protecting shared state during parallel migrations
        self._state_lock = threading.Lock()

        # Initialize API clients
        self.source_client = EnhancedAPIClient(
            base_url=self._prepare_base_url(config.source.base_url),
            headers={"X-API-Key": config.source.api_key},
            verify_ssl=config.source.verify_ssl,
            timeout=config.source.timeout,
            max_retries=config.source.max_retries,
            rate_limit_delay=config.migration.rate_limit_delay,
            verbose=config.migration.verbose,
            pool_maxsize=self._pool_maxsize(config),
        )

        self.dest_client = EnhancedAPIClient(
            base_url=self._prepare_base_url(config.destination.base_url),
            headers={"X-API-Key": config.destination.api_key},
            verify_ssl=config.destination.verify_ssl,
            timeout=config.destination.timeout,
            max_retries=config.destination.max_retries,
            rate_limit_delay=config.migration.rate_limit_delay,
            verbose=config.migration.verbose,
            pool_maxsize=self._pool_maxsize(config),
        )

        # Initialize state
        self.state = None
        self.config.state_manager = state_manager

    @staticmethod
    def _pool_maxsize(config) -> int:
        workers = max(1, config.migration.concurrent_workers)
        feedback_workers = max(1, config.migration.feedback_workers or workers)
        return max(10, workers * feedback_workers + workers)

    @contextmanager
    def _stop_pool_on_error(self, executor: ThreadPoolExecutor):
        try:
            yield
        except BaseException:
            executor.shutdown(wait=False, cancel_futures=True)
            self.source_client.cancel()
            self.dest_client.cancel()
            raise

    def _prepare_base_url(self, base_url: str) -> str:
        """Prepare base URL for API client."""
        clean_url = base_url.rstrip('/')
        if not clean_url.endswith('/api/v1'):
            clean_url = f"{clean_url}/api/v1"
        return clean_url

    def test_connections(self) -> bool:
        """Test connections to both source and destination."""
        source_ok, source_error = self.source_client.test_connection()
        dest_ok, dest_error = self.dest_client.test_connection()

        if not source_ok:
            reason = source_error or "No error details available"
            self.console.print(f"[red]Source connection failed: {escape(reason)}[/red]")

        if not dest_ok:
            reason = dest_error or "No error details available"
            self.console.print(f"[red]Destination connection failed: {escape(reason)}[/red]")

        if not (source_ok and dest_ok):
            self.console.print("[dim]Run with -v before the command for request details.[/dim]")

        return source_ok and dest_ok

    def test_connections_detailed(self) -> tuple[bool, bool, Optional[str], Optional[str]]:
        """
        Test connections and return detailed results.

        Returns:
            Tuple of (source_ok, dest_ok, source_error, dest_error)
        """
        source_ok, source_error = self.source_client.test_connection()
        dest_ok, dest_error = self.dest_client.test_connection()
        return source_ok, dest_ok, source_error, dest_error

    def ensure_state(self):
        """Create a session state if one does not already exist."""
        if not self.state:
            self.state = self.state_manager.create_session(
                self.config.source.base_url,
                self.config.destination.base_url,
            )
            self.state.migration_settings = saved_migration_settings(self.config.migration)
            self.state_manager.save()
        elif not self.state.remediation_bundle_path:
            self.state.remediation_bundle_path = str(
                self.state_manager._default_bundle_path(self.state.session_id).resolve()
            )
        self.state_manager.current_state = self.state
        return self.state

    def workspace_pair(self) -> Dict[str, Optional[str]]:
        """Return the active workspace pair for the orchestrator."""
        return {
            "source": self.source_client.session.headers.get("X-Tenant-Id"),
            "dest": self.dest_client.session.headers.get("X-Tenant-Id"),
        }

    def migrate_datasets_parallel(
        self,
        dataset_ids: List[str],
        include_examples: bool = True,
        include_experiments: bool = False
    ) -> Dict[str, str]:
        """Migrate multiple datasets in parallel."""
        self.ensure_state()
        with self.state_manager.throttled_saves(self._save_interval()):
            return self._migrate_datasets_parallel(
                dataset_ids, include_examples, include_experiments
            )

    def _save_interval(self) -> float:
        return float(getattr(self.config.migration, "state_save_interval", 0.0) or 0.0)

    def _workers(self, task_count: int) -> int:
        """Thread count for a pool of ``task_count`` independent tasks."""
        return max(1, min(self.config.migration.concurrent_workers, task_count))

    def _migrate_datasets_parallel(
        self,
        dataset_ids: List[str],
        include_examples: bool,
        include_experiments: bool,
    ) -> Dict[str, str]:
        dataset_migrator = DatasetMigrator(
            self.source_client,
            self.dest_client,
            self.state,
            self.config
        )
        try:
            return self._run_dataset_pool(
                dataset_migrator, dataset_ids, include_examples, include_experiments
            )
        finally:
            dataset_migrator.close()

    def _run_dataset_pool(
        self,
        dataset_migrator: DatasetMigrator,
        dataset_ids: List[str],
        include_examples: bool,
        include_experiments: bool,
    ) -> Dict[str, str]:
        # One GET per dataset; fetch them together, keeping the input order.
        with ThreadPoolExecutor(max_workers=self._workers(len(dataset_ids))) as executor, self._stop_pool_on_error(executor):
            datasets = list(executor.map(dataset_migrator.get_dataset, dataset_ids))

        for dataset_id, dataset in zip(dataset_ids, datasets):
            item = self.state.ensure_item(
                f"dataset_{dataset_id}",
                "dataset",
                dataset["name"],
                dataset_id,
                stage="create_dataset",
                workspace_pair=self.workspace_pair(),
            )
            self.state.update_item_checkpoint(
                item.id,
                metadata={"include_examples": include_examples},
            )
            self.state.update_item_status(
                item.id,
                MigrationStatus.IN_PROGRESS,
                stage="create_dataset",
            )
        self.state_manager.save(force=True)

        # Migrate with concurrency
        id_mapping = {}

        with ThreadPoolExecutor(
            max_workers=self.config.migration.concurrent_workers
        ) as executor, self._stop_pool_on_error(executor):
            futures = {}

            for dataset_id in dataset_ids:
                future = executor.submit(
                    dataset_migrator.migrate_dataset,
                    dataset_id,
                    include_examples
                )
                futures[future] = dataset_id

            # Process completed migrations
            with Progress(console=self.console) as progress:
                task = progress.add_task("Migrating datasets...", total=len(dataset_ids))

                for future in as_completed(futures):
                    dataset_id = futures[future]
                    item_id = f"dataset_{dataset_id}"

                    try:
                        new_id, example_mapping = future.result()

                        # Thread-safe update of shared state
                        with self._state_lock:
                            id_mapping[dataset_id] = new_id

                            # Update state
                            self.state.update_item_status(
                                item_id,
                                MigrationStatus.COMPLETED,
                                destination_id=new_id,
                                stage="completed",
                            )
                            self.state.mark_terminal(
                                item_id,
                                ResolutionOutcome.MIGRATED,
                                "dataset_migrated",
                                verification_state=VerificationState.VERIFIED,
                                evidence={"include_examples": include_examples},
                            )

                            # Store example mappings
                            self.state.merge_mappings("examples", example_mapping)

                    except Exception as e:
                        error_msg = str(e)
                        # Provide helpful hint for SSL errors
                        if "SSL" in error_msg or "certificate verify failed" in error_msg:
                            self.console.print(f"[red]Failed to migrate dataset {dataset_id}:[/red]")
                            self.console.print("[red]SSL certificate verification failed. Use --no-ssl flag to disable SSL verification.[/red]")
                        else:
                            self.console.print(f"[red]Failed to migrate dataset {dataset_id}: {e}[/red]")

                        # Thread-safe state update
                        with self._state_lock:
                            self.state.update_item_status(
                                item_id,
                                MigrationStatus.FAILED,
                                error=str(e)
                            )
                            issue = self.state.add_issue(
                                "transient",
                                "dataset_migration_failed",
                                f"Dataset migration failed for {dataset_id}",
                                item_id=item_id,
                                next_action="Re-run `langsmith-migrator resume` after reviewing the error.",
                                evidence={"error": str(e)},
                                workspace_pair=self.workspace_pair(),
                            )
                            self.state.queue_remediation(
                                issue_id=issue.id,
                                item_id=item_id,
                                next_action=issue.next_action or "Resume dataset migration.",
                                command="langsmith-migrator resume",
                            )

                    progress.advance(task)

                    # Thread-safe save
                    with self._state_lock:
                        self.state_manager.save()

        # Migrate experiments if requested
        if include_experiments and id_mapping:
            self.console.print("\n[bold]Migrating experiments...[/bold]")
            self._migrate_experiments_for_datasets(dataset_ids, id_mapping)

        return id_mapping

    def _migrate_experiments_for_datasets(
        self,
        dataset_ids: List[str],
        dataset_id_mapping: Dict[str, str]
    ):
        """Migrate experiments for the given datasets."""
        self.ensure_state()
        experiment_migrator = ExperimentMigrator(
            self.source_client,
            self.dest_client,
            self.state,
            self.config
        )
        feedback_migrator = FeedbackMigrator(
            self.source_client,
            self.dest_client,
            self.state,
            self.config
        )

        all_experiments = []
        experiment_to_dataset = {}

        # List every dataset's experiments, then fetch each experiment's details,
        # both across the worker pool. Results keep the dataset and listing order.
        with ThreadPoolExecutor(max_workers=self._workers(len(dataset_ids))) as executor, self._stop_pool_on_error(executor):
            summaries_per_dataset = list(
                executor.map(experiment_migrator.list_experiment_summaries, dataset_ids)
            )
        owners = [
            dataset_id
            for dataset_id, dataset_summaries in zip(dataset_ids, summaries_per_dataset)
            for _ in dataset_summaries
        ]
        summaries = [summary for batch in summaries_per_dataset for summary in batch]
        if summaries:
            with ThreadPoolExecutor(max_workers=self._workers(len(summaries))) as executor, self._stop_pool_on_error(executor):
                all_experiments = list(
                    executor.map(experiment_migrator.fetch_experiment_details, summaries)
                )
        for dataset_id, exp in zip(owners, all_experiments):
            experiment_to_dataset[exp["id"]] = dataset_id

        if not all_experiments:
            self.console.print("[dim]No experiments found for selected datasets[/dim]")
            return

        self.console.print(f"Found {len(all_experiments)} experiment(s)")

        # Create experiments in destination. Each experiment is independent:
        # its run and feedback replay only read the dataset and example mappings,
        # which are complete before this point.
        success_count = 0
        failed_items = []
        skipped_items = []

        for experiment in all_experiments:
            self._register_experiment_item(
                experiment,
                experiment_to_dataset[experiment["id"]],
                dataset_id_mapping,
            )
        self.state_manager.save(force=True)

        def migrate_one(experiment: Dict[str, Any]) -> Tuple[str, str]:
            source_experiment_id = experiment["id"]
            return self._migrate_one_experiment(
                experiment,
                experiment_to_dataset[source_experiment_id],
                dataset_id_mapping,
                experiment_migrator,
                feedback_migrator,
            )

        with Progress(console=self.console) as progress:
            task = progress.add_task("Migrating experiments...", total=len(all_experiments))
            with ThreadPoolExecutor(
                max_workers=self._workers(len(all_experiments))
            ) as executor, self._stop_pool_on_error(executor):
                futures = {
                    executor.submit(migrate_one, experiment): experiment
                    for experiment in all_experiments
                }
                for future in as_completed(futures):
                    experiment = futures[future]
                    try:
                        outcome, detail = future.result()
                    except Exception as e:  # defensive: _migrate_one_experiment records its own errors
                        outcome, detail = "failed", str(e)
                    if outcome == "migrated":
                        success_count += 1
                    elif outcome == "skipped":
                        skipped_items.append((experiment["name"], detail))
                    else:
                        failed_items.append((experiment["name"], detail))
                    progress.advance(task)

        # Summary
        self.console.print(f"Experiments: {success_count} migrated, {len(skipped_items)} skipped, {len(failed_items)} failed")
        if (failed_items or skipped_items) and self.config.migration.verbose:
            for name, err in skipped_items:
                self.console.print(f"  [yellow]⊘[/yellow] {name}: {err}")
            for name, err in failed_items:
                self.console.print(f"  [red]✗[/red] {name}: {err}")

    def _register_experiment_item(
        self,
        experiment: Dict[str, Any],
        source_dataset_id: str,
        dataset_id_mapping: Dict[str, str],
    ):
        return self.state.ensure_item(
            f"experiment_{experiment['id']}",
            "experiment",
            experiment["name"],
            experiment["id"],
            stage="create_experiment",
            workspace_pair=self.workspace_pair(),
            metadata={
                "source_dataset_id": source_dataset_id,
                "dest_dataset_id": dataset_id_mapping.get(source_dataset_id),
            },
        )

    def _migrate_one_experiment(
        self,
        experiment: Dict[str, Any],
        source_dataset_id: str,
        dataset_id_mapping: Dict[str, str],
        experiment_migrator: ExperimentMigrator,
        feedback_migrator: FeedbackMigrator,
    ) -> Tuple[str, str]:
        """Migrate one experiment; runs on a worker thread.

        Returns (outcome, detail) where outcome is "migrated", "skipped" or "failed".
        """
        source_experiment_id = experiment["id"]
        dest_dataset_id = dataset_id_mapping.get(source_dataset_id)
        item_id = f"experiment_{source_experiment_id}"
        item = self._register_experiment_item(
            experiment, source_dataset_id, dataset_id_mapping
        )

        if item.terminal_state == ResolutionOutcome.MIGRATED.value:
            return "migrated", "already migrated"

        if not dest_dataset_id:
            with self.state.lock:
                self.state.mark_terminal(
                    item_id,
                    ResolutionOutcome.BLOCKED_WITH_CHECKPOINT,
                    "missing_dataset_dependency",
                    verification_state=VerificationState.BLOCKED,
                    next_action="Migrate the referenced dataset, then run `langsmith-migrator resume`.",
                    evidence={"source_dataset_id": source_dataset_id},
                    error="dataset not migrated",
                )
                issue = self.state.add_issue(
                    "dependency",
                    "missing_dataset_dependency",
                    f"Experiment {experiment['name']} depends on dataset {source_dataset_id}",
                    item_id=item_id,
                    next_action="Migrate the dataset and re-run resume.",
                    evidence={"source_dataset_id": source_dataset_id},
                    workspace_pair=self.workspace_pair(),
                )
                self.state.queue_remediation(
                    issue_id=issue.id,
                    item_id=item_id,
                    next_action=issue.next_action or "Migrate dataset dependency.",
                    command="langsmith-migrator resume",
                )
            self.state_manager.save()
            return "skipped", "dataset not migrated"

        success, detail = self._resolve_experiment_item(
            experiment,
            source_dataset_id,
            dest_dataset_id,
            experiment_migrator,
            feedback_migrator,
        )
        self.state_manager.save()
        return ("migrated" if success else "failed"), detail

    def _resolve_experiment_delta(
        self,
        experiment: Dict[str, Any],
        item: Any,
    ) -> Optional[timedelta]:
        """Return the timedelta to apply to this experiment's timestamps.

        On first encounter we compute `now - max(end_time, start_time)` and
        persist it as `time_shift_seconds` on the experiment's state item.
        On resume we reuse the persisted value so later batches receive the
        same shift their already-created sibling runs got — preserving the
        relative-offset invariant across resume boundaries.

        Returns None when neither end_time nor start_time yields a usable
        timestamp — either field absent or both malformed. Callers should
        log and proceed unshifted; the platform will then enforce the 24h
        window on /runs/batch.
        """
        stored = item.metadata.get(_TIME_SHIFT_SECONDS_KEY) if item else None
        if stored is not None:
            return timedelta(seconds=float(stored))

        delta = compute_delta(
            end_time=experiment.get("end_time"),
            start_time=experiment.get("start_time"),
        )

        if delta is None:
            self.console.print(
                f"[yellow]Experiment {experiment.get('name') or experiment.get('id')} "
                "has no usable start_time or end_time (missing or malformed); "
                "cannot anchor runs to now. "
                "Runs older than 24h will be rejected by the destination.[/yellow]"
            )
            return None

        if item is not None:
            self.state.update_item_checkpoint(
                item.id,
                metadata={_TIME_SHIFT_SECONDS_KEY: delta.total_seconds()},
            )
            self.state_manager.save(force=True)
        return delta

    def _resolve_experiment_item(
        self,
        experiment: Dict[str, str],
        source_dataset_id: str,
        dest_dataset_id: str,
        experiment_migrator: ExperimentMigrator,
        feedback_migrator: FeedbackMigrator,
    ) -> tuple[bool, str]:
        """Resolve experiment creation, run replay, and feedback replay."""
        source_experiment_id = experiment["id"]
        item_id = f"experiment_{source_experiment_id}"
        item = self.state.get_item(item_id)
        if item is None:
            return False, "missing experiment state item"

        dest_experiment_id = item.destination_id or item.metadata.get("destination_experiment_id")
        # Preserved run IDs keep their dotted_order, which embeds the original
        # timestamps, so the experiment cannot be shifted to now.
        time_delta = (
            None
            if self.config.migration.preserve_ids
            else self._resolve_experiment_delta(experiment, item)
        )
        time_deltas = (
            {source_experiment_id: time_delta} if time_delta is not None else None
        )

        try:
            if not dest_experiment_id:
                self.state.update_item_status(
                    item_id,
                    MigrationStatus.IN_PROGRESS,
                    stage="create_experiment",
                )
                self.state.update_item_checkpoint(
                    item_id,
                    metadata={
                        "source_dataset_id": source_dataset_id,
                        "dest_dataset_id": dest_dataset_id,
                    },
                )
                self.state_manager.save()
                dest_experiment_id = experiment_migrator.create_experiment(
                    experiment,
                    dest_dataset_id,
                    time_delta=time_delta,
                )
                self.state.update_item_status(
                    item_id,
                    MigrationStatus.IN_PROGRESS,
                    destination_id=dest_experiment_id,
                    stage="migrate_runs",
                )
                self.state.update_item_checkpoint(
                    item_id,
                    metadata={"destination_experiment_id": dest_experiment_id},
                )
                self.state_manager.save()

            current_item = self.state.get_item(item_id)
            if current_item and current_item.stage in {"pending", "create_experiment", "migrate_runs", "in_progress"}:
                if self.config.migration.skip_runs:
                    # Runs arrive by another path under their source IDs; feedback
                    # then references those IDs directly.
                    total_runs, failed_run_count = 0, 0
                else:
                    total_runs, _, failed_run_count = experiment_migrator.migrate_runs_streaming(
                        [source_experiment_id],
                        {
                            "experiments": {source_experiment_id: dest_experiment_id},
                            "examples": self.state.id_mappings.get("examples", {}),
                        },
                        time_deltas=time_deltas,
                    )
                if failed_run_count > 0:
                    detail = f"{failed_run_count} run(s) failed during replay"
                    self.state.update_item_status(
                        item_id,
                        MigrationStatus.FAILED,
                        error=detail,
                        stage="migrate_runs",
                    )
                    self.state_manager.save()
                    return False, detail

                self.state.update_item_status(
                    item_id,
                    MigrationStatus.IN_PROGRESS,
                    destination_id=dest_experiment_id,
                    stage="migrate_feedback",
                )
                self.state.update_item_checkpoint(
                    item_id,
                    metadata={"runs_migrated": total_runs},
                )
                self.state_manager.save()

            current_item = self.state.get_item(item_id)
            if (
                current_item
                and current_item.stage in {"migrate_feedback", "completed"}
                and self.config.migration.skip_feedback
            ):
                self.state.update_item_checkpoint(
                    item_id,
                    stage="completed",
                    metadata={"feedback_skipped": True},
                )
                self.state.mark_terminal(
                    item_id,
                    ResolutionOutcome.MIGRATED,
                    "experiment_migrated_feedback_skipped",
                    verification_state=VerificationState.VERIFIED,
                    evidence={
                        "destination_experiment_id": dest_experiment_id,
                        "feedback_skipped": True,
                    },
                    error="",
                )
                self.state_manager.save()
                return True, "migrated"

            # Pre-fix feedback migration persisted completed+verified before the
            # orchestrator persisted terminal_state. Repair those legacy sessions.
            if (
                current_item
                and current_item.stage == "completed"
                and current_item.metadata.get("feedback_verified")
                and not current_item.terminal_state
            ):
                self.state.mark_terminal(
                    item_id,
                    ResolutionOutcome.MIGRATED,
                    "experiment_migrated",
                    verification_state=VerificationState.VERIFIED,
                    evidence={
                        "destination_experiment_id": dest_experiment_id,
                        "feedback_found": current_item.metadata.get("feedback_found", 0),
                        "feedback_migrated": current_item.metadata.get("feedback_migrated", 0),
                    },
                )
                self.state_manager.save()
                return True, "migrated"

            if current_item and (
                current_item.stage in {"migrate_feedback", "completed"}
                and not current_item.metadata.get("feedback_verified")
            ):
                total_found, total_migrated = feedback_migrator.migrate_feedback_for_experiments(
                    {source_experiment_id: dest_experiment_id},
                    self.state.id_mappings.get("run", {}),
                )
                if total_found > total_migrated:
                    detail = (
                        f"feedback replay incomplete ({total_migrated}/{total_found} migrated)"
                    )
                    self.state.update_item_status(
                        item_id,
                        MigrationStatus.FAILED,
                        error=detail,
                        stage="migrate_feedback",
                    )
                    self.state_manager.save()
                    return False, detail

                self.state.update_item_checkpoint(
                    item_id,
                    stage="completed",
                    metadata={
                        "feedback_found": total_found,
                        "feedback_migrated": total_migrated,
                        "feedback_verified": True,
                    },
                )
                self.state.mark_terminal(
                    item_id,
                    ResolutionOutcome.MIGRATED,
                    "experiment_migrated",
                    verification_state=VerificationState.VERIFIED,
                    evidence={
                        "destination_experiment_id": dest_experiment_id,
                        "feedback_found": total_found,
                        "feedback_migrated": total_migrated,
                    },
                )
                self.state_manager.save()

            return True, "migrated"
        except Exception as e:
            self.state.update_item_status(
                item_id,
                MigrationStatus.FAILED,
                error=str(e),
                stage=item.stage or "experiment_resolution",
            )
            issue = self.state.add_issue(
                "transient",
                "experiment_resolution_failed",
                f"Experiment resolution failed for {experiment['name']}",
                item_id=item_id,
                next_action="Re-run `langsmith-migrator resume` after reviewing the error.",
                evidence={"error": str(e)},
                workspace_pair=self.workspace_pair(),
            )
            self.state.queue_remediation(
                issue_id=issue.id,
                item_id=item_id,
                next_action=issue.next_action or "Resume experiment migration.",
                command="langsmith-migrator resume",
            )
            self.state_manager.save()
            return False, str(e)

    def _apply_item_workspace(self, item: MigrationItem) -> None:
        """Restore workspace scope for a tracked item."""
        workspace_pair = getattr(item, "workspace_pair", {}) or {}
        source_ws = workspace_pair.get("source")
        dest_ws = workspace_pair.get("dest")
        if source_ws and dest_ws:
            self.set_workspace_context(source_ws, dest_ws)
        else:
            self.clear_workspace_context()

    def _prepare_chart_resume_context(
        self,
        item: MigrationItem,
        chart_payload,
        chart_migrator,
    ) -> tuple[bool, str | None, bool]:
        """Validate and refresh chart resume mode metadata for the current config."""
        saved_same_instance_present = "same_instance" in item.metadata
        saved_same_instance = bool(item.metadata.get("same_instance", False))
        saved_dest_session_id = item.metadata.get("dest_session_id")
        workspace_pair = self.workspace_pair()
        current_same_instance = should_reuse_chart_ids(
            self.config,
            workspace_pair.get("source"),
            workspace_pair.get("dest"),
        )
        source_session_id = chart_migrator._extract_session_id(chart_payload)
        has_source_session_dependency = bool(source_session_id)

        missing_dest_session = (
            saved_same_instance_present
            and has_source_session_dependency
            and not saved_dest_session_id
        )
        if (
            not saved_same_instance_present
            or (
                saved_same_instance == current_same_instance
                and not missing_dest_session
            )
        ):
            return True, saved_dest_session_id, saved_same_instance

        chart_name = item.name or item.source_id
        if not has_source_session_dependency:
            evidence = {
                "source_session_id": source_session_id,
                "saved_same_instance": saved_same_instance,
                "current_same_instance": current_same_instance,
                "saved_dest_session_id": saved_dest_session_id,
                "resolved_dest_session_id": None,
                "workspace_pair": workspace_pair,
            }
            self.console.print(
                "[yellow]Chart resume context changed for "
                f"{chart_name}: saved same-instance mode was {saved_same_instance}, "
                f"current source/destination context expects {current_same_instance}. "
                "The chart has no project/session dependency, so refreshing resume "
                "mode before retrying.[/yellow]"
            )
            self.state.update_item_checkpoint(
                item.id,
                stage="resume_context_refreshed",
                metadata={
                    "same_instance": current_same_instance,
                    "dest_session_id": None,
                    "previous_same_instance": saved_same_instance,
                    "previous_dest_session_id": saved_dest_session_id,
                },
                evidence=evidence,
            )
            self.state_manager.save()
            return True, None, current_same_instance

        if missing_dest_session:
            self.console.print(
                "[yellow]Chart resume item has a missing destination session for "
                f"{chart_name}. Re-resolving destination project/session before "
                "retrying.[/yellow]"
            )
        else:
            self.console.print(
                "[yellow]Chart resume context changed for "
                f"{chart_name}: saved same-instance mode was {saved_same_instance}, "
                f"current source/destination context expects {current_same_instance}. "
                "Re-resolving destination project/session before retrying.[/yellow]"
            )

        dest_session_id = chart_migrator.resolve_destination_session_id(
            source_session_id,
            same_instance=current_same_instance,
        )
        evidence = {
            "source_session_id": source_session_id,
            "saved_same_instance": saved_same_instance,
            "current_same_instance": current_same_instance,
            "saved_dest_session_id": saved_dest_session_id,
            "resolved_dest_session_id": dest_session_id,
            "workspace_pair": workspace_pair,
        }

        if not dest_session_id:
            if missing_dest_session:
                message = (
                    "Cannot resume chart with missing destination session metadata "
                    "because the current source/destination context could not "
                    "resolve a destination project/session."
                )
            else:
                message = (
                    "Cannot resume chart with stale same-instance metadata because "
                    "the current source/destination context could not resolve a "
                    "destination project/session."
                )
            next_action = (
                "Start a fresh `langsmith-migrator charts` run with the current "
                "source/destination configuration, or run with `--map-projects` "
                "so the destination project/session can be resolved."
            )
            self.console.print(f"[yellow]{message}[/yellow]")
            issue = self.state.add_issue(
                "configuration",
                "chart_resume_context_changed",
                message,
                item_id=item.id,
                next_action=next_action,
                evidence=evidence,
                workspace_pair=workspace_pair,
            )
            self.state.queue_remediation(
                issue_id=issue.id,
                item_id=item.id,
                next_action=next_action,
                command="langsmith-migrator charts --map-projects",
            )
            self.state.mark_terminal(
                item.id,
                ResolutionOutcome.BLOCKED_WITH_CHECKPOINT,
                "chart_resume_context_changed",
                verification_state=VerificationState.BLOCKED,
                next_action=next_action,
                evidence=evidence,
                error=message,
            )
            return False, None, current_same_instance

        self.state.update_item_checkpoint(
            item.id,
            stage="resume_context_refreshed",
            metadata={
                "same_instance": current_same_instance,
                "dest_session_id": dest_session_id,
                "previous_same_instance": saved_same_instance,
                "previous_dest_session_id": saved_dest_session_id,
            },
            evidence=evidence,
        )
        self.state_manager.save()
        return True, dest_session_id, current_same_instance

    def record_queue_runs_outcome(
        self, item_id: str, destination_id: Optional[str], run_result: Optional[Dict[str, Any]]
    ) -> str:
        """Record the outcome of a queue's run copy on its state item.

        Returns ``"completed"`` when every run was linked (or no copy was
        requested), ``"degraded"`` when runs were skipped for missing key fields
        (retrying cannot fix the source data), and ``"retry"`` when runs failed
        to link or the listing failed. A retryable item is left ``FAILED`` with
        no terminal state and its destination ID kept, so ``resume`` redoes
        only the run copy.
        """
        if not self.state:
            return "completed"
        run_result = run_result or {}
        failed = int(run_result.get("failed") or 0)
        skipped = int(run_result.get("skipped") or 0)
        total = int(run_result.get("total") or 0)
        listing_error = run_result.get("error")

        if failed or listing_error:
            error = (
                f"Queue runs could not be listed: {listing_error}"
                if listing_error
                else f"{failed} of {total} queue run(s) could not be linked to the destination queue"
            )
            self.state.update_item_status(
                item_id,
                MigrationStatus.FAILED,
                destination_id=destination_id,
                error=error,
                stage="queue_runs",
            )
            self.state.update_item_checkpoint(
                item_id,
                metadata={"queue_runs": run_result},
                next_action=(
                    "Ensure the runs exist on the destination with their source IDs, then "
                    "run `langsmith-migrator resume` to retry linking them."
                ),
            )
            self.state_manager.save()
            return "retry"

        self.state.update_item_status(
            item_id,
            MigrationStatus.COMPLETED,
            destination_id=destination_id,
            stage="completed",
        )
        if run_result:
            self.state.update_item_checkpoint(item_id, metadata={"queue_runs": run_result})
        if skipped:
            self.state.mark_terminal(
                item_id,
                ResolutionOutcome.MIGRATED_WITH_VERIFIED_DOWNGRADE,
                "queue_runs_skipped",
                verification_state=VerificationState.DEGRADED,
                next_action=(
                    f"{skipped} of {total} queued run(s) had no session_id/start_time on the "
                    "source and were not linked; add them to the destination queue by hand."
                ),
                evidence={"destination_id": destination_id, "queue_runs": run_result},
            )
            self.state_manager.save()
            return "degraded"
        self.state.mark_terminal(
            item_id,
            ResolutionOutcome.MIGRATED,
            "queue_migrated",
            verification_state=VerificationState.VERIFIED,
            evidence={"destination_id": destination_id},
        )
        self.state_manager.save()
        return "completed"

    def resume_items(self, items_to_process: List[MigrationItem]) -> Dict[str, List[str]]:
        """Resume pending and failed items using typed dispatch."""
        self.ensure_state()
        with self.state_manager.throttled_saves(self._save_interval()):
            return self._resume_items(items_to_process)

    def _resume_items(self, items_to_process: List[MigrationItem]) -> Dict[str, List[str]]:
        # Older sessions have no saved settings and keep the caller's configuration.
        # New sessions must retain their ID and run replay policy across retries.
        for key in SAVED_MIGRATION_SETTINGS:
            if key in self.state.migration_settings:
                setattr(self.config.migration, key, self.state.migration_settings[key])
        results = {"resumed": [], "blocked": []}

        from .annotation_queue import AnnotationQueueMigrator
        from .chart import ChartMigrator
        from .prompt import PromptMigrator
        from .rules import RulesMigrator

        prompt_migrator = PromptMigrator(
            self.source_client,
            self.dest_client,
            self.state,
            self.config,
        )
        queue_migrator = AnnotationQueueMigrator(
            self.source_client,
            self.dest_client,
            self.state,
            self.config,
        )
        rules_migrator = RulesMigrator(
            self.source_client,
            self.dest_client,
            self.state,
            self.config,
        )
        chart_migrator = ChartMigrator(
            self.source_client,
            self.dest_client,
            self.state,
            self.config,
        )
        experiment_migrator = ExperimentMigrator(
            self.source_client,
            self.dest_client,
            self.state,
            self.config,
        )
        feedback_migrator = FeedbackMigrator(
            self.source_client,
            self.dest_client,
            self.state,
            self.config,
        )

        # Pre-build user/role migrator if needed
        ur_migrator = None
        has_user_items = any(item.type in ("org_member", "ws_member") for item in items_to_process)
        if has_user_items:
            from .user_role import UserRoleMigrator
            ur_migrator = UserRoleMigrator(
                self.source_client,
                self.dest_client,
                self.state,
                self.config,
            )
            role_mappings = self.state.id_mappings.get("roles", {})
            ur_migrator._role_id_map = dict(role_mappings)

        for item in items_to_process:
            self._apply_item_workspace(item)
            try:
                self.state.update_item_status(
                    item.id,
                    MigrationStatus.IN_PROGRESS,
                    stage=item.stage or "resume",
                )
                self.state_manager.save()

                if item.type == "dataset":
                    self.migrate_datasets_parallel([item.source_id], include_examples=True)
                elif item.type == "experiment":
                    experiment = self.source_client.get(f"/sessions/{item.source_id}")
                    source_dataset_id = item.metadata.get("source_dataset_id")
                    dest_dataset_id = item.metadata.get("dest_dataset_id") or (
                        self.state.get_mapped_id("dataset", source_dataset_id)
                        if source_dataset_id
                        else None
                    )
                    if not source_dataset_id or not dest_dataset_id:
                        self.state.mark_terminal(
                            item.id,
                            ResolutionOutcome.BLOCKED_WITH_CHECKPOINT,
                            "missing_dataset_dependency",
                            verification_state=VerificationState.BLOCKED,
                            next_action="Migrate the referenced dataset, then run `langsmith-migrator resume`.",
                            evidence={"source_dataset_id": source_dataset_id},
                            error="dataset dependency missing",
                        )
                    else:
                        self._resolve_experiment_item(
                            experiment,
                            source_dataset_id,
                            dest_dataset_id,
                            experiment_migrator,
                            feedback_migrator,
                        )
                elif item.type == "prompt":
                    prompt_migrator.migrate_prompt(
                        item.source_id,
                        include_all_commits=item.metadata.get("include_all_commits", False),
                    )
                elif item.type == "queue":
                    queue_payload = item.metadata.get("queue") or queue_migrator.get_queue(item.source_id)
                    destination_id = queue_migrator.create_queue(queue_payload)
                    run_result = None
                    if item.metadata.get("include_runs") and destination_id:
                        run_result = queue_migrator.migrate_queue_runs(
                            item.source_id,
                            destination_id,
                            session_id_map=dict(item.metadata.get("project_id_map") or {}),
                        )
                    outcome = self.record_queue_runs_outcome(item.id, destination_id, run_result)
                    if outcome == "retry":
                        results["blocked"].append(f"{item.type}:{item.source_id}")
                        continue
                elif item.type == "rule":
                    rules_migrator._project_id_map = dict(item.metadata.get("project_id_map") or {})
                    rule_payload = item.metadata.get("rule") or rules_migrator.get_rule(item.source_id)
                    if rule_payload:
                        destination_id = rules_migrator.create_rule(
                            rule_payload,
                            strip_project_reference=item.metadata.get("strip_projects", False),
                            ensure_project=item.metadata.get("ensure_project", False),
                            create_disabled=item.metadata.get("create_disabled", False),
                        )
                        if destination_id and not self.state.get_item(item.id).terminal_state:
                            self.state.update_item_status(
                                item.id,
                                MigrationStatus.COMPLETED,
                                destination_id=destination_id,
                                stage="completed",
                            )
                            self.state.mark_terminal(
                                item.id,
                                ResolutionOutcome.MIGRATED,
                                "rule_migrated",
                                verification_state=VerificationState.VERIFIED,
                                evidence={"destination_id": destination_id},
                            )
                elif item.type == "chart":
                    chart_payload = item.metadata.get("chart")
                    if chart_payload:
                        can_resume, dest_session_id, same_instance = (
                            self._prepare_chart_resume_context(
                                item,
                                chart_payload,
                                chart_migrator,
                            )
                        )
                        if not can_resume:
                            results["blocked"].append(f"{item.type}:{item.source_id}")
                            self.state_manager.save()
                            continue
                        destination_id = chart_migrator.migrate_chart(
                            chart_payload,
                            dest_session_id,
                            same_instance=same_instance,
                        )
                        if destination_id and not self.state.get_item(item.id).terminal_state:
                            self.state.update_item_status(
                                item.id,
                                MigrationStatus.COMPLETED,
                                destination_id=destination_id,
                                stage="completed",
                            )
                            self.state.mark_terminal(
                                item.id,
                                ResolutionOutcome.MIGRATED,
                                "chart_migrated",
                                verification_state=VerificationState.VERIFIED,
                                evidence={"destination_id": destination_id},
                            )
                elif item.type in ("org_member", "ws_member"):
                    if item.type == "org_member":
                        member_payload = item.metadata.get("member")
                        if member_payload:
                            migrated, _, _ = ur_migrator.migrate_org_members([member_payload])
                            if migrated:
                                results["resumed"].append(f"{item.type}:{item.source_id}")
                    else:  # ws_member
                        try:
                            ur_migrator.ensure_dest_email_index()
                        except Exception as e:  # noqa: BLE001
                            self.state.mark_terminal(
                                item.id,
                                ResolutionOutcome.BLOCKED_WITH_CHECKPOINT,
                                "ws_member_dest_org_lookup_failed",
                                verification_state=VerificationState.BLOCKED,
                                next_action=(
                                    "Verify destination org members API access and run "
                                    "`langsmith-migrator resume` again."
                                ),
                                evidence={"error": str(e)},
                                error=str(e),
                            )
                            results["blocked"].append(f"{item.type}:{item.source_id}")
                            self.state_manager.save()
                            continue
                        member_payload = item.metadata.get("member")
                        if member_payload:
                            migrated, _, _ = ur_migrator.migrate_workspace_members(
                                selected_members=[member_payload]
                            )
                        else:
                            # Backwards compatibility with older state items that
                            # only tracked ws_member type without member payload.
                            migrated, _, _ = ur_migrator.migrate_workspace_members()
                        if migrated:
                            results["resumed"].append(f"{item.type}:{item.source_id}")
                else:
                    issue = self.state.add_issue(
                        "capability",
                        "resume_not_yet_available",
                        f"Automatic resume is not yet implemented for {item.type} items",
                        item_id=item.id,
                        next_action=f"Re-run the `{item.type}` command after reviewing the remediation bundle.",
                        evidence={"item_type": item.type},
                        workspace_pair=self.workspace_pair(),
                    )
                    self.state.queue_remediation(
                        issue_id=issue.id,
                        item_id=item.id,
                        next_action=issue.next_action or "Retry the resource command.",
                        command=f"langsmith-migrator {item.type}s",
                    )

                current_item = self.state.get_item(item.id)
                if current_item and current_item.terminal_state in {
                    ResolutionOutcome.MIGRATED.value,
                    ResolutionOutcome.MIGRATED_WITH_VERIFIED_DOWNGRADE.value,
                }:
                    results["resumed"].append(f"{item.type}:{item.source_id}")
                elif current_item and current_item.terminal_state in {
                    ResolutionOutcome.BLOCKED_WITH_CHECKPOINT.value,
                    ResolutionOutcome.EXPORTED_WITH_MANUAL_APPLY.value,
                }:
                    results["blocked"].append(f"{item.type}:{item.source_id}")
                elif current_item and current_item.status == MigrationStatus.COMPLETED:
                    results["resumed"].append(f"{item.type}:{item.source_id}")
                else:
                    results["blocked"].append(f"{item.type}:{item.source_id}")

                self.state_manager.save()
            except Exception as e:
                self.state.update_item_status(
                    item.id,
                    MigrationStatus.FAILED,
                    error=str(e),
                    stage=item.stage or "resume",
                )
                issue = self.state.add_issue(
                    "transient",
                    "resume_dispatch_failed",
                    f"Resume failed for {item.type} item {item.source_id}",
                    item_id=item.id,
                    next_action="Review the error and run `langsmith-migrator resume` again.",
                    evidence={"error": str(e), "item_type": item.type},
                    workspace_pair=self.workspace_pair(),
                )
                self.state.queue_remediation(
                    issue_id=issue.id,
                    item_id=item.id,
                    next_action=issue.next_action or "Retry resume.",
                    command="langsmith-migrator resume",
                )
                results["blocked"].append(f"{item.type}:{item.source_id}")
                self.state_manager.save()

        self.clear_workspace_context()
        return results

    def set_workspace_context(self, source_ws_id: str, dest_ws_id: str) -> None:
        """Scope both clients to the given workspace pair."""
        self.source_client.set_workspace(source_ws_id)
        self.dest_client.set_workspace(dest_ws_id)

    def clear_workspace_context(self) -> None:
        """Remove workspace scoping from both clients."""
        self.source_client.set_workspace(None)
        self.dest_client.set_workspace(None)

    def cleanup(self):
        """Clean up resources."""
        self.source_client.close()
        self.dest_client.close()
