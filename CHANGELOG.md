# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed
- **Install commands**: The README install URLs always point to the latest release.

## [0.0.103] - 2026-12-24

### Added
- **Source and destination settings**: Set keys and URLs with `LANGSMITH_SOURCE_*`
  and `LANGSMITH_DESTINATION_*`.
- **Cloud import warning**: Before importing into LangSmith Cloud, the CLI
  warns about quota and rate limits and asks for confirmation in interactive mode.

### Changed
- **Trace project selection**: `traces` skips the picker when the source workspace
  or archive contains exactly one project and no project is specified.
- **Trace summaries**: `Already present` counts runs already in the destination.

### Deprecated
- `LANGSMITH_OLD_*` and `LANGSMITH_NEW_*` still work as fallbacks and print a
  deprecation warning. Conflicting values for old and new names are rejected.
  Explicit CLI flags take precedence.

### Fixed
- **Connection tests**: Failed tests display the error without verbose mode and
  point to `-v` for request details. `traces` now exits with status 1 if the
  connection test fails; it previously exited with status 0, so scripts that call it
  may need updating.
- **Workspace selection**: SDK writes respect the workspace selected by the
  migration tool, even if the environment or LangSmith CLI profile sets another.
- **Trace preflight**: Reports ingest failures, read-back errors, and runs that stay
  invisible separately from historical timestamp rejection.

## [0.0.102] - 2026-12-03

### Fixed
- **Fleet agents keep the source's tool server (`fleet`)**: migrated agents
  copied `options.tools_url` and the built-in tool server URL on tool and
  subagent rows, so on the destination their built-in tools (Slack, Gmail, ...)
  failed to load ("Agent starting with missing tools") and every clone
  inherited it. `tools_url` is no longer copied, and rows pointing at the
  source's built-in tool server (any source agent's `tools_url`, matched by
  host and path, or `tools.langchain.com` and its regional subdomains) have
  the URL cleared so they resolve to the destination's own tool server.
  Managed tool rows (`/v1/managed-tools/servers/<id>/mcp`) are rebased onto the
  destination's LangSmith origin, with workspace MCP server IDs remapped.
  Custom MCP server URLs are unchanged.

## [0.0.101] - 2026-11-25

### Added
- **Dashboards keep their agent links**: `charts` and `migrate-all` re-apply each
  dashboard's Agent tag, and set each agent environment's default dashboard on
  the destination agent's environment of the same name, when the project
  mapping points at that project too. Agents are matched by ID, and dashboards
  by title; only dashboards that source charts go to are linked, and a title
  shared by several source dashboards is skipped.
  `charts --session` only touches that project's environment and the dashboards
  holding its charts, and `--skip-existing` keeps a default dashboard the
  destination already has. A link that can't be read or written is counted as
  failed and the run carries on.

### Fixed
- **Sectioned charts on re-run and verification**: the destination chart
  listing nests charts under their section without a `section_id` on each
  chart. The chart migrator now takes it from the parent section, so charts
  created in a section verify as `chart_migrated` instead of
  `chart_create_verification_mismatch` on `section_id`, and re-runs find
  existing sectioned charts instead of creating duplicates.
- **`traces` pre-flight canary**: each run creates its own
  `langsmith-migrator-canary-<id>` project and deletes it after the check.
  Before, a leftover `langsmith-migrator-canary` project that the project
  listing did not return made the create fail with a 409, which blocked every
  later `traces` run. If the project can't be deleted, the run prints its name
  so it can be removed by hand.

## [0.0.100] - 2026-11-21

### Added
- **`users --byoc-migration`**: copies members into every destination
  workspace with the same ID, without prompting. Run it after the workspaces
  are imported.

## [0.0.99] - 2026-11-20

### Added
- **`feedback-configs` command**: copies every live feedback config (label type
  and scale) the destination workspace lacks, matched by key and settings.
  `--byoc-migration` pairs every workspace by ID.

### Fixed
- **Completed queue items**: `queues` copies archived (completed) items too.
  They arrive open, since review progress cannot be set through the API.
- **Prompt descriptions and tags**: `prompts` copies each prompt's
  description, readme and tags, also onto prompts that already exist.

## [0.0.98] - 2026-11-20

### Added
- **Dataset validation**: `datasets` compares each migrated dataset's example
  count, and experiment count with `--include-experiments`, against the
  destination when it ends, lists the datasets that differ, and exits 1 if any
  do. `datasets --validate` runs only that comparison and copies nothing, for
  example `datasets --byoc-migration --validate` after a BYOC dataset migration.

## [0.0.97] - 2026-11-20

### Fixed
- **Queue rubrics and reviewers**: `queues` reads each source queue on its own,
  because the queue list leaves out the rubric. It copies the rubric items and
  instructions, creates a missing destination feedback config for each rubric
  key, copies the reviewer access mode, and assigns the reviewers who are
  members of the destination workspace, matched by email.
- **Queue item order**: after linking a queue's runs, each destination item gets
  its source `added_at`, which sets the review order. Needs the queue items API
  on both instances.

## [0.0.96] - 2026-11-20

### Changed
- **Faster queue run linking with missing runs**: with `--byoc-migration`, each
  batch of queue runs is looked up on the destination first and only the runs
  found are linked, so runs that expired before the trace migration cost no
  extra requests. A rejected batch is split in halves instead of retried one
  run at a time.
- **Smaller state files**: each queue keeps at most 100 per-run errors in the
  state file; the counts stay exact.

### Fixed
- **`resume` keeps the BYOC run lookup**: queue sessions now save their
  migration settings, so a resumed queue still looks runs up before linking.

## [0.0.95] - 2026-11-20

### Changed
- **Faster `queues`**: queues migrate in parallel (`--workers`), each queue's
  run batches post in parallel (`MIGRATION_FEEDBACK_WORKERS`), and destination
  queues are listed once per workspace instead of once per queue.
  `--byoc-migration` sets `MIGRATION_FEEDBACK_WORKERS` to `--workers` unless it
  is set.

### Fixed
- **No duplicate destination queues**: queues with the same name are created
  one at a time, and a failed destination listing fails the queue instead of
  creating a second copy.
- **Workspace discovery paths**: base URLs ending in `/api/v1` no longer probe
  `/api/v1/api/v1/workspaces`, and a `405` on `/workspaces` falls through to
  `/orgs/current/workspaces`, also in the org-key connection check.

## [0.0.94] - 2026-11-19

### Fixed
- **Resume after a crash in a throttled run**: the dataset and experiment
  items are written to the state file before any worker starts, so `resume`
  finds them even if the run stops before the next save.
- **No duplicate feedback on resume**: per-record `POST /feedback` now sends a
  stable id derived from the source record, as multipart feedback already did.
  A `409` for that id counts as already migrated.
- **Run timestamps stay consistent on resume**: an experiment's time shift is
  written to the state file before its runs are sent, so a resume after a
  crash replays runs with the same timestamps.
- **A failed destination experiment listing is not cached**: an error on any
  page now falls back to per-experiment lookups and is retried on the next
  lookup, instead of hiding existing experiments for the rest of the run.
- **Ctrl-C stops a parallel run**: queued datasets and experiments are dropped
  and running ones stop at their next request, instead of the run continuing
  until all queued work is done.
- **Throttled state writes are timed**: a skipped write now happens when the
  interval is up, even if no later checkpoint comes. Writes are fsynced.
- **Connection pool sized to the workers**: the source and destination clients
  keep `workers x feedback workers` connections per host instead of 10.

## [0.0.93] - 2026-11-19

### Changed
- **Faster dataset migration** (`datasets`, `migrate-all`, `resume`):
  experiments migrate in parallel on `--workers` threads, as datasets already
  did. Dataset lookups and experiment listings run in parallel too. Existing
  destination experiments are listed once per dataset, not once per
  experiment. Examples with attachments download and upload in parallel, and
  examples without attachments in the same batch go through the bulk endpoint
  instead of one SDK request each. (#188)
- **State file writes are throttled** during dataset and resume runs: at most
  every `MIGRATION_STATE_SAVE_INTERVAL` seconds (default 5), always at the end,
  and atomically (a crash never leaves a truncated state file). The file is no
  longer indented. (#188)
- **`--byoc-migration` removes the per-request delay** unless
  `MIGRATION_RATE_LIMIT_DELAY` is set. (#188)

## [0.0.92] - 2026-11-18

### Fixed
- **Single-domain self-hosted destinations**: `traces` ingest and dataset
  attachment uploads keep `/api/v1` on the SDK client URL, so they reach the
  API instead of the web UI (which answered `405`). (#185)
- **Feedback on SmithDB-only destinations**: per-record `POST /feedback` now
  sends the destination experiment as `session_id`, plus the run's
  `start_time`, and its `trace_id` when the tool recorded that `start_time`
  while replaying the run. Multipart feedback (`MIGRATION_FEEDBACK_MULTIPART`)
  sends the recorded `start_time` too. (#180)
- **Experiments and `traces` from SmithDB-only sources**: run queries use
  `POST /api/v2/runs/query` where `/info` reports SmithDB-only query serving,
  or after `/api/v1/runs/query` answers `501`. Everywhere else, LangSmith Cloud
  included, v1 stays in use because it reports each run's tier. On a
  SmithDB-only source, `traces` goes by the project's tier, so short-lived
  projects are skipped and recorded as an issue. (#182)
- **`queues --byoc-migration` on newer instances**: queue runs are listed and
  linked through the queue items API where an instance has it, checked
  separately for source and destination. Every run still in the queue is
  copied, whoever's key runs the migration; archived runs are still left out.
  (#181)

### Added
- **`MIGRATION_NO_DEPRECATED_FALLBACK`**: fail instead of falling back to a
  deprecated endpoint. With it set, run queries use v2 wherever it exists.
  (#181, #182)

### Security
- Bumped `certifi` 2025.11.12 → 2026.10.23 (SEC-3846), along with the routine
  dependency updates in #173–#179.

## [0.0.91] - 2026-10-22

### Added
- **`queues --byoc-migration`**: pairs every workspace by ID and links each
  queue's runs to the destination queue without prompting; run it after the
  trace storage migration. Review progress is not copied; a queue whose runs
  fail to link stays failed so `resume` retries it, and runs the source lists
  without a session or start time are recorded as a verified downgrade.

### Fixed
- **Org-scoped keys on BYOC destinations**: a bare `403 Forbidden` from
  `/datasets` no longer fails the connection check.
- **Empty experiment tables**: examples with attachments keep their source
  `created_at`.

## [0.0.90] - 2026-10-21

### Fixed
- **V1 charts on V2-only destinations**: self-hosted sources keep legacy V1
  chart series, which LangSmith SaaS rejects with `400 - V1 chart series
  cannot be saved`. The chart migrator now converts such charts with the
  destination's `POST /v1/platform/charts/convert-v2` endpoint and retries
  the create/update; once a destination rejects V1, later charts convert
  before the first write. Series the converter skips are exported for
  manual apply with their skip reasons (`chart_v2_conversion_skipped`), on
  both the create and the update path.
- **Section fallback on chart rejection**: the V1 rejection no longer
  triggers the retry-without-section fallback, which dropped section
  placement for every later chart.
- **Chart re-run dedupe for V2 charts**: existing destination charts are
  matched by `filter_definition.project_ids`, including the narrower project
  scope the converter keeps when series and common filters name different
  projects, so re-runs no longer create duplicates of converted charts.

## [0.0.89] - 2026-10-15

### Changed
- **BYOC skips feedback replay**: `datasets --byoc-migration` now migrates
  experiment metadata without replaying runs or feedback. Experiments are saved
  as completed, and resume restores the saved feedback policy. Explicit
  `--skip-runs` outside the BYOC profile still migrates feedback.

### Fixed
- **Org-scoped API keys**: connection checks verify workspace discovery when
  dataset access requires `X-Tenant-ID`, allowing `datasets --byoc-migration`
  to reach workspace mapping. Single-workspace migrations now map explicitly
  so their requests also include the workspace header. Invalid keys and
  permission failures still fail authentication.

## [0.0.88] - 2026-10-15

### Fixed
- **`--preserve-ids` example re-runs**: an existing example matched by ID is
  now updated when only its inputs changed (inputs were not compared before).
- **Resume keeps ID and run replay policy**: new sessions save `preserve_ids`
  and `skip_runs`, and `resume` restores them instead of using the current
  invocation's flags. Older sessions keep the current configuration. Invalid
  saved settings are rejected on load.

## [0.0.87] - 2026-10-14

### Added
- **`--preserve-ids`**: create datasets, examples, experiments, runs and
  feedback with their source IDs (`MIGRATION_PRESERVE_IDS=true` also works).
  Re-runs match existing resources by ID, runs keep their original
  `dotted_order` and timestamps, and a destination dataset or experiment that
  already uses the same name under a different ID is reported as a conflict.
- **`datasets --skip-runs`**: with `--include-experiments` and `--preserve-ids`,
  migrate experiments and feedback without replaying runs, for destinations
  that receive run data by another path under the same IDs.
- **`datasets --all-workspaces`**: migrate every source workspace into the
  destination workspace with the same ID, with no workspace prompt; a source
  workspace without a counterpart is an error.
- **`datasets --byoc-migration`**: one flag for the self-hosted to BYOC run,
  implying `--preserve-ids`, `--non-interactive`, `--all`, `--all-workspaces`,
  `--include-experiments` and `--skip-runs`.

## [0.0.86] - 2026-09-24

### Fixed
- **Workspace access before invite acceptance**: `users` stages pending workspace
  memberships for new and previously invited organization members, including
  different mapped roles across workspaces. Accepting the organization invite
  activates all staged workspace access without a second migration run. Existing
  pending workspace roles are reconciled, respecting `--skip-existing` and
  `--dry-run`. Unsupported targets and permission failures remain explicit
  blockers with remediation guidance.

## [0.0.85] - 2026-09-24

### Fixed
- **Run-rule attachment requirements**: omit `require_attachments: false` when
  creating code evaluators to preserve the default behavior. Preserve `true`
  and report that the destination requires code evaluator v2, including in
  failure remediation, instead of silently changing evaluator behavior.
- **Dataset attachment migration**: a source instance that returns
  root-relative presigned attachment URLs (e.g.
  `/api/v1/public/download?jwt=...`, as self-hosted/BYOC instances do) had
  every attachment silently skipped, since the URL had no host to send the
  request to. These are now resolved against the source instance and, like
  trace attachment downloads, pinned to the source's own host with
  redirects refused. Also, the destination's `/info` is now fetched (once
  per migration, non-fatally) so the LangSmith SDK can see
  `dataset_examples_multipart_enabled` and actually include attachments in
  the upload instead of silently stripping them.

### Documentation
- **`traces` is documented as self-hosted-only in practice**: writing historical
  run timestamps depends on the destination's ingest time-window enforcement
  being warn-only (`V1_INGEST_ENFORCE_TIME_WINDOW_EXCLUDED_ORGS`, default
  `["*"]`, a deployment-level setting alongside the 24h
  `RUN_POST_START_TIME_WINDOW_HOURS` / `RUN_PATCH_START_TIME_WINDOW_HOURS`
  windows). Self-hosted and BYOC operators can set it; on LangChain-managed
  SaaS it is a per-org allowlist customers cannot configure, so only roughly
  the last 24 hours of traces are accepted and the pre-flight canary stops with
  `historical_ingest_rejected`. Exporting *out* of SaaS via `--to-archive` is
  unaffected. New README limitation, a note in `traces --help`, and the
  remediation hint is now part of the `historical_ingest_rejected` issue text.

## [0.0.84] - 2026-09-09

### Added
- **`traces --to-archive s3://bucket/prefix` / `--from-archive s3://...`**: keep
  the archive in S3 instead of on a local disk, with no window staged to local
  disk first (single attachments over 8 MiB may still use a temp file). Same
  layout as on disk, so `aws s3 sync` moves an archive either way and both read
  the same. Needs the `s3` extra: `uv tool install
  'langsmith-data-migration-tool[s3]'`.

  - A window is uploaded in parts and appears only once complete, so there is no
    `.partial` stage on S3 and `--allow-incomplete` is local-only. All the bytes,
    including the last part, are sent while the window is being built; publishing
    it afterwards is a single request that carries no data. That keeps an
    interrupted export leaving an unbroken sequence, at thousands of windows.
  - Unfinished uploads are aborted on exit. They are invisible in a bucket
    listing and still cost money, so set a lifecycle rule as a backstop for what
    a hard kill leaves behind (see README).
  - Resuming costs one listing per project rather than one check per window.
  - Transfer tuning via flags or `MIGRATION_S3_*` environment variables: part
    size, upload/download concurrency, range size, pool, timeouts, retries,
    endpoint (MinIO/Ceph), encryption, storage class. Defaults suit a modest
    link, and the effective values are printed in the pre-flight table.
  - Credentials come from the usual AWS chain. Static `AWS_*` variables cannot be
    refreshed, so an export outliving a session token stops partway — safely, and
    re-running continues.

- **`traces --to-archive DIR` / `--from-archive DIR`**: save traces to disk as
  compressed files, and load them into a destination later. Useful for
  air-gapped transfers, or for capturing once and loading into several places.

  One file is written per project and time window:
  `<archive-dir>/<workspace>-<id>/<project>-<id>/<start>__<end>.tar.zst`

  - Files hold run data, not ready-made HTTP bodies, so the destination project
    can be changed on load and the format does not depend on SDK internals.
  - A file is written as `.partial` and renamed once finished, so `ls` shows
    what completed. Renames happen in time order, so an interrupted export
    leaves an unbroken sequence — never a gap in the middle.
  - An empty window still gets a file, so "looked, found nothing" is different
    from "not looked at yet".
  - To resume, run the same command again; finished windows are skipped. One
    Ctrl-C finishes the windows already in flight and loses nothing, a second
    aborts. Exit code 130, and the command to continue is printed.
  - Archives are read as untrusted input: member names must match known
    patterns, decompressed size is capped, and an unknown `format_version` is
    rejected.
  - Window files are `0o600` and each project's own directory is `0o700`. Any
    parent directory the tool has to create gets your umask's default, which is
    usually `0o755`, so create the archive root yourself with `chmod 700` (or run
    under `umask 077`) if that matters. **Not encrypted** — an archive is
    plaintext trace data.
  - Make sure you run using the same time window - or remove the archive
    directory before running

- **`traces --since` / `--until`**, both required, both absolute timestamps.
  They replace `--max-age-days` / `--min-age-days` and avoid the problem of
  ever-sliding time windows due to `now()` being always different.

- **`traces --compress-level` / `--prefetch-windows`**: the upload body is now
  zstd-compressed by the same worker threads that fetch the data, so
  compression is off the critical path and the level can be chosen. The default
  (level 3, with long-distance matching) shrinks the body far more than the
  level 1 the SDK uses on its own; how much depends on the data, so measure
  yours with `--dry-run`. `--prefetch-windows` (default 4)
  fetches several windows at once; **uploads stay serial and oldest-first
  regardless**, which is what stops a failure leaving a gap.
  `--no-compress-upload` sends uncompressed.

- **Long-lived trace migration (`traces`)**: New command that migrates traces
  whose `trace_tier` is `longlived` between deployments. Run `id`, `trace_id`,
  `parent_run_id`, `dotted_order` and all timestamps are preserved verbatim
  (there is no time-shifting option); tracing projects are mapped rather than
  assumed equal. Attachments and offloaded `inputs`/`outputs` are fetched
  through the tool's own configured HTTP session — with the blob host validated
  and redirects refused — and re-inlined, so a failed fetch is reported rather
  than migrating a run with a placeholder. Writes go through
  `multipart_ingest` in batches that keep a trace together where it fits inside
  the destination's advertised limits. A single trace bigger than a limit is
  still sent whole, so that batch goes over it; and if a batch is refused it is
  split in half by run to find the run at fault.

  There is **no resumable checkpoint**: for each `(project, time window)` slice it
  ingests `source_ids - dest_ids` and re-queries to confirm the difference is
  empty, so the diff is the work-list, the skip-list and the completeness proof
  at once. A run the destination already holds is never re-sent: a fully
  ingested run is immutable (its `end_time` is persisted), so it cannot be
  repaired in place — repair means re-migrating that window into a fresh
  destination project. Re-run instead of resuming, and `resume` says so. Each
  project's outcome is still recorded under `.langsmith-migrator/`. A pre-flight canary verifies the destination still
  accepts historical timestamps before your traces are migrated - it leaves one
  run in a `langsmith-migrator-canary` project, which nothing deletes - and destination
  projects are created with an explicit long-lived trace tier,
  scoped one project at a time. Run `model-pricing` before `traces`: token and
  cost rollups are recomputed by the destination, not replayed. Deliberately
  not wired into `migrate-all`.

- **Custom model pricing migration (`model-pricing`)**: New command to migrate
  workspace-custom model price entries between instances/workspaces via
  `/model-price-map`. Only workspace-custom entries are copied; the global
  built-in prices (which already exist in every workspace) are skipped.
  Migration is idempotent — an equivalent entry already on the destination is
  updated in place (or skipped with `--skip-existing`), and a server-side
  uniqueness conflict is treated as already-migrated. Also wired into
  `migrate-all` (Step 8) with a `--skip-model-pricing` flag.

### Changed
- **`traces --window` is in hours now, not days** (default 24, was 1). Sub-day
  windows are the normal case — a busy project wants about 1.7 h — and writing
  that as `0.07` of a day is unreadable. Fractions still work.
- **An archive has a workspace directory above the project one**, named
  `<workspace-name>-<workspace-id>`: the name so it is readable, the ID so two
  workspaces with the same name cannot share a directory. `--from-archive`
  accepts the archive root or a single workspace directory.
- **Window labels in the output show the time, not just the date** —
  `2026-09-01T22:00..23:00Z` rather than `2026-09-01..2026-09-01`, which looked
  identical for every window in a day.
- **The per-window progress line names its project**, because under `--verbose`
  the project header has scrolled away by the time the summary prints.
- Verbose query lines say `scan` or `fetch` instead of `query`. A fetch is one
  request per ID batch, so its page counter always read `p1`.

### Removed
- **`traces --max-age-days` and `--min-age-days`.** A relative age means a
  different moment each time it is read, which caused three bugs: window
  filenames changed between runs, so a resumed export re-did everything instead
  of skipping it; the two bounds were read moments apart, so a range that was an
  exact multiple of `--window` grew a spurious sub-second window at the end; and
  neither was visible in the output. Absolute `--since` / `--until` remove all
  three, and the grid-snapping workaround the first two had needed.

### Fixed
- **Payload fetches shrink their ID batch on a 413/502/503 or read timeout**
  instead of failing the project outright. 500 IDs of a heavy project is about
  355 MB, which the gateway will not serve. The query timeout also went from
  30 s to 120 s.
- **A 429 gets its own retry budget.** It used to share three attempts with
  server errors, so it gave up after ~6 s of backoff against a limit measured in
  minutes, killing a whole project.
- **A 409 on upload no longer reports runs that did land as blocked.** Uploads
  are sent with `attempts=1`: a blind retry of a large batch the server accepted
  slowly earns a 409, which made 1,025 written runs look rejected.
- **`ChunkedEncodingError` is retried.** It is not a `ConnectionError` subclass,
  so it was never in the retry list — and it is exactly what a full connection
  pool produces. Pool size now matches the number of reader threads.
- **Run data is copied before the upload body is built.** The SDK's serializer
  removes `inputs`/`outputs`/`events` and more from the dict it is handed, so a
  retry would have re-sent runs with no content.
- **Both ends of the time range come from one clock reading**, and fields the
  source does not have are left out when creating a destination project (a null
  `start_time` was a 422).
- **An export now reports a run the source listed but never returned**, rather
  than counting it as saved — an export has no read-back check to catch it.

## [0.0.83] - 2026-07-31

### Added
- **`resume --retry-exhausted`**: Also retry items that have used up their retry
  budget. Previously the only way to get such an item moving again was to edit
  the session state JSON by hand.

### Fixed
These four defects compounded on a self-hosted migration where a WAF in front of
both instances intermittently refused requests: ~2,700 items failed permanently,
583 experiments were left empty on the destination without any error saying so,
and the summary misattributed the whole thing to feedback replay.

- **Proxy/WAF 403s are retried instead of killing the item**: LangSmith always
  returns JSON error bodies, so a 401/403 whose body is **not** JSON came from an
  intermediary (proxy, load balancer, WAF) that refused the request before it
  reached LangSmith. Those now raise a new retryable `UpstreamRejectionError`
  and go through the normal exponential backoff, and the error message says the
  response did not come from LangSmith. Genuine LangSmith permission failures
  still raise `AuthenticationError` and still fail fast in a single request, so
  a misconfigured key is not slowed down. The borrowed response body is
  sanitized (control characters and escape sequences stripped, whitespace
  collapsed, truncated) before it reaches the console or on-disk state, since it
  comes from a source outside our control.
- **A failed source run query no longer reports success**: when
  `POST /runs/query` against the source failed, `migrate_runs_streaming` logged
  it and broke out of the loop, leaving the failed-run counter at zero. The
  caller concluded the run stage had succeeded and advanced to feedback, so the
  experiment was created on the destination **containing no runs** and the only
  visible symptom was `feedback replay incomplete (0/N migrated)`. The failure
  now records a `run_query_failed` issue and propagates, so the item is marked
  failed with the real error. A page cursor advances only after its buffered runs
  are written; failed writes retain the current cursor for a safe replay.
- **One failed pass no longer exhausts an item's retry budget**:
  `update_item_status` incremented `attempts` on *every* status change,
  including `pending -> in_progress` and `-> completed`. A single failing pass
  through an experiment burned four increments against a cap of three, making
  the item permanently unresumable. `attempts` now counts failures only.
- **Complete experiments are no longer reported as failed**: feedback replay
  counted every record it fetched as "found" but did not count records a
  previous pass had already replayed (which are skipped by fingerprint) as
  migrated. A fully migrated experiment therefore reported `0/N` and was marked
  failed on every subsequent run, and could never reach a verified state.
  Already-replayed records now count toward completion, and `feedback_verified`
  is set only when every record is accounted for. Source feedback query failures
  propagate instead of verifying an empty or partial inventory. Genuine gaps
  (unmapped runs, failed creates) still report with a per-cause breakdown.

## [0.0.82] - 2026-07-29

### Added
- **Selective Fleet agent migration (`fleet`)**: The `fleet` command could
  previously migrate **all** agents in a workspace or **none**
  (`--skip-agents`), with no way to target a subset. Two new options scope the
  agents phase:
  - **`--agent <name-or-id>`** (repeatable): migrate only the named agent(s),
    matched against each source agent's name **or** ID, so the two forms can be
    mixed in one invocation. Useful for relocating a handful of specific agents
    into a team workspace without touching everyone else's.
  - **`--agents-owned-only`**: restrict the listing to the Fleet `user`
    audience (agents owned by or directly shared with the authenticated source
    user), skipping workspace-shared agents owned by others. Without it, both
    the `user` and `tenant` audiences are queried and merged with dedup by
    agent ID.

  `--skip-agents` is rejected when combined with either flag. Selectors that
  match no source agent are reported as a warning under `--verbose`.
  **Downstream cascade is automatic**: schedules, triggers, and usage limits
  key off the agent map built in the agents phase, so they scope to the
  selected agents with no extra flags. Default behavior with neither flag is
  unchanged.
- **Engine issue migration (`issues`)**: New `issues` command migrates
  LangSmith Engine resources between instances: per-project issues-agent
  configs (`/v1/platform/sessions/{id}/issues-agent`) and detected issues
  (`/v1/platform/issues`).
  - Only tracing projects that have Engine data (an issues-agent config or
    detected issues) are mapped/created on the destination; projects are
    matched by name, auto-created when missing, and restricted to real tracing
    projects (experiment/test-run sessions are excluded).
  - Issues-agent configs are recreated with source-instance-only fields
    (`latest_thread_id`, `latest_run_id`, tenant, counters, timestamps)
    stripped.
  - Detected issues are migrated as metadata (including the Engine-authored
    `proposed_fix` and `fix_prompt`); run links (`traces`), `actions`, and
    `fix_branch`/`fix_pr_number` are not carried over.
  - Idempotent: issues-agent configs and issues already present on the
    destination are skipped (issues dedup by `session_id` + `name`).
  - `--session <name-or-ID>` scopes the migration to a single tracing project.
  - Adds `--session` and `--skip-issues` to `migrate-all` (Step 6, before Fleet).

## [0.0.81] - 2026-07-27

### Added
- **Context Hub migration (`contexts`)**: New command to migrate Context Hub
  agents and skills (the versioned agent/skill repos backing the LangSmith
  Context Hub) between instances/workspaces via the SDK directories API
  (`push_agent`/`push_skill`, `pull_agent`/`pull_skill`). Replays the **full
  commit history** by default: it enumerates each context's commit chain with
  `list_prompt_commits` (which works for directory-type repos) and pushes every
  commit oldest-to-newest, chaining `parent_commit`. Because directory commits
  are content-addressed, the destination reproduces the source's exact commit
  hashes and history. Repo metadata (description, readme, tags, is_public) is
  applied on the first commit. Pass `--latest-only` to copy just the latest
  commit as a single fresh commit instead. **Commit tags** are migrated by
  default too - including the `production` / `staging` environment tags behind
  the Context Hub promote feature - by re-creating each tag on the destination
  pointing at the commit with the same content-addressed hash; pass `--no-tags`
  to skip, and tags whose target commit is absent on the destination (e.g. under
  `--latest-only`) are skipped and reported. Cross-instance, linked-repo
  references (`skills/...`, `agents/...`) have their source commit pins stripped
  so links resolve to the destination's latest commit of each linked repo, and
  the downgrade is reported; `--same-instance` preserves pins verbatim. Use
  `--agents-only` / `--skills-only` to scope by type and `--all` to skip the
  selection prompt. Also wired into `migrate-all` (Step 7) with a
  `--skip-contexts` flag. Listing matches the Context Hub UI: it lists via the
  raw `/repos` endpoint and hides externally-sourced contexts
  (`source=external`, e.g. Agent Builder drafts with UUID handles) by default
  via `exclude_source=external` plus a client-side guard; pass
  `--include-external` to migrate them too.

## [0.0.80] - 2026-07-15

### Added
- **Fleet resource migration (`fleet`)**: New `fleet` command migrates LangSmith
  Fleet resources between instances, including agents, shared skills, MCP servers,
  integrations, auth providers, schedules, triggers, webhooks, usage limits, and
  sandbox policies. Resources are migrated in dependency order with automatic
  cross-reference remapping (skill repo handles, agent IDs in dependent resources,
  sandbox policy IDs, auth provider IDs). MCP server URLs are stable external
  identities and are preserved. Secrets and auth provider client
  secrets are exported as placeholders with remediation steps since those values
  are write-only. Per-user OAuth connections and infrastructure-level OAuth
  provider configuration require manual re-setup on the destination. Also adds
  `--skip-fleet` to `migrate-all`, cursor-based pagination support
  (`CursorPaginationHelper`), a `put` method on `EnhancedAPIClient`, and
  root-relative URL construction in `_prepare_url` for Fleet endpoints at
  `/v1/fleet/*` (bypassing the `/api/v1` base path).

### Changed
- **Fleet agents always skip existing**: All Fleet migrators skip resources that
  already exist on the destination, regardless of the `--skip-existing` flag.
  This prevents overwriting org-scoped infrastructure (auth providers, MCP servers)
  that may already be correctly configured.
- **Fleet agent model substitution**: When the source agent's model ID is not
  available on the destination, the tool substitutes a model from the same
  provider if available, or falls back to the first available model. A warning
  is logged for each substitution.
- **Fleet agent shared_users filtering**: The `shared_users` permission lists are
  filtered against the destination workspace's active member list. Only user IDs
  that exist on the destination are kept; others are removed with a warning. If
  the member list can't be fetched, all `shared_users` are stripped as a safety
  measure.
- **Fleet agent ownership warning**: The tool warns when the destination API key
  is not a Personal Access Token (`lsv2_pt_*`), since agent ownership requires a
  PAT. Workspace API keys produce agents with no owner that are invisible.

### Fixed
- **Fleet agent listing**: Agent listing now queries both `audience=user` (owned
  + directly-shared) and `audience=tenant` (workspace-shared) and merges with
  dedup, since the default list only returns owned agents.
- **Fleet schedule dedup**: Schedules are checked against existing destination
  schedules by cron expression before creating, preventing duplicate cron
  conflicts on re-runs.
- **Fleet auth provider conflict handling**: Auth providers with reserved
  built-in slugs (e.g. `salesforce-oauth-provider`) are skipped with a warning
  instead of failing when the API returns a 409 conflict.

## [0.0.79] - 2026-07-06

### Fixed
- **Chart discovery `422 end_time must be set`**: Chart read/list requests
  (`POST /charts`) now send a bounded, non-null `end_time` (a 1-day window) in
  all three discovery paths (`_list_charts`, `_build_dest_section_map`, and the
  `_enrich_chart` fallback) instead of `end_time: None`. The server's list
  endpoint runs its stats fan-out even for metadata-only (`omit_data`) reads,
  and that path rejects a null `end_time` with a 422, which caused source chart
  discovery to fail so that no charts were migrated. Sending a bounded window
  keeps the request well under the server's data-point cap and lets discovery
  succeed while the server-side fix is pending.

## [0.0.78] - 2026-06-23

### Added
- **Headless chart project mapping (`charts --project-mapping`)**: The `charts`
  command now accepts an explicit source->destination project ID mapping as a
  JSON string or file path, mirroring the existing `rules --project-mapping`
  flag. This runs the mapping with no interactive TUI, so chart migration can be
  driven from a backend/CI onboarding job. Mutually exclusive with
  `--map-projects`.
- **`migrate-all --project-mapping`**: The same headless JSON/file mapping is now
  available on `migrate-all`, feeding both rules and charts, so an entire
  migration can run non-interactively. Mutually exclusive with `--map-projects`.

## [0.0.77] - 2026-06-11

### Added
- **User export CSV**: Added `export-users` to export active org and workspace
  members to the same members CSV format accepted by `users --members-csv`,
  with source/destination selection, org-only export, and workspace filtering.

### Fixed
- **Workspace member API compatibility**: User and role migration now reads
  workspace memberships from the current `/workspaces/current/members/active`
  endpoint, restoring workspace member migration against current LangSmith APIs.
- **Workspace/project mapper keyboard UX**: Mapper tables now open assignment
  dialogs when a focused row is selected with `Enter`, and destination pickers
  support `Up`/`Down` browsing while search input keeps focus.

## [0.0.76] - 2026-05-18

### Fixed
- **Chart project mapper ID handoff**: Pressing `Enter` on a unique destination
  suggestion in the `--map-projects` TUI now records the ID-bearing destination
  row instead of the raw typed name, so charts and rules receive the source-ID
  mapping that their dependency validators require.
- **Chart mapping validation**: ID-based project mapping flows no longer count
  unresolved text destinations as mapped, and chart dependency validation now
  rejects saved mappings whose destination project ID is no longer present in
  the active destination workspace.
- **Chart remediation resume state**: A successful chart project remap now marks
  the earlier chart-dependency blocker resolved so later `resume` runs do not
  keep exiting on stale blocked migration state.

## [0.0.75] - 2026-05-18

### Changed
- Experiment run migration now rewrites every run's `start_time`, `end_time`,
  `dotted_order` timestamps, and `events[].time` (plus the parent experiment's
  `start_time`/`end_time`) by a per-experiment delta so the newest timestamp
  lands at "now" on the destination. This works around the destination's
  `POST /runs/batch` 24-hour timestamp window; without it, historical
  experiments would have zero runs migrated. Relative offsets between runs
  within an experiment are preserved exactly. The delta is persisted in
  migration state per experiment so resume replays use the same shift as the
  initial attempt. When `end_time` is missing or malformed, the shift falls
  back to `start_time` so partially-corrupt experiment metadata still gets
  a valid anchor.
- Bumped `langsmith` 0.7.31 → 0.8.5.

### Security
- Bumped `urllib3` 2.6.3 → 2.7.0 to pick up fixes for two high-severity
  advisories: GHSA-mf9v-mfxr-j63j (decompression-bomb safeguard bypass on
  `HTTPResponse.drain_conn()` and Brotli streaming reads) and
  GHSA-qccp-gfcp-xxvc (sensitive headers not stripped on cross-host redirects
  when using `ProxyManager.connection_from_url`).

## [0.0.74] - 2026-05-04

### Fixed
- **Chart API payload hardening**: Chart create and update requests now normalize structured project filters to the destination API's `session` shape, rewrite serialized `project_id` filter attributes to `session_id`, and strip server-owned series IDs/null fields before writes.
- **Duplicate-title chart updates**: Existing chart detection now matches duplicate chart titles by destination session filters before PATCH, avoiding updates to the wrong chart when multiple projects share stock chart titles.
- **Chart verification and diagnostics**: Post-write verification now tolerates API-normalized null/server fields, accepts create-response verification when list refetch lags, and exports clearer diagnostics for invalid chart filter semantics.

## [0.0.73] - 2026-05-01

### Fixed
- **Chart string-filter dependency guards**: Cross-workspace chart migration now detects source project IDs that remain only inside serialized filter strings and blocks with a single unresolved dependency diagnostic instead of allowing unmapped source IDs to survive chart remapping.

## [0.0.72] - 2026-05-01

### Fixed
- **Chart project ID mapping**: `charts --map-projects` and `migrate-all` now use source project IDs as the mapping key, show duplicate same-name source projects as separate TUI rows, persist explicit project mappings for `resume`, and complete chart dependency IDs by selected project name before migration.
- **Chart dependency diagnostics**: All-chart runs now block once when project/session dependencies remain unmapped, with the source IDs, map size, and workspace pair recorded, instead of exporting every chart with `dest_session_id: null`.
- **Chart filter rewriting**: Chart migration now rewrites mapped project IDs inside serialized string filter expressions as well as structured `project_id`, `session_id`, and `session` fields.

## [0.0.71] - 2026-05-01

### Fixed
- **Chart project/session remapping**: Chart migration now applies source→destination project mappings to every project/session dependency in chart payloads, including nested `session` lists and charts with multiple project filters, instead of depending on a single nullable `dest_session_id`.

## [0.0.70] - 2026-05-01

### Fixed
- **Nested chart project/session filters**: `charts --map-projects` now discovers project dependencies nested inside chart filter trees, so remediation/resume metadata records the mapped destination session instead of `null` for charts whose filters use nested `session` lists.

## [0.0.69] - 2026-05-01

### Fixed
- **Workspace-scoped chart project mappings**: `charts --map-projects` and workspace-level project mappings now resolve duplicate project names within the active source/destination workspace pair before saving chart destination session metadata.
- **Chart resume without project dependencies**: `resume` no longer blocks global or dataset-only charts that legitimately have no destination session mapping, while still re-resolving chart items that do depend on a source project/session.

## [0.0.68] - 2026-04-29

### Fixed
- **Chart resume mode changes**: `resume` now detects stale chart `--same-instance` metadata, re-resolves the destination project/session for the current source/destination context, and checkpoints with clear guidance if remapping cannot be resolved safely.

## [0.0.67] - 2026-04-29

### Added
- **Rules annotation queue remapping**: Rules that target annotation queues now reuse saved queue mappings or exact-name destination queue matches, and export for remediation when the queue dependency cannot be resolved safely.

### Fixed
- **Rules project mapping**: `langsmith-migrator rules --project-mapping ...` now rewrites source project IDs embedded in `filter`, `trace_filter`, and `tree_filter` payloads, including dataset-associated rules whose project scope is hidden inside the rule filter body.
- **Chart dependency remapping**: Chart migration now records unresolved project/session/dataset dependencies for manual remediation instead of posting charts with source IDs, while preserving dataset IDs in true same-instance chart runs.

## [0.0.66] - 2026-04-29

### Added
- **CSV workspace role unionization**: Multiple CSV rows for the same user and workspace can now be combined into one effective workspace assignment. Built-in workspace roles collapse to the highest-privilege built-in role, while custom ABAC roles are materialized through managed union roles so all required source policy attachments are preserved.
- **Automation-ready users sync remediation**: Authoritative single-instance sync now reports Organization Admin PAT blockers consistently when active members or pending invites cannot be managed by the destination key.
- **Expanded users CSV examples**: Added scenario CSVs for multi-workspace roles, source-of-truth removals, and pending invites with mixed workspace role rows.

### Fixed
- **ABAC role preservation with Workspace Admin**: Workspace Admin rows no longer bypass custom ABAC role unionization when the same user also has custom roles for the same workspace.
- **Pending invite permission handling**: 401/403 `not allowed` failures while cancelling pending invites now surface the Org Admin PAT remediation instead of falling through to an unsupported-cancel result.
- **Authoritative pending invite reconciliation**: Pending invites with extra workspace grants are refreshed during CSV source-of-truth sync instead of being treated as valid supersets.
- **Policy materialization safety**: Synthetic union roles are not mapped unless all required custom ABAC policy clone and attach operations succeed.

## [0.0.65] - 2026-04-21

### Added
- **Wheel artifact verification**: Test and release workflows now build the wheel and fail fast if the CLI module or console entry point metadata is missing from the published artifact.

### Fixed
- **CLI wheel packaging**: Narrowed the `.gitignore` `main.py` rule to the repository root so `langsmith_migrator/cli/main.py` is included in built wheels again, restoring `pip` and `uv` installs.

## [0.0.64] - 2026-04-10

### Added
- **Command-local headless users mode**: `users --non-interactive` now works as a subcommand-local alias for the global `--non-interactive` flag, making cron-style single-instance CSV sync runs easier to schedule.

### Fixed
- **Headless credential handling**: `users` now fails fast with a clear non-interactive configuration error instead of trying to prompt for API keys when running headless.

### Changed
- **README release parity**: Updated the release install snippets and `users` documentation to show the command-local headless mode and the new `0.0.64` wheel URLs.

## [0.0.63] - 2026-04-10

### Added
- **Expanded CSV role-name support**: `users --members-csv` now recognizes `Organization Operator`, `Organization Viewer`, `Workspace User`, and `Workspace Viewer`, and ambiguous case-insensitive matches now call out the exact candidate roles.
- **Grouped remediation guidance**: Resolution summaries, `resume`, and remediation bundles now collapse repeated blockers into grouped actionable next steps.

### Fixed
- **Single-instance workspace invites**: Workspace-only CSV rows now sync required custom workspace roles before org invites and attach initial workspace access directly to the org invite when the target instance supports it.
- **Pending invite reconciliation**: Existing pending org invites are now reused only when they already include the requested workspace access, and otherwise are refreshed so phase 3 does not fail on missing workspace state.
- **Workspace membership endpoint compatibility**: Workspace membership create, update, and delete operations now prefer workspace-scoped endpoints and fall back to legacy tenant endpoints when needed.
- **CSV validation guidance**: Empty `langsmith_role` errors now explain whether the row expects an org-scoped or workspace-scoped role.

### Changed
- **README parity**: Updated release snippets, command coverage, users sync docs, workspace scoping, and remediation/resume documentation to match the current CLI surface.

## [0.0.62] - 2026-04-09

### Changed
- **User sync release confidence**: expanded unit and mocked functional coverage for the single-instance `users` sync flow, including stricter CLI guardrail validation and selective custom-role syncing from CSV input.
- **LangSmith API boundary coverage**: added request-layer tests for auth failures, rate-limit retry metadata, workspace scoping headers, and invalid JSON handling to make real-instance user sync regressions easier to catch before release.

## [0.0.61] - 2026-04-09

### Added
- **Single-instance CSV sync mode**: `users --single-instance` / `--instance` now supports applying CSV-driven access changes directly to one LangSmith target, with workspace-ID validation and an explicit preflight summary.
- **Authoritative CSV reconciliation**: `users --csv-source-of-truth` / `--sync` can now remove org users, pending invites, and workspace memberships that are missing from the CSV during single-instance runs.

### Fixed
- **Selective custom-role syncing**: custom roles are now created only when they are selected directly or required by the chosen org or workspace members, avoiding unnecessary destination role creation during user migration.
- **Workspace identity refresh**: workspace member sync now refreshes destination org identities through a shared cache helper before applying workspace memberships.
- **Release install snippets**: README install commands now point at the current release wheel filename.

### Changed
- **Dependencies**: refreshed the pinned Python dependency set and bumped `langchain-core` to `1.2.28`.
- **CI**: bumped `codecov/codecov-action` to `v6`.

## [0.0.60] - 2026-04-08

### Added
- **Role-name CSV input for user migration**: `users --members-csv` now accepts human-readable `langsmith_role` values with optional `workspace_id` / `workspace_name`, making org-scoped and workspace-scoped membership imports easier to author.
- **Role-name resolution safeguards**: Built-in LangSmith roles and custom role display names are resolved deterministically, with clear validation for ambiguous or unknown CSV role labels.

### Fixed
- **Headless workspace safety**: Non-interactive multi-workspace runs now fail safely when no valid workspace mapping is available instead of falling through unscoped.
- **Saved workspace mapping validation**: Persisted workspace mappings now record source/destination instance URLs and are ignored when they no longer match the current migration context.
- **Experiment reference example migration**: Unmapped `reference_example_id` values are now dropped with a warning instead of replaying invalid source IDs into the destination instance.
- **Resume session selection**: Interactive `resume` once again honors the selected saved session, while non-interactive runs keep latest-session behavior.
- **Resume command cleanup**: Resume execution now uses explicit orchestrator cleanup without depending on context-manager support, preserving CLI reliability in tests and real runs.

## [0.0.57] - 2026-03-31

### Added
- **User and role migration**: New `users` CLI command migrates custom workspace roles, org members, and workspace memberships between LangSmith instances.
- **Custom role sync**: Matches built-in roles by name and creates/updates custom roles by display name with full permission mapping.
- **Workspace member migration**: Per-workspace-pair member migration with `--map-workspaces` support.
- **Granular control**: `--roles-only` to sync only custom roles, `--skip-workspace-members` to skip workspace-level migration.
- **Resume support**: Added `org_member` and `ws_member` item types to the resume workflow.

## [0.0.56] - 2026-04-01

### Added
- **migrate-all charts support**: Included chart migration as step 5 in `migrate-all`, with same-instance detection and migration-state tracking.
- **Charts skip flag for migrate-all**: Added `--skip-charts` to bypass chart migration when desired.

### Improved
- **Wizard control for charts**: Users can now explicitly skip charts from the interactive `migrate-all` wizard prompt even when charts are available.
- **Workspace/project mapping parity**: `migrate-all` chart migration now honors workspace-scoped and project-mapped flows consistently.

## [0.0.55] - 2026-04-01

### Fixed
- **CLI log noise**: Suppressed low-signal `run compression is not enabled` output during normal migration runs
- **Release workflow reliability**: Made release publishing idempotent when the tag/release already exists

## [0.0.54] - 2026-03-31

### Removed
- **Trivy vulnerability scanner**: Removed Trivy scan and SARIF upload steps from security workflow

### Fixed
- **Workspace mapper cursor**: Preserve cursor position when navigating workspace mapper TUI

### Changed
- **LangSmith SDK**: Bumped minimum `langsmith` dependency to `>=0.7.23`

## [0.0.53] - 2026-03-31

### Added
- **Comprehensive CLI functional test suite**: End-to-end test coverage for all CLI commands including datasets, queues, prompts, rules, charts, migrate-all, resume, and workspace flows
- **Migration resolution regression tests**: Coverage for experiment resume, state resolution, and remediation bundle preservation

### Fixed
- **Rules enable defaults**: Aligned `--create-enabled` / `--rules-create-enabled` flag behavior across `rules` and `migrate-all` commands to match documentation
- **Migration reliability**: Addressed gaps in state resolution, remediation bundle preservation on resume, and resolver CLI flows
- **Ruff lint**: Removed unused `commits_by_hash` variable in prompt migrator

## [0.0.51] - 2026-03-10

### Added
- **Workspace TUI "Create all unmapped" bulk action**: Press `c` in the workspace mapper TUI to mark all unmapped source workspaces as "create new" in one keystroke
- **All commands iterate all workspace pairs**: `queues`, `prompts`, `rules`, and `charts` now iterate every mapped workspace pair when using `--map-workspaces`, matching the behavior of `datasets` and `migrate-all`

### Fixed
- **Workspace scoping for queues/prompts/rules/charts**: Previously these commands only activated the first workspace pair and silently ignored the rest; resources now land in the correct workspace

### Removed
- Internal `_activate_workspace_or_cancel` helper (replaced by per-command workspace iteration loops)

## [0.0.50] - 2026-03-06

### Added
- **`.env` file support**: API keys and configuration are now auto-loaded from a `.env` file on startup via `python-dotenv`

### Improved
- **Project Mapper TUI**: Redesigned destination picker to be text-input-first — type a destination name directly with existing projects shown as filterable suggestions below
- **Project Mapper UX**: Fixed focus stealing when typing in the destination name input
- **Project Mapper UX**: Updated help text to clarify `Enter/Space` opens the destination editor

### Fixed
- **TUI Key Handling**: App-level priority keybindings (`s`, `m`, `u`, `a`, `q`) no longer intercept keystrokes when the destination picker modal is open

## [0.0.42] - 2026-02-02

### Fixed
- **Experiment Run Migration**: Fixed `trace_id does not match first part of dotted_order` validation errors
  - Root runs now correctly set `trace_id = run_id` (API requirement)
  - Child runs properly look up `trace_id` from mapping set by root run
  - Added `_regenerate_dotted_order()` to remap UUIDs in dotted_order field
  - Runs sorted by dotted_order to ensure parents processed before children
  - Generate new UUIDs for destination runs to avoid conflicts
  - Remove None values from run payloads to avoid 422 errors

### Improved
- **API Error Messages**: Enhanced error detail extraction to handle validation errors and various error response formats

### Added
- **Dev Dependencies**: Added pytest as dev dependency

## [0.0.41] - 2026-02-02

### Added
- **Production Readiness Audit Fixes**: Comprehensive error handling and robustness improvements
- **New Exception Classes**: `AuthenticationError` (401/403) and `ConflictError` (409) for explicit HTTP status handling
- **Batch Error Tracking**: `BatchResult` and `BatchItemResult` classes to track individual item success/failure in batch operations
- **Thread Safety**: Thread locks for shared state access during parallel migrations
- **Attachment Validation**: Size limits (100MB max) and content-type validation for attachment downloads
- **URL Validation**: Configuration validates URL format (must include scheme)
- **CLI Input Validation**: `--batch-size` (1-1000) and `--workers` (1-10) now use IntRange constraints
- **Environment Variable Documentation**: CLI help text now shows environment variable names

### Fixed
- **Silent Data Loss**: Batch operations now track which items failed instead of returning `[None]`
- **Authentication Errors**: 401/403 errors now raise `AuthenticationError` with clear guidance
- **Conflict Handling**: 409 errors now raise `ConflictError` for proper duplicate handling
- **Bare `except:` Clauses**: Replaced 3 bare except clauses with specific exception types
- **Rate Limiting**: Added `Retry-After` header support and maximum backoff cap (60 seconds)
- **Network Errors**: Now handles `Timeout`, `ReadTimeout`, and `socket.timeout` in addition to `ConnectionError`
- **Response Validation**: All API responses now validated before accessing fields
- **Environment Parsing**: Safe parsing of numeric environment variables with try-catch

### Changed
- **API Client**: `test_connection()` now returns `Tuple[bool, Optional[str]]` (success, error_message)
- **Orchestrator**: `test_connections_detailed()` now returns 4-tuple with error messages
- **Logging**: Filtered field warnings in rules migration changed from "info" to "warning" level
- **Chart Migration**: Added verbose logging when charts are filtered out

### Security
- **Attachment Downloads**: Enforces size limits during streaming to prevent memory exhaustion
- **Content-Type Validation**: Validates attachment MIME types before download

## [0.0.4] - 2025-02-02

### Added
- **Feedback Migration**: New `FeedbackMigrator` class to migrate feedback records for experiment runs
  - Automatically migrates feedback when using `--include-experiments` with datasets
  - Maps run IDs correctly between source and destination
- **CLAUDE.md**: Development guidance file for Claude Code

### Fixed
- **Multi-experiment Run Migration**: Fixed bug where only the first experiment's runs were migrated
  - Now queries runs per-experiment instead of all at once (LangSmith API only processes first session ID in list)
  - Added detailed logging for run migration progress
- **SSL Option**: Added `@ssl_option` decorator to all CLI commands for consistent SSL handling

### Changed
- **README.md**: Simplified from ~430 lines to ~170 lines for better readability
  - Kept full Limitations section for transparency
  - Condensed installation, configuration, and usage sections
- **Experiment Prompt**: CLI now prompts whether to include experiments when running `datasets` command

## [0.0.3] - 2025-01-15

### Fixed
- **Dataset Migration**: Fixed metadata migration with upsert support
- **Example Migration**: Improved example metadata handling

## [0.0.2] - 2025-12-08

### Added
- **Rules Migration**: Full support for v3+ evaluator rules
  - Automatic project and dataset ID mapping
  - Support for LLM evaluators with hub prompts
  - Support for code evaluators
  - `--create-enabled` flag to control rule state on creation
  - Rules created as disabled by default to bypass secrets validation
- **Prompt Migration**: Enhanced prompt migration with model configuration
  - Proper parent commit handling for existing prompts
  - `include_model=true` support for evaluator prompts
  - 409 conflict handling for up-to-date prompts
- **Enhanced Error Handling**:
  - Detailed error messages for evaluator validation failures
  - Better guidance for missing secrets/API keys
  - Improved 409 conflict resolution

### Changed
- Rules are now created as **disabled by default** to bypass API key/secrets validation
  - Use `--create-enabled` flag to create rules as enabled
  - Helpful post-migration message explaining how to enable rules
- Improved prompt commit handling with automatic parent commit detection
- Better verbose logging for debugging migration issues

### Fixed
- Fixed "RunnableSequence must have at least 2 steps" error for v3+ evaluators
- Fixed parent commit validation failures when updating existing prompts
- Fixed 409 errors being incorrectly reported as failures when prompts are up-to-date

## [0.0.1] - 2025-12-08

### Added
- Initial release of LangSmith Data Migration Tool
- Dataset migration with examples and attachments support
- Experiment migration alongside datasets
- Annotation queue migration with configurations
- Project rules migration with automatic ID mapping
- Prompt migration with version history support
- Chart and dashboard migration with automatic section creation
- Interactive CLI with user-friendly selection UI
- Connection testing functionality
- All-in-one migration wizard (`migrate-all` command)
- SSL certificate verification options for self-hosted instances
- Batch processing and concurrent workers for performance
- Dry-run mode for testing migrations
- Comprehensive error handling and retry logic
- Progress tracking and verbose output options
- Session management with resume capability

### Features
- **Dataset Migration**: Migrate datasets with examples and file attachments
- **Experiment Migration**: Transfer experiments and their runs
- **Annotation Queues**: Migrate queue configurations and settings
- **Project Rules**: Copy automation rules between instances with automatic project mapping
- **Prompts**: Migrate prompts and their version history
- **Charts**: Transfer monitoring charts and dashboards
- **Interactive TUI**: User-friendly command-line interface with search and selection
- **Automatic Mapping**: Smart ID mapping for projects, datasets, and resources

### Documentation
- Comprehensive README with installation instructions
- Usage examples for all commands
- Troubleshooting guide
- Configuration documentation
- API reference for core classes

[Unreleased]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.103...HEAD
[0.0.103]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.102...v0.0.103
[0.0.102]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.101...v0.0.102
[0.0.101]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.100...v0.0.101
[0.0.100]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.99...v0.0.100
[0.0.99]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.98...v0.0.99
[0.0.98]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.97...v0.0.98
[0.0.97]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.95...v0.0.97
[0.0.95]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.94...v0.0.95
[0.0.94]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.93...v0.0.94
[0.0.93]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.92...v0.0.93
[0.0.92]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.91...v0.0.92
[0.0.91]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.90...v0.0.91
[0.0.90]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.89...v0.0.90
[0.0.89]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.88...v0.0.89
[0.0.88]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.86...v0.0.88
[0.0.86]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.85...v0.0.86
[0.0.85]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.84...v0.0.85
[0.0.84]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.83...v0.0.84
[0.0.83]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.82...v0.0.83
[0.0.82]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.81...v0.0.82
[0.0.81]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.80...v0.0.81
[0.0.80]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.79...v0.0.80
[0.0.79]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.78...v0.0.79
[0.0.78]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.77...v0.0.78
[0.0.77]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.76...v0.0.77
[0.0.76]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.75...v0.0.76
[0.0.75]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.74...v0.0.75
[0.0.74]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.73...v0.0.74
[0.0.73]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.72...v0.0.73
[0.0.72]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.71...v0.0.72
[0.0.71]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.70...v0.0.71
[0.0.70]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.69...v0.0.70
[0.0.69]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.68...v0.0.69
[0.0.68]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.67...v0.0.68
[0.0.67]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.66...v0.0.67
[0.0.66]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.65...v0.0.66
[0.0.65]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.64...v0.0.65
[0.0.64]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.63...v0.0.64
[0.0.63]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.62...v0.0.63
[0.0.62]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.61...v0.0.62
[0.0.61]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.60...v0.0.61
[0.0.60]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.59...v0.0.60
[0.0.59]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.58...v0.0.59
[0.0.58]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.57...v0.0.58
[0.0.57]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.56...v0.0.57
[0.0.56]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.55...v0.0.56
[0.0.55]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.54...v0.0.55
[0.0.54]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.53...v0.0.54
[0.0.53]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.52...v0.0.53
[0.0.52]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.51...v0.0.52
[0.0.51]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.50...v0.0.51
[0.0.41]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.4...v0.0.41
[0.0.4]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.3...v0.0.4
[0.0.3]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.2...v0.0.3
[0.0.2]: https://github.com/langchain-ai/langsmith-data-migration-tool/compare/v0.0.1...v0.0.2
[0.0.1]: https://github.com/langchain-ai/langsmith-data-migration-tool/releases/tag/v0.0.1
