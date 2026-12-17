# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
Before 1.0, minor versions may change the storage schema.

## [Unreleased]

Initial public release, to be tagged 0.1.0, of `durable-workflows` and
`durable-workflows-macros`, extracted from an engine that has run in
production on MySQL since August 2026.

### Fixed

- Treat Vitess-wrapped MySQL deadlocks as transient rollbacks. A retry uses
  the transient backoff and outage limit without spending the fault budget.

- Treat MySQL proxy connection resets as transient database outages.
  The runtime restarts affected tasks with bounded backoff and checks
  durable state after a lost commit response.

- Batch activity claims sample database time and check idle topics in one
  read after acquiring the topic locks. Topics with lease holders still
  reconcile expired attempts and count occupied slots before claiming work.

- Acquire the schedule state row exclusively before reconciliation to avoid
  shared lock upgrades between concurrent MySQL pollers.

- Skip queue lookups for schedules that cannot queue. QueueOne looks up the
  oldest queued run through a new index, including on idle ticks for recovery.
  Applications that copy the migrations and use QueueOne should apply the
  additive queue index before upgrading.

- Keep MySQL activity health reads selective as successful history grows and
  apply the dead-letter alert cap after checking for successful replacements.
- Emit exhausted activation and activity dead-letter errors when the runtime
  commits those outcomes. Health reports still include outstanding failures.
  Successful restart and replacement completions log their lineage.

### Added

- `RuntimeHandle::coordinator_wake()` gives local producers a cloneable
  handle to wake the idle workflow coordinator with `notify_one()` after
  a successful commit. Periodic polling continues at the configured interval.

- Journaled workflows written as `async fn` with `#[durable_flow]`, and
  derive macros for workflows, activities and schedules (`DurableWorkflow`,
  `DurableActivity`, `DurableSchedule`).
- Activities with per-activity attempts, timeouts, leases with fencing
  tokens, and fixed or exponential backoff with jitter; retryable and
  permanent errors are distinct.
- Activity definitions can opt in to selecting effective timeout and lease for
  a claimed attempt from the decoded payload and valid stored timing. The
  saved command and retry budget remain intact.
- Topics with a per-topic concurrency cap shared by every process.
- Child workflows, timers and approvals with expiry.
- Time-zone aware cron schedules with misfire (skip / catch up) and overlap
  policies.
- Idempotent starts with deduplication keys, activity operation keys, and
  recoverable restarts of failed or blocked workflows.
- Admin query, control (pause, resume, cancel, restart, retry, approvals,
  schedule pause/resume/run-now) and metrics
  services; a health scanner with a pluggable alert sink; readiness
  reporting; graceful shutdown.
- `DurableError::is_transient`: whether the database aborted the
  transaction with a deadlock, serialization failure or lock wait timeout
  that a retry of the whole transaction can clear.
- Two database backends, one per build, selected with mutually exclusive
  cargo features: `postgres` (default; PostgreSQL 14+) and `mysql`
  (MySQL 8.0.16+ and 8.4, InnoDB). CI runs the full suite on MySQL 8.0 and
  8.4 and on Postgres 14 and 17.
- `DurableConnection` and `DurablePool` aliases for the backend's
  diesel-async connection and bb8 pool.
- A `migrations` module: the baseline SQL for each backend ships in the
  crate, as `MIGRATIONS` (Diesel `EmbeddedMigrations`), `BASELINE_UP_SQL`,
  and `apply(database_url)`, which records versions in
  `__diesel_schema_migrations`.
- A test-only `fake-clock` feature that lets tests override the database
  clock. Never enable it in production.
- `docs/INVARIANTS.md` (protocol invariants), a Quint model of the core
  protocol in `spec/`, and reproduction tests for the known gaps in
  `tests/gaps.rs`.
- `durable_workflows::sql_types`: the SQL types of the id columns
  (`sql_types::WorkflowId`, `ActivityId`, `ApprovalId`, `ScheduleRunId`), so
  downstream code can name the SQL type of an id column of the public
  `schema` (for example `impl Expression<SqlType = sql_types::WorkflowId>`).
- `CoordinatorConfig::step_timeout` (default 20 s, a third below the
  30 s default lease; must be non-zero): the longest a workflow `step` may
  run before the activation fails. Both constructors reject a timeout at or
  above `lease_duration`. Keep it below `lease_duration` with a
  margin: a step that times out after its lease expired races lease
  recovery by another runtime, and the lost T-C3 records no activation
  attempt (G3).
- `RuntimeConfig::restart_window` (default 10 minutes; must be non-zero):
  `max_task_restarts` now counts restarts of one task within this window,
  not over the process lifetime.
- `MAX_RETRY_DELAY_SECS` (`i64::MAX / 2_000` seconds): the largest retry
  delay `RetryPolicy::fixed` and `RetryPolicy::exponential` accept.
- Visibility for benign activation outcomes (G1): `activate_one` counts each
  activation it skips by `observability::BenignActivationKind` (`FenceMiss`,
  `Transient`) in process-local `observability::ActivationCounters`
  (`get(kind)`), read through `RuntimeHandle::activation_counters` or
  `WorkflowCoordinator::activation_counters`. More than
  `RuntimeConfig::max_transient_activation_errors` (default 10; must be
  non-zero) transient errors within
  `RuntimeConfig::transient_activation_error_window` (default 5 minutes; must
  be non-zero) add `HealthAlert::TransientActivationErrors` to the next health
  report and its `HealthAlertSink` call. `HealthAlert` is now
  `#[non_exhaustive]`.
- Kani proofs (`cargo kani -p durable-workflows`, Kani 0.68.0) for the
  pure-logic helpers: retry delay and jitter (no panic for any input, the
  jitter bound, the database millisecond range, capped doubling, never
  decreasing in the attempt), the supervisor's restart budget (window
  reset, the count never wraps), UTF-8 truncation (the longest
  char-boundary prefix that fits), id newtype construction, and status
  text parsing and predicates. A separate `kani` CI workflow runs them on
  PRs that touch those modules, on main, weekly and on demand. The crate
  declares `cfg(kani)` as an expected cfg. No public API change.

### Changed

Compared with the production-internal version it was extracted from:

- An activation by a runtime's coordinator wakes that runtime's activity
  dispatcher and starts its idle backoff over. Before, an activity scheduled
  while the dispatcher slept waited out the rest of the sleep, up to 10
  seconds, and a chain of workflows that each schedule one activity paid
  part of a backoff step at every link. No public API change.
- A panic in an activity handler is an attempt outcome, not a runtime
  failure. The handler future is polled inside an unwind boundary, so a
  panic becomes a retryable attempt failure with the new public category
  `ACTIVITY_PANIC_CATEGORY` (`"panic"`): it takes the activity's retry
  policy and dead-letters at `max_attempts`. Before, it failed the activity
  dispatcher task, spent restart budget, and a handler that panicked on
  every attempt could stop the whole runtime. A workflow `step` panic was
  already caught this way (G3).
- The supervisor restarts a failed task after an exponential backoff
  instead of a fixed delay: `restart_backoff` (default 1 s) doubling after
  each restart up to the new `RuntimeConfig::max_restart_backoff` (default
  60 s; a value below `restart_backoff` keeps the delay fixed), and back to
  `restart_backoff` once the task has run for the new
  `RuntimeConfig::task_healthy_after` (default 2 minutes; must be
  non-zero). Setters `with_max_restart_backoff`, `with_task_healthy_after`.
- A task that fails on a transient database error no longer spends
  `max_task_restarts` (#4). Transient means the database rolled the
  transaction back (`DurableError::is_transient`) or could not be reached:
  a refused, reset or closed connection, a pool checkout timeout, a server
  that is shutting down, starting up or read-only after a failover, or
  Vitess/PlanetScale "primary is not serving" and `code = Unavailable`
  during a tablet restart or reparent. One classifier
  (`DurableError::transience`, crate-private) serves the supervisor and the
  G1 activation and claim paths. Only other errors and panics count against
  the budget. A task whose transient failures last longer than the new
  `RuntimeConfig::max_transient_outage` (default 15 minutes; must be
  non-zero) with no healthy run between them still stops the runtime, so a
  database that stays down is not retried unseen forever. Every task
  failure is still logged, now with `failure_kind` and `restart_in_ms`.
- When the supervisor cancels the runtime (restart budget exhausted,
  transient outage limit, or an activity-execution manager failure), it
  logs one `durable runtime stopped` error with the task, the `reason`
  and the last error.
- The handler traits `WorkflowHandler`, `ActivityHandler`, `DurableFlow`
  and `ScheduleHandler` use native `async fn` in traits instead of
  `#[async_trait]` (breaking for implementors). Each method is declared
  `fn ..(..) -> impl Future<Output = ..> + Send`; implement it as a plain
  `async fn`. A handler future that is not `Send` is a compile error at the
  impl (`activity_handler_future_not_send` compile-fail case). The registries
  still box each call's future once, in their object-safe adapters, so
  execution, leases, fencing, retries and tracing are unchanged. Rustc no
  longer proves `Send` for a `Pin<Box<dyn Future + Send + 'async_trait>>` at
  every impl, which cuts the type- and borrow-check time of crates with many
  handlers. Migration: delete `#[async_trait]` from every impl of these
  traits, and drop the `async-trait` dependency if nothing else uses it.
- The `#[doc(hidden)]` re-export `durable_workflows::async_trait` is removed
  (breaking for code that used it); `#[durable_flow]` no longer emits it.

- `RetryPolicy::from_validated` is removed (breaking for code that called
  the `#[doc(hidden)]` hatch): it built a policy without checking the retry
  bounds. Every `RetryPolicy` outside the crate is now within the bounds
  (`retry_policy_unchecked_constructor` and `retry_policy_field_private`
  compile-fail cases). Migration: use
  `RetryPolicy::fixed` or `RetryPolicy::exponential` (they return `Result`),
  or `from_checked` in a `const` context.
- `StartOptions::deduplication_key` is no longer a public field (breaking):
  the key and the engine's restart lineage are one private enum, so a
  start cannot carry both (this was a runtime `InvalidDefinition` check,
  now removed). Migration: set the key with `with_deduplication_key(key)`
  and read it with the new `deduplication_key() -> Option<&str>`;
  `options.deduplication_key = Some(key)` becomes
  `options = options.with_deduplication_key(key)`.
- Id columns are typed (breaking): each id column in `schema` has its own
  SQL type per id (a `BIGINT` on the wire) and reads and writes it as the
  matching id newtype (`WorkflowId`, `ActivityId`, `ApprovalId`,
  `ScheduleRunId`), so a query that compares one table's id with another's
  is a compile error (E0277; `id_swapped_in_query` compile-fail case). The
  public row structs in `persistence` (`WorkflowRow`, `ActivityRow`,
  `ApprovalRow`, `ScheduleRunRow`, the attempt, event and progress rows,
  and their `New*` inserts) have id fields of the id types, not `i64`. A
  stored id that is not positive fails to decode with a deserialization
  error. `WorkflowRow::wait_reference_id` stays a plain `Option<i64>`,
  because it names a workflow, an activity or an approval by `wait_kind`.
  `WorkflowClaim::workflow_id()` and `ActivityClaim::activity_id()` return
  the id directly, not a `Result`. Migration: build ids with
  `WorkflowId::new(raw)` (each id's `new` returns `Result`), read the raw
  value with `.get()`, compare id columns with the id itself
  (`durable_workflow::id.eq(workflow_id)`, not `workflow_id.get()`), load
  id columns as the id type (`.first::<WorkflowId>(..)`), write
  `wait_reference_id` and raw-SQL binds as `id.get()`, and drop the
  `?`/`expect` after the two claim id accessors.
- Id deserialization is checked (breaking): serde decodes each id newtype
  through its `new` (`#[serde(try_from = "i64")]`, `TryFrom<i64>` returning
  `DurableError::InvalidId`), so a JSON body, query string or path segment
  with `0` or a negative id is a deserialization error instead of an id
  value. This covers the id fields of the admin filters
  (`WorkflowListFilter::root_workflow_id` / `schedule_run_id`,
  `ActivityListFilter::workflow_id`, `ApprovalListFilter::workflow_id`).
  Serialization and the OpenAPI schema are unchanged (the plain integer).
  Migration: a caller that sent a non-positive id to mean "none" omits the
  field instead; an HTTP layer that decodes a `Path<WorkflowId>` or
  `Query<..Filter>` now rejects such a request before it runs a query.
- The database clock is typed (breaking): `persistence::database_now_millis`
  returns a `DbMillis` (epoch millis on the database clock), not an `i64`,
  and every function that takes the current time takes one:
  `TimerMaterializer::wake_one` / `materialize_one`,
  `ApprovalExpiryMaterializer::expire_one` / `materialize_one`,
  `ScheduleMaterializer::materialize_schedule`,
  `ScheduleRegistry::reconcile_state`, `HealthScanner::scan_once`,
  `observability::emit_schedule_materialization_alert`, and the admin
  `list_topic_metrics_at` / `list_approvals_at`. A raw `i64` or a host
  wall-clock stamp passed there is a compile error (E0308;
  `db_millis_raw_i64_argument` compile-fail case). `DbMillis` has no
  arithmetic operators (`db_millis_add_operator`, E0369), no `From<i64>`
  and no `Default`; durations go through `plus(Duration) -> Result`,
  `plus_millis`, `checked_plus_millis`, `saturating_plus_millis`,
  `saturating_minus_millis` and `millis_since`. Persisted values are
  unchanged. Timestamp columns and row struct fields now use `DbMillis`;
  duration and count columns stay `BIGINT`/`i64`. Raw `i64` values no longer
  compare with timestamp columns (`timestamp_column_raw_i64`, E0277).
  Report fields and external JSON remain plain integers. Migration: pass the
  value `database_now_millis` returns as is; read raw millis with
  `.get()` for an external value; wrap a value read from raw SQL (or a test fixture)
  with `DbMillis::from_database_millis(raw)`; replace `now + ms` with
  `now.plus_millis(ms)?` or `now.plus(duration)?`.

- Every library transaction declares its trace step through the type
  system: a transaction callback gets a `tx::Trace` that starts
  `Undeclared`, and it can only return success through the `Committed`
  value a `Declared` trace builds, so an undeclared transaction does not
  compile. This replaces the source-scan unit test and its allow-list
  (`every_transaction_site_declares`). `DurableStore::start`,
  `start_or_restart_recoverable` and
  `AdminControlService::restart_workflow` no longer open an inner savepoint
  for the start they run: they run the start in their own transaction with
  its `Trace`. No public API or recorded trace shape changes (the trace
  interface version is unchanged).
- `RetryPolicy` deserialization checks the same bounds as
  `RetryPolicy::fixed` / `exponential` and fails for a policy out of
  bounds (it accepted any value). An activity row whose stored
  `retry_policy_json` does not decode is quarantined at claim
  (`invalid_row`, reason `invalid_bounds`, G10) instead of failing later
  with a decode error; lease recovery requeues such a running row due now
  so the next claim quarantines it. The worker decodes the policy once, at
  claim. The derive macros build the policy with the new `#[doc(hidden)]`
  `RetryPolicy::from_checked`, which checks the bounds too, in a `const`
  block (a compile error out of bounds). Migration: none for
  policies the engine wrote; a hand-edited out-of-bounds policy now
  quarantines its row (recover it with `retry_activity`). The trace
  interface is v6: activity images record `retry_policy_json`.

- The test-only `fake-clock` and `trace-model` features are a compile
  error in a build without debug assertions (the `release` profile), so
  they cannot reach a release binary. Tests and the trace pipeline build in
  the dev/test profiles and are not affected.

- Removed the public host-clock function `persistence::now_millis()`.
  Persisted times and due/expiry comparisons use the database clock
  (`persistence::database_now_millis(&mut connection)`); a caller that
  writes a time into a durable table must read that clock, not the host's.
- New persisted activity status `cancelling`: an application cancel or
  operator pause of a running activity moves it to `cancelling` instead of
  `cancelled`/`pending`; it keeps its lease, open attempt and topic slot
  until its handler stops or its lease expires, then settles to `cancelled`
  (terminal workflow) or `pending` (paused). Every process must run the new
  code before such a row can appear: an older worker neither renews nor
  settles it (it recovers only through lease expiry on a new process).
  `ActivityWorker::heartbeat` returns `FencedWrite` for a revoked claim.

- `WorkflowStatus` and `ActivityStatus` are `#[non_exhaustive]`. A
  downstream exhaustive `match` on either needs a wildcard arm (breaking),
  so new statuses can ship in a minor release.
- More public enums are `#[non_exhaustive]` (breaking for a downstream
  exhaustive `match`; add a `_` arm): the errors `DurableError`,
  `ActivityError`, `WfError`, `WorkflowDispatchError` and
  `ActivityDispatchError`, and `WorkflowTransition`, `StoredTransition`,
  `BackoffPolicy`, `MisfirePolicy`, `OverlapPolicy`,
  `LocalTimeDisposition`, `ScheduleStateReconcileOutcome`,
  `ProgressSeverity`, `ProgressReportOutcome`, `admin::ScheduleHealthIssue`
  and `admin::TimelineEntry`. Building their values is unchanged.
  `WorkflowEvent` and `BackendKind` stay exhaustive: a new event or backend
  is meant to break every `match` that must handle it.
- `RuntimeConfig`, `CoordinatorConfig`, `WorkerConfig` and
  `observability::HealthScannerConfig` are `#[non_exhaustive]` and have a
  `with_<field>` setter for every field, so fields can be added in a minor
  release. A struct expression outside the crate, including
  `RuntimeConfig { idle_delay, ..RuntimeConfig::default() }`, no longer
  compiles (E0639). Migration: start from `default()` and chain setters,
  `RuntimeConfig::default().with_idle_delay(Duration::from_millis(150))`.
  Fields stay public for reading and assignment. Bounds are still checked
  where the config is used (`DurableRuntime::new`,
  `WorkflowCoordinator::new`, `ActivityWorker::new`, `HealthScanner::new`).
- The remaining string-typed status and kind columns of the public row
  types are enums, like `WorkflowStatus`: `WorkflowRow::wait_kind` and
  `NewWorkflowRow::wait_kind` are `Option<persistence::WaitKind>`,
  `ApprovalRow::status` and `NewApprovalRow::status` are
  `persistence::ApprovalStatus`, `ScheduleRunRow::status` and
  `NewScheduleRunRow::status` are `persistence::ScheduleRunStatus`, and
  `ActivityAttemptRow::outcome` and `NewActivityAttemptRow::outcome` are
  `Option<persistence::AttemptOutcome>` (breaking for code that reads or
  builds these rows with strings; `as_str()` gives the old text). All four
  are `#[non_exhaustive]`. The persisted text and the admin view types are
  unchanged. Loading a row whose column holds a value outside the enum is
  an `InvalidState` error instead of a string the engine never wrote.
- Every transaction the library opens runs at READ COMMITTED on both
  backends. This closes gap G4 for library transactions. MySQL with binary
  logging needs `binlog_format=ROW` (the 8.x default). The `*_with_conn`
  methods run in the caller's transaction at the caller's isolation level.
- The schema is one baseline migration per backend with snake_case column
  names.
- Keys (deduplication, topic, schedule, operation) compare by exact bytes on
  both backends: MySQL tables use `utf8mb4_bin`, and topic metrics no longer
  merge topics whose names differ only in case or accents.
- A start that collides on the restart key (`uq_durable_workflow_restart`)
  returns `DurableError::Conflict` and leaves the caller's transaction
  usable (it returned `InvalidState`). A PostgreSQL repeatable-read test now
  proves that unrelated work commits in the same caller transaction after
  this conflict.
- Cancelling a workflow cancels every generation of the child workflows it
  owns (the child and its recovery or restart successors), and theirs, in
  the same transaction (G11): `DurableStore::cancel_with_conn`,
  `AdminControlService::cancel_workflow`, an admin restart that
  supersedes a paused or blocked source, and a
  `DurableStore::start_or_restart_recoverable` that supersedes a blocked
  workflow (reason `a successor recovery generation was started`). A child is owned when the flow
  started it with `WfCtx::child` (key `child:{parent}:{command}`); a child
  started with `WfCtx::child_with_key` may be shared and keeps running. The
  child's history records `workflow_cancelled` with the reason
  `parent workflow {id} cancelled: {reason}`, and its running activities are
  revoked to `cancelling` like any cancel. The cascade locks parent before
  child, so it can deadlock with a child that finishes at the same moment;
  the database aborts one side, and the error `is_transient()`: retry it.
- `StartOptions::restarted_from_workflow_id` and `StartOptions::root_workflow_id`
  are crate-private (N3): only a recoverable start and the admin restart set
  a restart source, so an application can no longer start a "successor" of a
  live workflow or take a failed workflow's restart key. Use
  `start_or_restart_recoverable` or `AdminControlService::restart_workflow`.
  Struct-update syntax (`StartOptions { .., ..StartOptions::default() }`) no
  longer compiles outside the crate; use the new builders
  `StartOptions::with_schedule_run_id` and `StartOptions::with_available_at`.
- `ScheduleHandler::start_occurrence` takes `&mut DurableConnection`. It must
  return every error and must not continue after a failed statement
  (Postgres aborts the transaction); use `connection.transaction(..)` for a
  savepoint.
- `RetryPolicy::fixed` rejects a `delay_secs`, and
  `RetryPolicy::exponential` a `max_secs`, above `MAX_RETRY_DELAY_SECS`
  with `InvalidDefinition`, so a delay with +100% jitter fits the database's
  millisecond range. `#[derive(DurableActivity)]` rejects the same values at
  compile time.
- The trace-checking interface is version 5 (`spec/README.md`, "Changes in
  v5"): `TW1_Claim` records the rows the claim quarantined, and `TW1_Error`
  is gone; `TX2_RecoverableStart`'s newest generation follows the restart
  chain and re-points waiting parents (G2, N1), and `TC2_RunChild` attaches
  to the newest generation of a keyed child (D4) and never to the caller or
  an ancestor (G8).
- Breaking: a `WorkflowCoordinator` holds at most one outstanding workflow
  claim, enforced by the type system. `claim_one` and `activate_one` take
  `&mut self`, and `claim_one` returns a `WorkflowClaim<'_, C>` that borrows
  the coordinator until it is activated or dropped, so a second `claim_one`
  while a claim is alive does not compile. `WorkflowClaim::activate(self)`
  replaces `WorkflowCoordinator::activate_claim(claim)`. This matches the
  model's one-claim-per-runtime rule (`TC1_Claim`). Use one coordinator per
  worker id; the trace checker maps a worker id to one model runtime.
- `AdminControlService::run_schedule_now` can return `Conflict` when the
  schedule's overlap policy is `SkipIfActive` or `QueueOne` and a run of the
  schedule is active (G12). It still ignores the pause.

### Removed

- `persistence::connection_last_insert_id`.

### Fixed

- G1: a coordinator commit that loses its fence (an operator paused or
  cancelled the workflow during its step, or another runtime recovered it)
  or hits a transient database error (deadlock, serialization failure, lock
  wait timeout) is logged by `activate_one` and no longer ends the
  coordinator task or uses up the runtime's restart budget.
  `WorkflowClaim::activate` still returns the error. The
  activity dispatcher retries after a transient `claim_batch` error, and the
  restart budget counts within `RuntimeConfig::restart_window`.
- G3: a `step` that panics or exceeds `step_timeout` is an activation
  failure, so the workflow fails after its activation attempts instead of
  stopping every runtime that claims it. A `panic = "abort"` build still
  aborts.
- G9: a parent that attaches to an existing child workflow locks the child
  before itself, the order the child's completion uses, so the two no
  longer deadlock.
- N4: a stale coordinator committing `RunActivity` or `WaitForApproval` for
  a workflow another runtime already recovered and advanced now gets
  `FencedWrite` instead of a duplicate-key database error.
- G10: one activity row the claim cannot run no longer makes
  `claim_batch`/`claim_one` fail on every topic and end the dispatcher. A
  row without a local definition is skipped; a pending row past its attempt
  cap or with invalid timeout/lease bounds is quarantined in the same
  transaction: dead-lettered with `last_error_category = "invalid_row"`,
  history `activity_quarantined`, and its workflow blocked. An operator
  `retry_activity` replaces it with a row built from the registered
  definition.
- Retry jitter no longer wraps: a jittered delay above `u64::MAX` seconds
  (once reachable through a stored policy) saturates at
  `u64::MAX` instead of wrapping to a short delay, so delays stay within the
  jitter bounds and never shrink as attempts grow.
- G2: `start_or_restart_recoverable` on a blocked child no longer strands
  the parents waiting on it. When the successor runs the same workflow
  version, each waiting parent (`waiting_child`, or `paused` on the child)
  now waits on the successor (history `child_wait_reattached` with
  `{from, to}`) and receives its outcome; otherwise the parents are woken
  with `child_failed` (category `child_superseded`), as after an operator
  restart.
- N1: `start_or_restart_recoverable` finds the newest generation by
  following `restarted_from_workflow_id` from the keyed row, so a recovery
  of a keyed child no longer supersedes or returns a different child of the
  same kind in the same tree.
- D4: `child_with_key` on a key whose row was superseded by a recoverable
  start attaches to the newest generation instead of the cancelled row.
- G6: a child deduplication hit found by the insert's conflict (a concurrent
  parent inserted the key first) is version-checked like one found by the
  pre-read, so a parent can no longer wait on a child of another definition
  version; the commit fails with `DefinitionMismatch`, an activation failure.
- G8: `child_with_key` resolving to the calling workflow or one of its
  ancestors is an activation failure (`InvalidDefinition`: "child key {k}
  resolves to workflow {id}, which is the caller or an ancestor") instead of
  a wait that never ends. The ancestors include those reached through
  restart lineage: a recovery or restart successor, which has no parent row
  of its own, counts the parent of the generation it restarted, so the
  recovery successor of a blocked child can no longer wait on the parent
  that waits on it. Wait cycles through keyed workflows that are not
  ancestors of each other are still not detected.
- N2: an application cancel or operator pause no longer frees the topic
  concurrency slot while the revoked handler still runs, so a cap-1 topic
  can no longer run two handlers. The row is `cancelling` until the worker's
  heartbeat learns of the revoke, cancels the handler and settles it (or the
  lease expires); a pause then resume does not claim the next attempt until
  the old one settles.
- N5: an activity whose handler ignored cancellation past its timeout and
  `shutdown_grace` could not be finished while the handler was inside a
  progress report: the report's transaction held the activity row, the
  finish waited on it, and nothing polled the handler again. The row stayed
  `running` until its lease expired (MySQL lock wait timeout) or the
  executor hung (Postgres). The executor now drops the handler future, which
  rolls back its transaction, before it finishes the attempt.
- G5: `ScheduleCalendar::next_after` is strictly later than its argument as an
  instant. A schedule upgraded (or first reconciled) in the second pass of a
  daylight-saving fall-back hour no longer points its cursor at an occurrence
  the first pass already ran, which made every later tick fail on the
  occurrence's unique key. An occurrence in a repeated hour fires once, at
  the earlier pass. A version upgrade sets the cursor to the new calendar's
  first occurrence after now that is strictly after the last materialized
  occurrence, so it never re-targets an occurrence that already ran, also
  when the upgrade changes the timezone; a new earlier slot still runs (daily
  08:00 changed to 07:00 at 05:00 runs today at 07:00).
- G12: admin run-now respects the schedule's overlap policy (see Changed).
- G11: cancelling or superseding a parent no longer leaves the children it
  owns running (see Changed).
- An activity whose handler returned while a lease renewal was in flight no
  longer loses its outcome when that renewal fails with a pool checkout or
  database error (not a fence miss) before the last confirmed lease
  deadline. The executor now runs T-W3, whose fence decides; before, it
  returned the error without T-W3, so lease expiry requeued a handler that
  had succeeded, or dead-lettered it on its last attempt.
- An application transaction that held a workflow row (for example
  `cancel_with_conn`, then slow work before its commit) no longer stalls
  activity claims on every topic when that workflow has an activity with an
  expired lease. Lease reconciliation in `claim_batch`/`claim_one` locks the
  workflow `FOR UPDATE SKIP LOCKED` and skips a held row; the activity stays
  expired, keeps its slot in the topic's in-flight count, and a later sweep
  reconciles it. Before, the sweep waited for the application transaction
  (Postgres: without limit; MySQL: until `innodb_lock_wait_timeout`) while it
  held every topic lock row.
