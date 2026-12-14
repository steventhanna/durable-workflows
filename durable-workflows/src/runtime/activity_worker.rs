use std::{any::Any, collections::HashMap, sync::Arc, time::Duration};

use super::unwind::panic_message;

use crate::DbMillis;
use diesel::{
    BoolExpressionMethods, ExpressionMethods, JoinOnDsl, NullableExpressionMethods,
    OptionalExtension, QueryDsl, SelectableHelper,
};
use diesel_async::RunQueryDsl;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use crate::{
    observability::lease_fingerprint,
    persistence::{
        self, ActivityRow, ActivityStatus, AttemptOutcome, NewActivityAttemptRow,
        NewWorkflowEventRow, WorkflowStatus,
    },
    schema::{durable_activity, durable_activity_attempt, durable_topic_lock, durable_workflow},
    store::close_attempt,
    tx::{self, Declared, Locked, Step, Trace, Tx, TxScope, Undeclared},
    ActivityContext, ActivityDispatchError, ActivityError, ActivityId, ActivityRegistry,
    ActivityResult, ActivityTiming, DurableError, DurablePool, ProgressReporter, RetryPolicy,
    ScheduleRunId, TopicRegistry, WorkflowEvent, WorkflowId,
};

/// T-W3 writes of a handler outcome. Only a `running` row takes one;
/// `finish_on_connection` settles a `cancelling` row with `settle_revoked`
/// before it reaches these writes.
macro_rules! fenced_activity {
    ($claim:expr) => {
        durable_activity::table
            .find($claim.row.id)
            .filter(durable_activity::status.eq(ActivityStatus::Running))
            .filter(durable_activity::attempt_count.eq($claim.attempt_number))
            .filter(durable_activity::lease_token.eq(&$claim.lease_token))
    };
}

/// The claim's attempt while it still holds its lease: `running`, or
/// `cancelling` after a revoke whose handler has not stopped yet (N2).
macro_rules! leased_activity {
    ($claim:expr) => {
        durable_activity::table
            .find($claim.row.id)
            .filter(durable_activity::status.eq_any(ActivityStatus::LEASE_HOLDERS))
            .filter(durable_activity::attempt_count.eq($claim.attempt_number))
            .filter(durable_activity::lease_token.eq(&$claim.lease_token))
    };
}

const CLAIM_CANDIDATE_SCAN_LIMIT: i64 = 32;
/// `last_error_category` of a row the claim quarantined (G10).
const INVALID_ROW_CATEGORY: &str = "invalid_row";

/// An activity outcome to report only after its fenced transaction commits.
enum ActivityTerminalLog {
    DeadLettered {
        activity_id: ActivityId,
        workflow_id: WorkflowId,
        kind: String,
        version: i32,
        topic: String,
    },
    Recovered {
        activity_id: ActivityId,
        workflow_id: WorkflowId,
        replaced_activity_id: ActivityId,
    },
}

impl ActivityTerminalLog {
    fn dead_lettered(row: &ActivityRow) -> Self {
        Self::DeadLettered {
            activity_id: row.id,
            workflow_id: row.workflow_id,
            kind: row.kind.clone(),
            version: row.version,
            topic: row.topic.clone(),
        }
    }

    fn emit(self) {
        match self {
            Self::DeadLettered {
                activity_id,
                workflow_id,
                kind,
                version,
                topic,
            } => tracing::error!(
                alert_kind = "activity_dead_lettered",
                activity_id = activity_id.get(),
                workflow_id = workflow_id.get(),
                definition_kind = %kind,
                definition_version = version,
                topic = %topic,
                "durable workflow health alert"
            ),
            Self::Recovered {
                activity_id,
                workflow_id,
                replaced_activity_id,
            } => tracing::info!(
                activity_id = activity_id.get(),
                workflow_id = workflow_id.get(),
                replaced_activity_id = replaced_activity_id.get(),
                "durable activity replacement succeeded"
            ),
        }
    }
}

#[derive(Default)]
struct ClaimObservations {
    quarantined: Vec<serde_json::Value>,
    dead_letters: Vec<ActivityTerminalLog>,
}

#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct WorkerConfig {
    pub heartbeat_interval: Duration,
    pub shutdown_grace: Duration,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            heartbeat_interval: Duration::from_secs(5),
            shutdown_grace: Duration::from_secs(30),
        }
    }
}

/// Builder-style setters. The struct is `#[non_exhaustive]`: start from
/// [`WorkerConfig::default`] and override fields with these. Bounds (non-zero
/// durations and counts) are checked where the config is used, not here.
impl WorkerConfig {
    #[must_use]
    pub const fn with_heartbeat_interval(mut self, heartbeat_interval: Duration) -> Self {
        self.heartbeat_interval = heartbeat_interval;
        self
    }

    #[must_use]
    pub const fn with_shutdown_grace(mut self, shutdown_grace: Duration) -> Self {
        self.shutdown_grace = shutdown_grace;
        self
    }
}

#[derive(Debug, Clone)]
pub struct ActivityClaim {
    row: ActivityRow,
    schedule_run_id: Option<ScheduleRunId>,
    attempt_number: i32,
    lease_token: String,
    lease_deadline: tokio::time::Instant,
    timing: ActivityTiming,
    /// The row's `retry_policy_json`, decoded (and bounds-checked) at claim.
    retry_policy: RetryPolicy,
}

impl ActivityClaim {
    pub fn activity_id(&self) -> ActivityId {
        self.row.id
    }

    pub fn attempt_number(&self) -> Result<u32, DurableError> {
        u32::try_from(self.attempt_number)
            .map_err(|_| DurableError::InvalidState("negative activity attempt".to_string()))
    }

    pub fn lease_token(&self) -> &str {
        &self.lease_token
    }

    pub fn topic(&self) -> &str {
        &self.row.topic
    }
}

pub struct ActivityWorker<C> {
    pool: DurablePool,
    context: Arc<C>,
    activities: Arc<ActivityRegistry<C>>,
    topics: Arc<TopicRegistry>,
    worker_id: String,
    config: WorkerConfig,
    cancellation: CancellationToken,
    forced_cancellation: CancellationToken,
}

impl<C> ActivityWorker<C>
where
    C: Send + Sync + 'static,
{
    pub fn new(
        pool: DurablePool,
        context: Arc<C>,
        activities: Arc<ActivityRegistry<C>>,
        topics: Arc<TopicRegistry>,
        worker_id: impl Into<String>,
        config: WorkerConfig,
    ) -> Result<Self, DurableError> {
        let worker_id = worker_id.into();
        if worker_id.is_empty()
            || config.heartbeat_interval.is_zero()
            || config.shutdown_grace.is_zero()
        {
            return Err(DurableError::InvalidDefinition(
                "activity worker identity and bounds must be non-zero".to_string(),
            ));
        }
        Ok(Self {
            pool,
            context,
            activities,
            topics,
            worker_id,
            config,
            cancellation: CancellationToken::new(),
            forced_cancellation: CancellationToken::new(),
        })
    }

    pub fn cancellation_token(&self) -> CancellationToken {
        self.cancellation.clone()
    }

    pub fn with_cancellation_token(mut self, cancellation: CancellationToken) -> Self {
        self.cancellation = cancellation;
        self
    }

    pub(crate) fn with_forced_cancellation_token(
        mut self,
        forced_cancellation: CancellationToken,
    ) -> Self {
        self.forced_cancellation = forced_cancellation;
        self
    }

    pub fn shutdown(&self) {
        self.cancellation.cancel();
    }

    pub fn progress_reporter(
        &self,
        claim: &ActivityClaim,
    ) -> Result<ProgressReporter, DurableError> {
        Ok(ProgressReporter::new(
            self.pool.clone(),
            claim.activity_id(),
            claim.attempt_number,
            claim.lease_token.clone(),
        ))
    }

    pub async fn run_one(&self, topic: &str) -> Result<Option<ActivityId>, DurableError> {
        let Some(claim) = self.claim_one(topic).await? else {
            return Ok(None);
        };
        let activity_id = claim.activity_id();
        let lease_fingerprint = lease_fingerprint(&claim.lease_token);
        let span = tracing::info_span!(
            "durable.activity.attempt",
            otel.kind = "consumer",
            workflow_id = claim.row.workflow_id.get(),
            schedule_run_id = ?claim.schedule_run_id.map(ScheduleRunId::get),
            activity_id = activity_id.get(),
            attempt_number = claim.attempt_number,
            kind = %claim.row.kind,
            version = claim.row.version,
            topic = %claim.row.topic,
            lease_fingerprint = %lease_fingerprint,
            worker_id = %self.worker_id,
        );
        self.execute_claim(claim).instrument(span).await?;
        Ok(Some(activity_id))
    }

    pub async fn claim_one(&self, topic: &str) -> Result<Option<ActivityClaim>, DurableError> {
        self.topics.get(topic).ok_or_else(|| {
            DurableError::InvalidDefinition(format!("unregistered activity topic {topic}"))
        })?;
        let local_definitions = self.activities.definition_keys();
        let topic = topic.to_string();
        let worker_id = self.worker_id.clone();
        let mut connection = self.pool.get().await?;
        self.topics.seed_locks(&mut connection).await?;
        let result: Result<_, DurableError> = crate::dialect::transaction(
            &mut connection,
            async move |Tx {
                            connection,
                            scope,
                            trace,
                        }| {
                crate::trace::actor(&worker_id);
                let topics = std::slice::from_ref(&topic);
                let lease_sample_started = tokio::time::Instant::now();
                let now = persistence::database_now_millis(connection).await?;
                let max_concurrency = durable_topic_lock::table
                    .find(&topic)
                    .for_update()
                    .select(durable_topic_lock::max_concurrency)
                    .first::<i32>(connection)
                    .await?;
                let max_concurrency = i64::from(max_concurrency);

                let mut observations = ClaimObservations::default();
                let reconciled = reconcile_expired(
                    connection,
                    scope,
                    &topic,
                    now,
                    &mut observations.dead_letters,
                )
                .await?;
                let in_flight = reconciled.in_flight(connection, now).await?;
                let reconciled = reconciled.rows;
                crate::trace::note("in_flight_seen", || topic_value(&topic, in_flight.into()));
                crate::trace::note("local_avail", || topic_value(&topic, 1.into()));
                if in_flight >= max_concurrency {
                    return Ok(
                        declare_activity_claims(trace, topics, &reconciled, &[], &[])
                            .commit((None, observations.dead_letters)),
                    );
                }

                let mut pending = durable_activity::table
                    .inner_join(
                        durable_workflow::table
                            .on(durable_workflow::id.eq(durable_activity::workflow_id)),
                    )
                    .into_boxed::<crate::Db>();
                let mut definitions = local_definitions.into_iter();
                let Some((kind, version)) = definitions.next() else {
                    return Ok(
                        declare_activity_claims(trace, topics, &reconciled, &[], &[])
                            .commit((None, observations.dead_letters)),
                    );
                };
                pending = pending.filter(
                    durable_activity::kind
                        .eq(kind)
                        .and(durable_activity::version.eq(version)),
                );
                for (kind, version) in definitions {
                    pending = pending.or_filter(
                        durable_activity::kind
                            .eq(kind)
                            .and(durable_activity::version.eq(version)),
                    );
                }
                // A stable workflow tie-break lets finite scans finish; FIFO among pages can
                // repeatedly expire every cursor when the continuation backlog is large.
                let candidates = pending
                    .filter(durable_activity::topic.eq(&topic))
                    .filter(durable_activity::status.eq(ActivityStatus::Pending))
                    .filter(durable_activity::available_at.le(now))
                    .filter(durable_workflow::status.eq(WorkflowStatus::WaitingActivity))
                    .filter(
                        durable_workflow::wait_reference_id
                            .eq(crate::ids::untyped_id(durable_activity::id).nullable()),
                    )
                    .order((
                        durable_activity::available_at.asc(),
                        diesel::dsl::case_when(
                            durable_activity::available_at.eq(DbMillis::from_database_millis(
                                crate::transition::CONTINUATION_READY_AT_MILLIS,
                            )),
                            crate::ids::untyped_id(durable_activity::workflow_id),
                        )
                        .otherwise(crate::ids::untyped_id(durable_activity::id))
                        .asc(),
                        durable_activity::id.asc(),
                    ))
                    .select((durable_activity::id, durable_activity::workflow_id))
                    .limit(CLAIM_CANDIDATE_SCAN_LIMIT)
                    .load::<(ActivityId, WorkflowId)>(connection)
                    .await?;
                for (candidate_id, workflow_id) in candidates {
                    if let Some(claim) = self
                        .claim_locked_candidate(
                            connection,
                            scope,
                            candidate_id,
                            workflow_id,
                            now,
                            lease_sample_started,
                            &worker_id,
                            &mut observations,
                        )
                        .await?
                    {
                        let step = declare_activity_claims(
                            trace,
                            topics,
                            &reconciled,
                            &observations.quarantined,
                            std::slice::from_ref(&claim),
                        );
                        return Ok(step.commit((Some(claim), observations.dead_letters)));
                    }
                }
                Ok(declare_activity_claims(
                    trace,
                    topics,
                    &reconciled,
                    &observations.quarantined,
                    &[],
                )
                .commit((None, observations.dead_letters)))
            },
        )
        .await;
        let (claims, dead_letters) = result?;
        for dead_letter in dead_letters {
            dead_letter.emit();
        }
        Ok(claims)
    }

    /// Claims a bounded cross-topic batch under one short global dispatch
    /// critical section. Acquiring every topic row at once also interoperates
    /// with the legacy single-topic claim protocol during rolling deployments.
    pub async fn claim_batch(
        &self,
        limit: usize,
        local_topic_capacity: &HashMap<String, usize>,
    ) -> Result<Vec<ActivityClaim>, DurableError> {
        if limit == 0 || local_topic_capacity.values().all(|capacity| *capacity == 0) {
            return Ok(Vec::new());
        }
        let topic_definitions = self.topics.definitions();
        let registered_topics: Vec<_> = topic_definitions
            .iter()
            .map(|definition| definition.key.clone())
            .collect();
        let local_definitions = self.activities.definition_keys();
        let worker_id = self.worker_id.clone();
        let mut connection = self.pool.get().await?;
        self.topics.seed_locks(&mut connection).await?;
        let result: Result<_, DurableError> = crate::dialect::transaction(
            &mut connection,
            async move |Tx {
                            connection,
                            scope,
                            trace,
                        }| {
                let locked_topics = durable_topic_lock::table
                    .filter(durable_topic_lock::topic.eq_any(&registered_topics))
                    .order(durable_topic_lock::topic.asc())
                    .for_update()
                    .skip_locked()
                    .select(durable_topic_lock::topic)
                    .load::<String>(connection)
                    .await?;
                if locked_topics.len() != registered_topics.len() {
                    return Ok(trace.unchanged((Vec::<ActivityClaim>::new(), Vec::new())));
                }
                crate::trace::actor(&worker_id);

                let lease_sample_started = tokio::time::Instant::now();
                let queues = topic_queues(connection, &locked_topics).await?;
                let Some(first) = queues.as_slice().first() else {
                    return Ok(trace.unchanged((Vec::new(), Vec::new())));
                };
                let now =
                    DbMillis::from_database_millis(first.sampled_at.and_utc().timestamp_millis());
                crate::trace::sample_now(now.get());
                let mut claims: Vec<ActivityClaim> = Vec::with_capacity(limit);
                let mut reconciled = Vec::new();
                let mut observations = ClaimObservations::default();
                for TopicQueue {
                    topic,
                    persisted_limit,
                    has_holders,
                    has_pending,
                    ..
                } in queues
                {
                    let in_flight = if has_holders {
                        let topic_reconciled = reconcile_expired(
                            connection,
                            scope,
                            &topic,
                            now,
                            &mut observations.dead_letters,
                        )
                        .await?;
                        let count = topic_reconciled.in_flight(connection, now).await?;
                        reconciled.extend(topic_reconciled.rows);
                        count
                    } else {
                        0
                    };
                    let global_available =
                        i64::from(persisted_limit).saturating_sub(in_flight).max(0) as usize;
                    let wanted = global_available
                        .min(
                            local_topic_capacity
                                .get(&topic)
                                .copied()
                                .unwrap_or_default(),
                        )
                        .min(limit.saturating_sub(claims.len()));
                    crate::trace::note("in_flight_seen", || topic_value(&topic, in_flight.into()));
                    crate::trace::note("wanted", || topic_value(&topic, wanted.into()));
                    crate::trace::note("local_avail", || {
                        let local = local_topic_capacity
                            .get(&topic)
                            .copied()
                            .unwrap_or_default()
                            .min(limit.saturating_sub(claims.len()));
                        topic_value(&topic, local.into())
                    });
                    if wanted == 0 {
                        continue;
                    }

                    let mut definitions = local_definitions.iter();
                    let Some((kind, version)) = definitions.next() else {
                        let step = declare_activity_claims(
                            trace,
                            &registered_topics,
                            &reconciled,
                            &observations.quarantined,
                            &claims,
                        );
                        return Ok(step.commit((claims, observations.dead_letters)));
                    };
                    // Reconciliation can make a retry or revoked attempt due now.
                    if !has_holders && !has_pending {
                        continue;
                    }
                    let mut pending = durable_activity::table
                        .inner_join(
                            durable_workflow::table
                                .on(durable_workflow::id.eq(durable_activity::workflow_id)),
                        )
                        .into_boxed::<crate::Db>();
                    pending = pending.filter(
                        durable_activity::kind
                            .eq(kind)
                            .and(durable_activity::version.eq(version)),
                    );
                    for (kind, version) in definitions {
                        pending = pending.or_filter(
                            durable_activity::kind
                                .eq(kind)
                                .and(durable_activity::version.eq(version)),
                        );
                    }
                    let candidates = pending
                        .filter(durable_activity::topic.eq(&topic))
                        .filter(durable_activity::status.eq(ActivityStatus::Pending))
                        .filter(durable_activity::available_at.le(now))
                        .filter(durable_workflow::status.eq(WorkflowStatus::WaitingActivity))
                        .filter(
                            durable_workflow::wait_reference_id
                                .eq(crate::ids::untyped_id(durable_activity::id).nullable()),
                        )
                        .order((
                            durable_activity::available_at.asc(),
                            diesel::dsl::case_when(
                                durable_activity::available_at.eq(DbMillis::from_database_millis(
                                    crate::transition::CONTINUATION_READY_AT_MILLIS,
                                )),
                                crate::ids::untyped_id(durable_activity::workflow_id),
                            )
                            .otherwise(crate::ids::untyped_id(durable_activity::id))
                            .asc(),
                            durable_activity::id.asc(),
                        ))
                        .select((durable_activity::id, durable_activity::workflow_id))
                        .limit(CLAIM_CANDIDATE_SCAN_LIMIT)
                        .load::<(ActivityId, WorkflowId)>(connection)
                        .await?;
                    for (candidate_id, workflow_id) in candidates {
                        if claims.len() >= limit
                            || claims
                                .iter()
                                .filter(|claim| claim.row.topic == topic)
                                .count()
                                >= wanted
                        {
                            break;
                        }
                        if let Some(claim) = self
                            .claim_locked_candidate(
                                connection,
                                scope,
                                candidate_id,
                                workflow_id,
                                now,
                                lease_sample_started,
                                &worker_id,
                                &mut observations,
                            )
                            .await?
                        {
                            claims.push(claim);
                        }
                    }
                }
                let step = declare_activity_claims(
                    trace,
                    &registered_topics,
                    &reconciled,
                    &observations.quarantined,
                    &claims,
                );
                Ok(step.commit((claims, observations.dead_letters)))
            },
        )
        .await;
        let (claims, dead_letters) = result?;
        for dead_letter in dead_letters {
            dead_letter.emit();
        }
        Ok(claims)
    }

    /// Locks and claims one candidate. A row this runtime cannot run returns
    /// `Ok(None)` so the rest of the T-W1 goes on (G10): a missing definition
    /// is skipped; a row past its attempt cap, with invalid timeout/lease
    /// bounds or with a stored retry policy that does not decode within the
    /// `RetryPolicy` bounds is quarantined (dead-lettered, its workflow
    /// blocked) and recorded for the trace and post-commit logging.
    #[allow(clippy::too_many_arguments)]
    async fn claim_locked_candidate(
        &self,
        connection: &mut crate::DurableConnection,
        scope: TxScope<'_>,
        candidate_id: ActivityId,
        workflow_id: WorkflowId,
        now: DbMillis,
        lease_sample_started: tokio::time::Instant,
        worker_id: &str,
        observations: &mut ClaimObservations,
    ) -> Result<Option<ActivityClaim>, DurableError> {
        let locked_workflow = durable_workflow::table
            .find(workflow_id)
            .filter(durable_workflow::status.eq(WorkflowStatus::WaitingActivity))
            .filter(durable_workflow::wait_reference_id.eq(Some(candidate_id.get())))
            .for_update()
            .skip_locked()
            .select(durable_workflow::schedule_run_id)
            .first::<Option<ScheduleRunId>>(connection)
            .await
            .optional()?;
        let Some(schedule_run_id) = locked_workflow else {
            return Ok(None);
        };
        let Some(row) = tx::lock_optional(
            connection,
            scope,
            durable_activity::table
                .find(candidate_id)
                .filter(durable_activity::workflow_id.eq(workflow_id))
                .filter(durable_activity::status.eq(ActivityStatus::Pending))
                .filter(durable_activity::available_at.le(now))
                .for_update()
                .skip_locked()
                .select(ActivityRow::as_select()),
        )
        .await?
        else {
            return Ok(None);
        };
        if !self.activities.contains(&row.kind, row.version) {
            tracing::debug!(
                activity_id = row.id.get(),
                kind = %row.kind,
                version = row.version,
                "skipping a pending activity without a local definition"
            );
            return Ok(None);
        }
        if row.attempt_count >= row.max_attempts {
            let message = format!("pending activity {} has exhausted its attempt cap", row.id);
            quarantine_candidate(connection, row.as_ref(), "attempt_cap", &message, now).await?;
            observations
                .dead_letters
                .push(ActivityTerminalLog::dead_lettered(&row));
            if crate::trace::ENABLED {
                observations.quarantined.push(serde_json::json!({
                    "activity_id": row.id,
                    "reason": "attempt_cap",
                }));
            }
            return Ok(None);
        }
        let Some(saved_timing) =
            ActivityTiming::from_stored(row.timeout_millis, row.lease_duration_millis)
        else {
            let message = format!("activity {} has invalid timeout or lease bounds", row.id);
            quarantine_candidate(connection, row.as_ref(), "invalid_bounds", &message, now).await?;
            observations
                .dead_letters
                .push(ActivityTerminalLog::dead_lettered(&row));
            if crate::trace::ENABLED {
                observations.quarantined.push(serde_json::json!({
                    "activity_id": row.id,
                    "reason": "invalid_bounds",
                }));
            }
            return Ok(None);
        };
        let retry_policy = match serde_json::from_str::<RetryPolicy>(&row.retry_policy_json) {
            Ok(retry_policy) => retry_policy,
            Err(error) => {
                let message = format!("activity {} has an invalid retry policy: {error}", row.id);
                quarantine_candidate(connection, row.as_ref(), "invalid_bounds", &message, now)
                    .await?;
                observations
                    .dead_letters
                    .push(ActivityTerminalLog::dead_lettered(&row));
                if crate::trace::ENABLED {
                    observations.quarantined.push(serde_json::json!({
                        "activity_id": row.id,
                        "reason": "invalid_bounds",
                    }));
                }
                return Ok(None);
            }
        };
        let timing = self.activities.claim_timing(
            &row.kind,
            row.version,
            &row.payload_json,
            saved_timing,
        )?;
        let mut row = row.into_row();
        let attempt_number = row
            .attempt_count
            .checked_add(1)
            .ok_or_else(|| DurableError::InvalidState("activity attempt overflow".to_string()))?;
        let lease_token = uuid::Uuid::new_v4().to_string();
        let lease_expires_at = now
            .checked_plus_millis(timing.lease_millis())
            .ok_or_else(|| {
                DurableError::InvalidState("activity lease timestamp overflow".to_string())
            })?;
        let changed = diesel::update(
            durable_activity::table
                .find(row.id)
                .filter(durable_activity::status.eq(ActivityStatus::Pending))
                .filter(durable_activity::attempt_count.eq(row.attempt_count)),
        )
        .set((
            durable_activity::status.eq(ActivityStatus::Running),
            durable_activity::attempt_count.eq(attempt_number),
            durable_activity::lease_owner.eq(Some(worker_id.to_string())),
            durable_activity::lease_token.eq(Some(lease_token.clone())),
            durable_activity::lease_expires_at.eq(Some(lease_expires_at)),
            durable_activity::updated_at.eq(now),
        ))
        .execute(connection)
        .await?;
        ensure_fenced(changed)?;
        diesel::insert_into(durable_activity_attempt::table)
            .values(NewActivityAttemptRow {
                activity_id: row.id,
                attempt_number,
                worker_id: worker_id.to_string(),
                lease_token: lease_token.clone(),
                started_at: now,
                heartbeat_at: now,
                finished_at: None,
                outcome: None,
                error_category: None,
                error_message: None,
                provider_result_json: None,
            })
            .execute(connection)
            .await?;
        crate::trace::touch_act(row.id);
        crate::trace::touch_att(row.id, attempt_number);
        row.status = ActivityStatus::Running;
        row.attempt_count = attempt_number;
        row.lease_token = Some(lease_token.clone());
        row.lease_owner = Some(worker_id.to_string());
        row.lease_expires_at = Some(lease_expires_at);
        let lease_deadline =
            lease_deadline_from_sample(lease_sample_started, timing.lease_millis())?;
        Ok(Some(ActivityClaim {
            lease_deadline,
            timing,
            row,
            schedule_run_id,
            attempt_number,
            lease_token,
            retry_policy,
        }))
    }

    pub(crate) async fn execute_claim_traced(
        &self,
        claim: ActivityClaim,
    ) -> Result<(), DurableError> {
        let activity_id = claim.activity_id();
        let lease_fingerprint = lease_fingerprint(&claim.lease_token);
        let span = tracing::info_span!(
            "durable.activity.attempt",
            otel.kind = "consumer",
            workflow_id = claim.row.workflow_id.get(),
            schedule_run_id = ?claim.schedule_run_id.map(ScheduleRunId::get),
            activity_id = activity_id.get(),
            attempt_number = claim.attempt_number,
            kind = %claim.row.kind,
            version = claim.row.version,
            topic = %claim.row.topic,
            lease_fingerprint = %lease_fingerprint,
            worker_id = %self.worker_id,
        );
        self.execute_claim(claim).instrument(span).await
    }

    /// Renews the claim's lease. Returns [`DurableError::FencedWrite`] once
    /// the claim no longer authorizes work: its lease was lost, or its
    /// workflow was cancelled or paused (the row is `cancelling` and the lease
    /// is renewed so the caller can stop; finishing the claim, or lease
    /// expiry, then settles it).
    pub async fn heartbeat(&self, claim: &ActivityClaim) -> Result<(), DurableError> {
        match heartbeat_once(
            &self.pool,
            claim,
            &self.worker_id,
            crate::trace::next_heartbeat_id(),
            &std::sync::atomic::AtomicBool::new(false),
        )
        .await?
        {
            Renewed::Held(_) => Ok(()),
            Renewed::Revoked(_) => Err(DurableError::FencedWrite),
        }
    }

    async fn execute_claim(&self, claim: ActivityClaim) -> Result<(), DurableError> {
        if claim.lease_deadline <= tokio::time::Instant::now() {
            record_execution_step(&self.pool, &self.worker_id, &claim, "LocalDeadline", None).await;
            return Err(DurableError::FencedWrite);
        }
        let lease_duration = claim.timing.lease();
        let heartbeat_interval = self
            .config
            .heartbeat_interval
            .min((lease_duration / 3).max(Duration::from_millis(1)));
        let heartbeat_stop = CancellationToken::new();
        let heartbeat = heartbeat_loop(
            self.pool.clone(),
            claim.clone(),
            heartbeat_interval,
            heartbeat_stop.clone(),
            self.worker_id.clone(),
        );
        tokio::pin!(heartbeat);

        let child_cancellation = self.cancellation.child_token();
        let progress = ProgressReporter::new(
            self.pool.clone(),
            claim.activity_id(),
            claim.attempt_number,
            claim.lease_token.clone(),
        );
        let context = ActivityContext::for_execution(
            self.context.as_ref(),
            claim.activity_id(),
            claim.attempt_number()?,
            &claim.lease_token,
            claim.row.operation_key.as_deref(),
            child_cancellation.clone(),
            progress,
        );
        let mut handler = handler::RunningHandler::new(self.activities.execute_claimed(
            &claim.row.kind,
            claim.row.version,
            context,
            &claim.row.payload_json,
        ));
        let timeout = tokio::time::sleep(claim.timing.timeout());
        tokio::pin!(timeout);
        let shutdown_deadline = tokio::time::sleep(self.config.shutdown_grace);
        tokio::pin!(shutdown_deadline);
        let mut shutdown_requested = false;
        let mut forced_shutdown_requested = false;
        let mut heartbeat_stopped = false;
        let mut execution_finished = false;
        let mut timeout_cleanup_pending = false;
        let mut requested_outcome = None;

        let outcome = loop {
            if heartbeat_stopped {
                if forced_shutdown_requested {
                    return Ok(());
                }
                if !timeout_cleanup_pending {
                    if let Some(outcome) = requested_outcome.take() {
                        break outcome;
                    }
                }
            }

            tokio::select! {
                biased;
                _ = self.forced_cancellation.cancelled(), if !forced_shutdown_requested => {
                    child_cancellation.cancel();
                    heartbeat_stop.cancel();
                    forced_shutdown_requested = true;
                }
                _ = self.cancellation.cancelled(), if !shutdown_requested => {
                    child_cancellation.cancel();
                    shutdown_deadline
                        .as_mut()
                        .reset(tokio::time::Instant::now() + self.config.shutdown_grace);
                    shutdown_requested = true;
                }
                _ = &mut shutdown_deadline,
                    if (shutdown_requested && requested_outcome.is_none()) || timeout_cleanup_pending => {
                    heartbeat_stop.cancel();
                    if timeout_cleanup_pending {
                        tracing::warn!("timed-out activity cleanup grace elapsed");
                        timeout_cleanup_pending = false;
                    }
                    if requested_outcome.is_none() {
                        requested_outcome = Some(ExecutionOutcome::Retryable(
                            ActivityError::retryable(
                                "cancelled", "activity worker shutdown grace elapsed"),
                        ));
                    }
                }
                _ = &mut timeout, if requested_outcome.is_none() => {
                    child_cancellation.cancel();
                    if !shutdown_requested {
                        shutdown_deadline
                            .as_mut()
                            .reset(tokio::time::Instant::now() + self.config.shutdown_grace);
                        shutdown_requested = true;
                    }
                    timeout_cleanup_pending = true;
                    requested_outcome = Some(ExecutionOutcome::Retryable(
                        ActivityError::retryable(
                            "timeout", "activity execution exceeded its configured timeout"),
                    ));
                }
                result = &mut heartbeat, if !heartbeat_stopped => {
                    if let Ok(HeartbeatEnd::Revoked { lease_deadline }) = result {
                        // Cancelled or paused (N2): the row keeps its slot
                        // until this handler stops, so stop it within the
                        // shutdown grace and the lease, then settle.
                        child_cancellation.cancel();
                        heartbeat_stopped = true;
                        timeout_cleanup_pending = false;
                        if !execution_finished {
                            let deadline = if shutdown_requested {
                                shutdown_deadline.deadline()
                            } else {
                                tokio::time::Instant::now() + self.config.shutdown_grace
                            }.min(lease_deadline);
                            if deadline > tokio::time::Instant::now() {
                                tokio::select! {
                                    biased;
                                    _ = self.forced_cancellation.cancelled() => {
                                        forced_shutdown_requested = true;
                                    }
                                    _ = wait_for_lease_deadline(deadline) => {
                                        tracing::warn!("revoked activity cleanup grace elapsed");
                                    }
                                    result = handler.poll_mut() => {
                                        execution_finished = true;
                                        log_cleanup_result(&result, "revoked");
                                    }
                                }
                            }
                        }
                        requested_outcome = Some(ExecutionOutcome::Revoked);
                        continue;
                    }
                    if let Err(failure) = result {
                        let lease_deadline = match &failure {
                            HeartbeatFailure::LeaseLost { lease_deadline } => *lease_deadline,
                            HeartbeatFailure::Unconfirmed { error, lease_deadline } => {
                                if execution_finished
                                    && tokio::time::Instant::now() < *lease_deadline
                                {
                                    // The handler returned inside the last confirmed
                                    // lease, which still holds: T-W3's fence decides.
                                    tracing::warn!(
                                        %error,
                                        "lease renewal failed after the handler returned; finishing under the last confirmed lease"
                                    );
                                    heartbeat_stopped = true;
                                    continue;
                                }
                                *lease_deadline
                            }
                        };
                        child_cancellation.cancel();
                        heartbeat_stop.cancel();
                        if !execution_finished {
                            let deadline = if shutdown_requested {
                                shutdown_deadline.deadline()
                            } else {
                                tokio::time::Instant::now() + self.config.shutdown_grace
                            }.min(lease_deadline);
                            // Cleanup cannot outlive the last confirmed lease when renewal fails.
                            if deadline > tokio::time::Instant::now() {
                                tokio::select! {
                                    biased;
                                    _ = self.forced_cancellation.cancelled() => {}
                                    _ = wait_for_lease_deadline(deadline) => {
                                        tracing::warn!("revoked activity cleanup grace elapsed");
                                    }
                                    result = handler.poll_mut() => {
                                        log_cleanup_result(&result, "lease lost");
                                    }
                                }
                            }
                        }
                        return Err(failure.into_error());
                    }
                    heartbeat_stopped = true;
                }
                result = handler.poll_mut(), if !execution_finished => {
                    execution_finished = true;
                    heartbeat_stop.cancel();
                    if timeout_cleanup_pending {
                        log_cleanup_result(&result, "timed out");
                        timeout_cleanup_pending = false;
                    }
                    if requested_outcome.is_none() && !forced_shutdown_requested {
                        requested_outcome = Some(dispatch_outcome(result));
                    }
                }
            }
        };
        let stopped = handler.stop(outcome);
        record_execution_step(
            &self.pool,
            &self.worker_id,
            &claim,
            "HandlerReturn",
            Some(serde_json::json!({ "outcome": stopped.outcome().trace_name() })),
        )
        .await;
        self.finish_claim(&claim, stopped).await
    }

    /// Takes a [`handler::Stopped`] outcome, so a claim is never finished
    /// while its handler future is alive (N5).
    async fn finish_claim(
        &self,
        claim: &ActivityClaim,
        stopped: handler::Stopped,
    ) -> Result<(), DurableError> {
        let outcome = stopped.into_outcome();
        let mut connection = self.pool.get().await?;
        let finished = claim.clone();
        let actor = self.worker_id.as_str();
        let revoked = match outcome {
            ExecutionOutcome::Revoked => true,
            ExecutionOutcome::Succeeded(_)
            | ExecutionOutcome::Retryable(_)
            | ExecutionOutcome::Permanent(_) => false,
        };
        let result = crate::dialect::transaction(
            &mut connection,
            async move |Tx {
                            connection,
                            scope,
                            trace,
                        }| {
                crate::trace::actor(actor);
                let (trace, terminal_log) =
                    finish_on_connection(connection, scope, trace, &finished, outcome).await?;
                Ok(trace.commit(terminal_log))
            },
        )
        .await;
        drop(connection);
        if matches!(result, Err(DurableError::FencedWrite)) {
            record_execution_step(&self.pool, &self.worker_id, claim, "TW3_FenceMiss", None).await;
            if revoked {
                // Lease reconciliation already settled the revoked attempt.
                return Ok(());
            }
        }
        if let Some(terminal_log) = result? {
            terminal_log.emit();
        }
        Ok(())
    }
}

/// How a heartbeat loop that lost or could not confirm its lease ended.
/// `lease_deadline` is the last confirmed local lease deadline.
enum HeartbeatFailure {
    /// A renewal missed the lease fence, or the local deadline passed: the
    /// lease is gone, so the executor must not run T-W3.
    LeaseLost {
        lease_deadline: tokio::time::Instant,
    },
    /// A renewal failed without an answer from the fence (a pool checkout or
    /// database error): the last confirmed lease still holds until
    /// `lease_deadline`.
    Unconfirmed {
        error: DurableError,
        lease_deadline: tokio::time::Instant,
    },
}

impl HeartbeatFailure {
    fn from_renewal_error(error: DurableError, lease_deadline: tokio::time::Instant) -> Self {
        match error {
            DurableError::FencedWrite => Self::LeaseLost { lease_deadline },
            error => Self::Unconfirmed {
                error,
                lease_deadline,
            },
        }
    }

    fn into_error(self) -> DurableError {
        match self {
            Self::LeaseLost { .. } => DurableError::FencedWrite,
            Self::Unconfirmed { error, .. } => error,
        }
    }
}

/// How a heartbeat loop that kept its lease ended.
enum HeartbeatEnd {
    /// The executor stopped it.
    Stopped,
    /// A renewal found the attempt revoked (`cancelling`, N2): the handler
    /// must stop before `lease_deadline`.
    Revoked {
        lease_deadline: tokio::time::Instant,
    },
}

/// A committed lease renewal, with the new local lease deadline.
enum Renewed {
    /// The attempt is still `running`.
    Held(tokio::time::Instant),
    /// The attempt was cancelled or paused (`cancelling`): the lease was
    /// renewed so the handler can stop, but its outcome will not be applied.
    Revoked(tokio::time::Instant),
}

async fn wait_for_lease_deadline(deadline: tokio::time::Instant) {
    let sleep = tokio::time::sleep_until(deadline);
    tokio::pin!(sleep);
    // Timer readiness can lag monotonic time after the executor has been blocked.
    std::future::poll_fn(|context| {
        if tokio::time::Instant::now() >= deadline {
            std::task::Poll::Ready(())
        } else {
            std::future::Future::poll(sleep.as_mut(), context)
        }
    })
    .await
}

async fn heartbeat_loop(
    pool: DurablePool,
    claim: ActivityClaim,
    heartbeat_interval: Duration,
    stop: CancellationToken,
    actor: String,
) -> Result<HeartbeatEnd, HeartbeatFailure> {
    let mut lease_deadline = claim.lease_deadline;
    let mut heartbeat = tokio::time::interval_at(
        tokio::time::Instant::now() + heartbeat_interval,
        heartbeat_interval,
    );
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => return Ok(HeartbeatEnd::Stopped),
            _ = wait_for_lease_deadline(lease_deadline) => {
                if crate::trace::ENABLED {
                    // Detached: the deadline can pass because the pool is exhausted,
                    // and cleanup must not wait for a connection. A later record is
                    // safe: no other step depends on this execution ending.
                    let (pool, actor, claim) = (pool.clone(), actor.clone(), claim.clone());
                    tokio::spawn(async move {
                        record_execution_step(&pool, &actor, &claim, "LocalDeadline", None).await;
                    });
                }
                return Err(HeartbeatFailure::LeaseLost { lease_deadline });
            }
            _ = heartbeat.tick() => {}
        }
        let hb = crate::trace::next_heartbeat_id();
        let sent = std::sync::atomic::AtomicBool::new(false);
        let mut dropped = false;
        let renewal = tokio::select! {
            biased;
            _ = wait_for_lease_deadline(lease_deadline) => {
                dropped = true;
                Err(DurableError::FencedWrite)
            }
            result = heartbeat_once(&pool, &claim, &actor, hb, &sent) => result,
        };
        // A heartbeat dropped before its checkout sent nothing (and the pool may be
        // exhausted): only a sent one is recorded.
        if dropped
            && std::sync::atomic::AtomicBool::load(&sent, std::sync::atomic::Ordering::Relaxed)
        {
            // The in-flight heartbeat future is gone; its COMMIT may still have
            // landed, in which case the generator discards this record.
            record_heartbeat_step(&pool, &actor, "TW2_Drop", hb).await;
        }
        match renewal {
            Ok(Renewed::Held(deadline)) => lease_deadline = deadline,
            Ok(Renewed::Revoked(deadline)) => {
                return Ok(HeartbeatEnd::Revoked {
                    lease_deadline: deadline,
                })
            }
            Err(error) => return Err(HeartbeatFailure::from_renewal_error(error, lease_deadline)),
        }
    }
}

async fn heartbeat_once(
    pool: &DurablePool,
    claim: &ActivityClaim,
    actor: &str,
    hb: u64,
    sent: &std::sync::atomic::AtomicBool,
) -> Result<Renewed, DurableError> {
    let checkout_pool = pool.clone();
    // A bb8 checkout cancelled during validation can return a half-used connection to the pool.
    // Only checkout outlives lease cancellation; no renewal query runs in this task.
    let mut connection = tokio::spawn(async move { checkout_pool.get_owned().await })
        .await
        .map_err(|error| {
            DurableError::InvalidState(format!("heartbeat checkout task failed: {error}"))
        })??;
    // Recorded on the heartbeat's own connection: a failed checkout sends nothing,
    // and recording never waits on the pool the heartbeat is renewing through.
    if crate::trace::ENABLED {
        crate::trace::record_local_on(
            &mut connection,
            actor,
            crate::trace::Action::new(
                "TW2_Send",
                serde_json::json!({
                    "activity_id": claim.row.id,
                    "attempt": claim.attempt_number,
                    "token": claim.lease_token,
                    "hb": hb,
                }),
            ),
        )
        .await;
        sent.store(true, std::sync::atomic::Ordering::Relaxed);
    }
    let result = crate::dialect::transaction(
        &mut connection,
        async move |Tx {
                        connection, trace, ..
                    }| {
            crate::trace::actor(actor);
            let lease_sample_started = tokio::time::Instant::now();
            let now = persistence::database_now_millis(connection).await?;
            let lease_expires_at = now
                .checked_plus_millis(claim.timing.lease_millis())
                .ok_or_else(|| DurableError::InvalidState("activity lease overflow".to_string()))?;
            let status = leased_activity!(claim)
                .for_update()
                .select(durable_activity::status)
                .first::<ActivityStatus>(connection)
                .await
                .optional()?
                .ok_or(DurableError::FencedWrite)?;
            let changed = diesel::update(leased_activity!(claim))
                .set((
                    durable_activity::lease_expires_at.eq(Some(lease_expires_at)),
                    durable_activity::updated_at.eq(now),
                ))
                .execute(connection)
                .await?;
            ensure_fenced(changed)?;
            let changed = diesel::update(
                durable_activity_attempt::table
                    .find((claim.row.id, claim.attempt_number))
                    .filter(durable_activity_attempt::lease_token.eq(&claim.lease_token))
                    .filter(durable_activity_attempt::finished_at.is_null()),
            )
            .set(durable_activity_attempt::heartbeat_at.eq(now))
            .execute(connection)
            .await?;
            ensure_fenced(changed)?;
            crate::trace::touch_act(claim.row.id);
            let trace = trace.declare(|| {
                crate::trace::Action::new(
                    "TW2_Commit",
                    serde_json::json!({
                        "hb": hb,
                        "activity_id": claim.row.id,
                        "lease_expires_at": lease_expires_at,
                    }),
                )
            });
            let deadline =
                lease_deadline_from_sample(lease_sample_started, claim.timing.lease_millis())?;
            match status {
                ActivityStatus::Running => Ok(trace.commit(Renewed::Held(deadline))),
                ActivityStatus::Cancelling => Ok(trace.commit(Renewed::Revoked(deadline))),
                ActivityStatus::Pending
                | ActivityStatus::Succeeded
                | ActivityStatus::DeadLettered
                | ActivityStatus::Cancelled => Err(DurableError::InvalidState(format!(
                    "lease renewal fenced activity {} in status {status}, which holds no lease",
                    claim.row.id
                ))),
            }
        },
    )
    .await;
    // A fence miss rolled back cleanly. Other errors may have broken the
    // connection; they are not recorded (the model keeps the heartbeat in flight).
    if crate::trace::ENABLED && matches!(result, Err(DurableError::FencedWrite)) {
        crate::trace::record_local_on(
            &mut connection,
            actor,
            crate::trace::Action::new("TW2_FenceMiss", serde_json::json!({ "hb": hb })),
        )
        .await;
    }
    result
}

fn lease_deadline_from_sample(
    started: tokio::time::Instant,
    duration_millis: i64,
) -> Result<tokio::time::Instant, DurableError> {
    // Database timestamps have millisecond precision; never round authority upward.
    let duration = duration_from_millis(duration_millis)?.saturating_sub(Duration::from_millis(1));
    started.checked_add(duration).ok_or_else(|| {
        DurableError::InvalidState("activity monotonic lease deadline overflow".to_string())
    })
}

/// N5: a claim is finished only after its handler future is dropped.
///
/// A handler that ignores cancellation is given up on when its timeout or
/// shutdown grace, or its revoke grace, elapses. It may be inside a progress
/// report (`src/progress.rs`) whose transaction holds its activity row
/// `FOR UPDATE` on its own pooled connection. Finishing locks the same row.
/// While the future is alive nothing polls it: the holder session sits idle,
/// the database sees no lock cycle, and the finish waits forever (Postgres,
/// `lock_timeout` 0) or until `innodb_lock_wait_timeout` (MySQL), leaving the
/// row `running` until its lease expires.
///
/// Dropping the future drops that connection mid-transaction. diesel-async
/// reports a connection with an open transaction as broken
/// (`is_broken_transaction_manager`), bb8 closes a broken connection instead
/// of pooling it, and closing the session rolls the transaction back and
/// releases the lock.
///
/// `ActivityWorker::finish_claim` takes a [`Stopped`] outcome, and only
/// [`RunningHandler::stop`], which consumes the one owner of the future, makes
/// one. `Stopped` proves that a handler future was dropped, not which one:
/// `execute_claim` makes one `RunningHandler` per claim.
///
/// These types are private, so trybuild cannot name them. Manual probes, from
/// `execute_claim`: `handler::Stopped(outcome)` is E0603 (private constructor), and
/// `handler.poll_mut()` after `handler.stop(outcome)` is E0382.
mod handler {
    use std::{future::Future, pin::Pin};

    use super::super::unwind::CatchUnwind;
    use super::ExecutionOutcome;

    /// The only owner of one attempt's handler future. It holds the future
    /// inside the unwind boundary, so every poll of a handler catches its
    /// panic: a panicking handler resolves to `Err(payload)` and becomes an
    /// attempt outcome (`dispatch_outcome`), never a panic of the execution
    /// task that would fail the dispatcher.
    pub(super) struct RunningHandler<F> {
        future: CatchUnwind<F>,
    }

    impl<F: Future> RunningHandler<F> {
        pub(super) fn new(future: F) -> Self {
            Self {
                future: CatchUnwind::new(future),
            }
        }

        pub(super) fn poll_mut(&mut self) -> Pin<&mut CatchUnwind<F>> {
            Pin::new(&mut self.future)
        }

        /// Drops the handler future, and with it any connection the handler
        /// holds, before the outcome can be applied.
        pub(super) fn stop(self, outcome: ExecutionOutcome) -> Stopped {
            drop(self.future);
            Stopped(outcome)
        }
    }

    /// An attempt outcome whose handler future has been dropped. Dropping one
    /// unused leaves the claim unfinished; lease expiry then settles it.
    #[must_use = "finish the claim with it"]
    pub(super) struct Stopped(ExecutionOutcome);

    impl Stopped {
        pub(super) fn outcome(&self) -> &ExecutionOutcome {
            &self.0
        }

        pub(super) fn into_outcome(self) -> ExecutionOutcome {
            self.0
        }
    }
}

enum ExecutionOutcome {
    Succeeded(String),
    Retryable(ActivityError),
    Permanent(ActivityError),
    /// A heartbeat found the attempt revoked (N2); the handler has stopped
    /// or its grace elapsed. T-W3 settles the revoke (`settle_revoked`).
    Revoked,
}

impl ExecutionOutcome {
    /// The model's handler outcome (`HandlerReturn`, `TW3_Finish`).
    fn trace_name(&self) -> &'static str {
        match self {
            Self::Succeeded(_) => "succeeded",
            Self::Retryable(_) => "retryable",
            Self::Permanent(_) => "permanent",
            Self::Revoked => "revoked",
        }
    }
}

/// What one poll of a [`handler::RunningHandler`] resolves to: the handler's
/// result, or the payload of its panic.
type HandlerResult = Result<Result<String, ActivityDispatchError>, Box<dyn Any + Send>>;

/// The attempt outcome of a handler that returned or panicked. A panic is a
/// retryable attempt failure (category [`ACTIVITY_PANIC_CATEGORY`]), so it
/// takes the activity's retry policy and dead-letters at `max_attempts`, like
/// a `step` panic takes T-C3 (G3).
fn dispatch_outcome(result: HandlerResult) -> ExecutionOutcome {
    match result {
        Ok(Ok(output)) => ExecutionOutcome::Succeeded(output),
        Ok(Err(ActivityDispatchError::Handler(ActivityError::Retryable { category, message }))) => {
            ExecutionOutcome::Retryable(ActivityError::retryable(category, message))
        }
        Ok(Err(ActivityDispatchError::Handler(ActivityError::Permanent { category, message }))) => {
            ExecutionOutcome::Permanent(ActivityError::permanent(category, message))
        }
        Ok(Err(error)) => {
            ExecutionOutcome::Permanent(ActivityError::permanent("dispatch", error.to_string()))
        }
        Err(payload) => {
            let message = format!("activity handler panicked: {}", panic_message(&*payload));
            tracing::error!(%message, "activity handler panicked; recording a retryable attempt failure");
            ExecutionOutcome::Retryable(ActivityError::retryable(ACTIVITY_PANIC_CATEGORY, message))
        }
    }
}

/// The error category of an attempt whose handler panicked.
pub const ACTIVITY_PANIC_CATEGORY: &str = "panic";

/// Logs how a handler that was already being stopped (revoked, lost lease,
/// timed out) ended. Its outcome is decided elsewhere.
fn log_cleanup_result(result: &HandlerResult, context: &'static str) {
    match result {
        Ok(Ok(_)) => {}
        Ok(Err(cleanup_error)) => {
            tracing::warn!(%cleanup_error, context, "stopping activity handler returned an error");
        }
        Err(payload) => {
            let message = panic_message(&**payload);
            tracing::warn!(
                panic = message,
                context,
                "stopping activity handler panicked"
            );
        }
    }
}

#[derive(diesel::Queryable)]
struct TopicQueue {
    topic: String,
    persisted_limit: i32,
    has_holders: bool,
    has_pending: bool,
    sampled_at: chrono::NaiveDateTime,
}

/// Probe after acquiring *all* topic locks. Only a claim can add a slot
/// holder, so an empty holder set stays empty until commit (S17). A positive
/// probe still needs reconciliation and its fresh count: a concurrent heartbeat
/// may revive an expired lease (G7). Work enqueued after this read, like work
/// enqueued after a candidate scan, is eligible on the next sweep.
async fn topic_queues(
    connection: &mut crate::DurableConnection,
    topics: &[String],
) -> Result<Vec<TopicQueue>, DurableError> {
    // Equality on both leading columns of idx_durable_activity_claim matters:
    // MySQL can scan the entire topic history for a correlated status IN (...).
    // Probe every lease status, and require that this covers every slot holder.
    const {
        let [a, b] = ActivityStatus::SLOT_HOLDERS;
        assert!(a.holds_lease() && b.holds_lease());
    }
    let [first, second] = ActivityStatus::LEASE_HOLDERS;
    let activities =
        durable_activity::table.filter(durable_activity::topic.eq(durable_topic_lock::topic));
    let has_status = |status: ActivityStatus| {
        activities
            .filter(durable_activity::status.eq(status))
            // With skewed history MySQL can otherwise choose the topic-only
            // prefix of idx_durable_activity_topic_completed. Postgres treats
            // this optimizer hint as a comment.
            .select(diesel::dsl::sql::<diesel::sql_types::Integer>(
                "/*+ INDEX(durable_activity idx_durable_activity_claim) */ 1",
            ))
            .single_value()
            .is_not_null()
    };
    // A single existence check also bounds the probe for a large delayed
    // backlog. The candidate query still checks eligibility at the sampled now.
    let has_pending = has_status(ActivityStatus::Pending);
    // An uncorrelated scalar SELECT returns exactly one timestamp for the
    // sweep, after all locks are held, without a separate clock round trip.
    let sampled_at = diesel::select(crate::dialect::now_timestamp())
        .single_value()
        .assume_not_null();
    Ok(durable_topic_lock::table
        .filter(durable_topic_lock::topic.eq_any(topics))
        .order(durable_topic_lock::topic.asc())
        .select((
            durable_topic_lock::topic,
            durable_topic_lock::max_concurrency,
            has_status(first).or(has_status(second)),
            has_pending,
            sampled_at,
        ))
        .load(connection)
        .await?)
}

/// One topic's lease reconciliation in a T-W1. The topic's `in_flight`
/// count is read only through it, so the rows it left unsettled keep their
/// slots.
struct TopicReconciled<'t> {
    topic: &'t str,
    /// The reconciled rows (`TW1_Claim` `reconciled`) in order.
    rows: Vec<serde_json::Value>,
    /// Expired lease holders whose workflow row another transaction held:
    /// skipped, still expired, reconciled by a later sweep.
    unsettled: Vec<ActivityId>,
}

impl TopicReconciled<'_> {
    /// Slot holders with a live lease, plus the expired ones this sweep left
    /// unsettled: a heartbeat may still revive one of those, and this count
    /// runs before that heartbeat commits (S17, G7).
    async fn in_flight(
        &self,
        connection: &mut crate::DurableConnection,
        now: DbMillis,
    ) -> Result<i64, DurableError> {
        Ok(durable_activity::table
            .filter(durable_activity::topic.eq(self.topic))
            .filter(durable_activity::status.eq_any(ActivityStatus::SLOT_HOLDERS))
            .filter(
                durable_activity::lease_expires_at
                    .gt(now)
                    .or(durable_activity::id.eq_any(&self.unsettled)),
            )
            .count()
            .get_result::<i64>(connection)
            .await?)
    }
}

/// Reconciles the topic's expired lease holders. It runs while T-W1 holds
/// every topic lock row, so it never waits on a workflow lock: a workflow
/// row that another transaction holds (an application transaction can hold
/// one for as long as it likes) is skipped, and its activity stays expired
/// for a later sweep. The activity relock still blocks: only short engine
/// transactions (T-W2, T-W4) lock an activity without its workflow, and G7's
/// closure needs a heartbeat to commit before the recheck or to wait for
/// this transaction.
async fn reconcile_expired<'t>(
    connection: &mut crate::DurableConnection,
    scope: TxScope<'_>,
    topic: &'t str,
    now: DbMillis,
    dead_letters: &mut Vec<ActivityTerminalLog>,
) -> Result<TopicReconciled<'t>, DurableError> {
    let mut reconciled = Vec::new();
    let mut unsettled = Vec::new();
    let candidates = durable_activity::table
        .filter(durable_activity::topic.eq(topic))
        .filter(durable_activity::status.eq_any(ActivityStatus::LEASE_HOLDERS))
        .filter(
            durable_activity::lease_expires_at
                .le(now)
                .or(durable_activity::lease_expires_at.is_null()),
        )
        .select((durable_activity::id, durable_activity::workflow_id))
        .load::<(ActivityId, WorkflowId)>(connection)
        .await?;
    for (activity_id, workflow_id) in candidates {
        let Some(workflow) = durable_workflow::table
            .find(workflow_id)
            .for_update()
            .skip_locked()
            .select((
                durable_workflow::status,
                durable_workflow::wait_reference_id,
            ))
            .first::<(WorkflowStatus, Option<i64>)>(connection)
            .await
            .optional()?
        else {
            unsettled.push(activity_id);
            continue;
        };
        let Some(row) = tx::lock_optional(
            connection,
            scope,
            durable_activity::table
                .find(activity_id)
                .filter(durable_activity::topic.eq(topic))
                .filter(durable_activity::status.eq_any(ActivityStatus::LEASE_HOLDERS))
                .filter(
                    durable_activity::lease_expires_at
                        .le(now)
                        .or(durable_activity::lease_expires_at.is_null()),
                )
                .for_update()
                .select(ActivityRow::as_select()),
        )
        .await?
        else {
            continue;
        };
        // Each lease holder needs its own expiry transition.
        match row.status {
            ActivityStatus::Running => {}
            ActivityStatus::Cancelling => {
                let settled = settle_revoked(
                    connection,
                    row.as_ref(),
                    AttemptOutcome::LeaseExpired,
                    "activity lease expired",
                    now,
                )
                .await?;
                if crate::trace::ENABLED {
                    reconciled.push(serde_json::json!({
                        "activity_id": row.id,
                        "exhausted": false,
                        "workflow_blocked": false,
                        "available_at": settled.available_at,
                        "revoked": true,
                    }));
                }
                continue;
            }
            ActivityStatus::Pending
            | ActivityStatus::Succeeded
            | ActivityStatus::DeadLettered
            | ActivityStatus::Cancelled => {
                return Err(DurableError::InvalidState(format!(
                    "lease reconciliation loaded activity {} in status {}, which holds no lease",
                    row.id, row.status
                )));
            }
        }
        let lease_token = row.lease_token.clone().ok_or_else(|| {
            DurableError::InvalidState(format!("running activity {} has no lease token", row.id))
        })?;
        let exhausted = row.attempt_count >= row.max_attempts;
        let retry_policy = serde_json::from_str::<RetryPolicy>(&row.retry_policy_json);
        let available_at = match retry_policy {
            _ if exhausted => now,
            Ok(retry_policy) => {
                let attempt = u32::try_from(row.attempt_count).map_err(|_| {
                    DurableError::InvalidState("negative activity attempt".to_string())
                })?;
                let jitter_percentile = crate::deterministic_jitter_percentile(format!(
                    "activity:{}:lease_recovery:{}",
                    row.id, attempt
                ));
                now.saturating_plus_millis(duration_millis(
                    retry_policy.delay_for_attempt(attempt, jitter_percentile)?,
                )?)
            }
            Err(error) => {
                // Requeued due now instead of failing the T-W1 (G10): the
                // next claim quarantines the row as `invalid_bounds`.
                tracing::warn!(
                    activity_id = row.id.get(),
                    %error,
                    "lease recovery found an invalid retry policy; requeueing it for quarantine"
                );
                now
            }
        };
        let changed = diesel::update(
            durable_activity::table
                .find(row.id)
                .filter(durable_activity::status.eq(ActivityStatus::Running))
                .filter(durable_activity::attempt_count.eq(row.attempt_count))
                .filter(durable_activity::lease_token.eq(Some(lease_token.clone()))),
        )
        .set((
            durable_activity::status.eq(if exhausted {
                ActivityStatus::DeadLettered
            } else {
                ActivityStatus::Pending
            }),
            durable_activity::available_at.eq(available_at),
            durable_activity::last_error_category.eq(Some("lease_expired".to_string())),
            durable_activity::last_error_message.eq(Some("activity lease expired".to_string())),
            persistence::LeaseCleared::new(),
            durable_activity::updated_at.eq(now),
            durable_activity::completed_at.eq(exhausted.then_some(now)),
        ))
        .execute(connection)
        .await?;
        ensure_fenced(changed)?;
        let changed = diesel::update(
            durable_activity_attempt::table
                .find((row.id, row.attempt_count))
                .filter(durable_activity_attempt::lease_token.eq(lease_token))
                .filter(durable_activity_attempt::finished_at.is_null()),
        )
        .set((
            durable_activity_attempt::finished_at.eq(Some(now)),
            durable_activity_attempt::outcome.eq(Some(AttemptOutcome::LeaseExpired)),
            durable_activity_attempt::error_category
                .eq(Some(AttemptOutcome::LeaseExpired.as_str())),
            durable_activity_attempt::error_message.eq(Some("activity lease expired".to_string())),
        ))
        .execute(connection)
        .await?;
        ensure_fenced(changed)?;
        append_activity_history(
            connection,
            &row,
            "activity_lease_expired",
            Some("activity lease expired".to_string()),
            now,
        )
        .await?;
        let blocks = exhausted
            && workflow.0 == WorkflowStatus::WaitingActivity
            && workflow.1 == Some(row.id.get());
        if blocks {
            block_workflow(
                connection,
                row.as_ref(),
                "lease_expired",
                "activity lease expired",
                now,
            )
            .await?;
            crate::trace::touch_wf(row.workflow_id);
        }
        if exhausted {
            dead_letters.push(ActivityTerminalLog::dead_lettered(&row));
        }
        crate::trace::touch_act(row.id);
        crate::trace::touch_att(row.id, row.attempt_count);
        if crate::trace::ENABLED {
            reconciled.push(serde_json::json!({
                "activity_id": row.id,
                "exhausted": exhausted,
                "workflow_blocked": blocks,
                "available_at": available_at,
            }));
        }
    }
    Ok(TopicReconciled {
        topic,
        rows: reconciled,
        unsettled,
    })
}

/// Where a settled revoke left its row.
struct SettledRevoke {
    available_at: i64,
}

/// Closes the open attempt of a `cancelling` row whose handler stopped (T-W3)
/// or whose lease expired (reconciliation), and releases its lease and topic
/// slot (N2): `cancelled` when its workflow is terminal, else `pending` and
/// claimable at once. The caller holds the workflow and the row `FOR UPDATE`
/// (`row` is the witness of the row lock).
async fn settle_revoked(
    connection: &mut crate::DurableConnection,
    row: Locked<'_, &ActivityRow>,
    attempt_outcome: AttemptOutcome,
    message: &str,
    now: DbMillis,
) -> Result<SettledRevoke, DurableError> {
    let row = row.row();
    let lease_token = row.lease_token.as_deref().ok_or_else(|| {
        DurableError::InvalidState(format!("cancelling activity {} has no lease token", row.id))
    })?;
    let workflow_status = durable_workflow::table
        .find(row.workflow_id)
        .select(durable_workflow::status)
        .first::<WorkflowStatus>(connection)
        .await?;
    close_attempt(connection, row, attempt_outcome, message, now).await?;
    let (settled_status, available_at) = if workflow_status.is_terminal() {
        (ActivityStatus::Cancelled, row.available_at)
    } else {
        (ActivityStatus::Pending, now)
    };
    let changed = diesel::update(
        durable_activity::table
            .find(row.id)
            .filter(durable_activity::status.eq(ActivityStatus::Cancelling))
            .filter(durable_activity::attempt_count.eq(row.attempt_count))
            .filter(durable_activity::lease_token.eq(lease_token)),
    )
    .set((
        durable_activity::status.eq(settled_status),
        durable_activity::available_at.eq(available_at),
        persistence::LeaseCleared::new(),
        durable_activity::updated_at.eq(now),
        durable_activity::completed_at.eq(workflow_status.is_terminal().then_some(now)),
    ))
    .execute(connection)
    .await?;
    ensure_fenced(changed)?;
    append_activity_history(
        connection,
        row,
        "activity_revoke_settled",
        Some(message.to_string()),
        now,
    )
    .await?;
    crate::trace::touch_act(row.id);
    crate::trace::touch_att(row.id, row.attempt_count);
    Ok(SettledRevoke {
        available_at: available_at.get(),
    })
}

/// Dead-letters a pending row the claim cannot run (G10) and blocks its
/// workflow, which the caller already holds `FOR UPDATE`. An operator
/// `retry_activity` replaces the row from the registered definition.
async fn quarantine_candidate(
    connection: &mut crate::DurableConnection,
    locked: Locked<'_, &ActivityRow>,
    reason: &str,
    message: &str,
    now: DbMillis,
) -> Result<(), DurableError> {
    let row = locked.row();
    tracing::warn!(
        activity_id = row.id.get(),
        workflow_id = row.workflow_id.get(),
        reason,
        "quarantining an activity row the claim cannot run"
    );
    let message = format!("{reason}: {message}");
    let changed = diesel::update(
        durable_activity::table
            .find(row.id)
            .filter(durable_activity::status.eq(ActivityStatus::Pending))
            .filter(durable_activity::attempt_count.eq(row.attempt_count)),
    )
    .set((
        durable_activity::status.eq(ActivityStatus::DeadLettered),
        durable_activity::last_error_category.eq(Some(INVALID_ROW_CATEGORY.to_string())),
        durable_activity::last_error_message.eq(Some(message.clone())),
        durable_activity::updated_at.eq(now),
        durable_activity::completed_at.eq(Some(now)),
    ))
    .execute(connection)
    .await?;
    ensure_fenced(changed)?;
    append_activity_history(
        connection,
        row,
        "activity_quarantined",
        Some(message.clone()),
        now,
    )
    .await?;
    block_workflow(connection, locked, INVALID_ROW_CATEGORY, &message, now).await?;
    crate::trace::touch_act(row.id);
    crate::trace::touch_wf(row.workflow_id);
    Ok(())
}

async fn append_activity_history(
    connection: &mut crate::DurableConnection,
    row: &ActivityRow,
    event_type: &str,
    reason: Option<String>,
    now: DbMillis,
) -> Result<(), DurableError> {
    let workflow_id = row.workflow_id;
    let sequence = persistence::next_event_sequence(connection, workflow_id).await?;
    persistence::append_event(
        connection,
        NewWorkflowEventRow {
            workflow_id: row.workflow_id,
            sequence,
            delivery_sequence: None,
            event_type: event_type.to_string(),
            metadata_json: None,
            actor_type: Some("system".to_string()),
            actor_id: None,
            reason,
            created_at: now,
        },
    )
    .await
}

async fn finish_on_connection<'tx>(
    connection: &mut crate::DurableConnection,
    scope: TxScope<'tx>,
    trace: Trace<'tx, Undeclared>,
    claim: &ActivityClaim,
    outcome: ExecutionOutcome,
) -> Result<(Trace<'tx, Declared>, Option<ActivityTerminalLog>), DurableError> {
    durable_workflow::table
        .find(claim.row.workflow_id)
        .for_update()
        .select(durable_workflow::id)
        .first::<WorkflowId>(connection)
        .await?;
    let now = persistence::database_now_millis(connection).await?;
    let row = tx::lock_optional(
        connection,
        scope,
        leased_activity!(claim)
            .for_update()
            .select(ActivityRow::as_select()),
    )
    .await?
    .ok_or(DurableError::FencedWrite)?;
    match (row.status, outcome) {
        // Revoked (N2): whatever the handler returned is not applied.
        (ActivityStatus::Cancelling, _) => {
            let outcome =
                AttemptOutcome::try_from(row.last_error_category.as_deref().ok_or_else(|| {
                    DurableError::InvalidState(format!(
                        "cancelling activity {} records no revoke outcome",
                        row.id
                    ))
                })?)?;
            let message = row.last_error_message.clone().unwrap_or_default();
            let settled = settle_revoked(connection, row.as_ref(), outcome, &message, now).await?;
            let trace = declare_finish(trace, claim, "revoked", Some(settled.available_at));
            Ok((trace, None))
        }
        (ActivityStatus::Running, ExecutionOutcome::Revoked) => {
            Err(DurableError::InvalidState(format!(
                "activity {} attempt {} finished as revoked but is still running",
                row.id, claim.attempt_number
            )))
        }
        (
            ActivityStatus::Pending
            | ActivityStatus::Succeeded
            | ActivityStatus::DeadLettered
            | ActivityStatus::Cancelled,
            _,
        ) => Err(DurableError::InvalidState(format!(
            "finish fenced activity {} in status {}, which holds no lease",
            row.id, row.status
        ))),
        (ActivityStatus::Running, ExecutionOutcome::Succeeded(output)) => {
            let changed = diesel::update(fenced_activity!(claim))
                .set((
                    durable_activity::status.eq(ActivityStatus::Succeeded),
                    durable_activity::provider_result_json.eq(Some(output.clone())),
                    durable_activity::last_error_category.eq(None::<String>),
                    durable_activity::last_error_message.eq(None::<String>),
                    persistence::LeaseCleared::new(),
                    durable_activity::updated_at.eq(now),
                    durable_activity::completed_at.eq(Some(now)),
                ))
                .execute(connection)
                .await?;
            ensure_fenced(changed)?;
            finish_attempt(
                connection,
                claim,
                AttemptOutcome::Succeeded,
                None,
                None,
                Some(output.clone()),
                now,
            )
            .await?;
            let trace = declare_finish(trace, claim, "succeeded", None);
            wake_workflow(connection, claim, output, now).await?;
            let recovery = row.replaces_activity_id.map(|replaced_activity_id| {
                ActivityTerminalLog::Recovered {
                    activity_id: row.id,
                    workflow_id: row.workflow_id,
                    replaced_activity_id,
                }
            });
            Ok((trace, recovery))
        }
        (ActivityStatus::Running, ExecutionOutcome::Retryable(error)) => {
            let (category, message) = activity_error_parts(error);
            if claim.attempt_number >= claim.row.max_attempts {
                let trace = declare_finish(trace, claim, "retryable", None);
                let log =
                    dead_letter(connection, claim, row.as_ref(), &category, &message, now).await?;
                Ok((trace, Some(log)))
            } else {
                let retry_policy = claim.retry_policy;
                let attempt = u32::try_from(claim.attempt_number).map_err(|_| {
                    DurableError::InvalidState("negative activity attempt".to_string())
                })?;
                let jitter_percentile = crate::deterministic_jitter_percentile(format!(
                    "activity:{}:retry:{}",
                    claim.row.id, attempt
                ));
                let delay = retry_policy.delay_for_attempt(attempt, jitter_percentile)?;
                let available_at = now.saturating_plus_millis(duration_millis(delay)?);
                let changed = diesel::update(fenced_activity!(claim))
                    .set((
                        durable_activity::status.eq(ActivityStatus::Pending),
                        durable_activity::available_at.eq(available_at),
                        durable_activity::last_error_category.eq(Some(category.clone())),
                        durable_activity::last_error_message.eq(Some(message.clone())),
                        persistence::LeaseCleared::new(),
                        durable_activity::updated_at.eq(now),
                    ))
                    .execute(connection)
                    .await?;
                ensure_fenced(changed)?;
                let trace = declare_finish(trace, claim, "retryable", Some(available_at.get()));
                finish_attempt(
                    connection,
                    claim,
                    AttemptOutcome::RetryableFailure,
                    Some(category),
                    Some(message.clone()),
                    None,
                    now,
                )
                .await?;
                append_activity_history(
                    connection,
                    &claim.row,
                    "activity_retry_scheduled",
                    Some(message),
                    now,
                )
                .await?;
                Ok((trace, None))
            }
        }
        (ActivityStatus::Running, ExecutionOutcome::Permanent(error)) => {
            let (category, message) = activity_error_parts(error);
            let trace = declare_finish(trace, claim, "permanent", None);
            let log =
                dead_letter(connection, claim, row.as_ref(), &category, &message, now).await?;
            Ok((trace, Some(log)))
        }
    }
}

async fn dead_letter(
    connection: &mut crate::DurableConnection,
    claim: &ActivityClaim,
    row: Locked<'_, &ActivityRow>,
    category: &str,
    message: &str,
    now: DbMillis,
) -> Result<ActivityTerminalLog, DurableError> {
    let changed = diesel::update(fenced_activity!(claim))
        .set((
            durable_activity::status.eq(ActivityStatus::DeadLettered),
            durable_activity::last_error_category.eq(Some(category.to_string())),
            durable_activity::last_error_message.eq(Some(message.to_string())),
            persistence::LeaseCleared::new(),
            durable_activity::updated_at.eq(now),
            durable_activity::completed_at.eq(Some(now)),
        ))
        .execute(connection)
        .await?;
    ensure_fenced(changed)?;
    finish_attempt(
        connection,
        claim,
        AttemptOutcome::DeadLettered,
        Some(category.to_string()),
        Some(message.to_string()),
        None,
        now,
    )
    .await?;
    block_workflow(connection, row, category, message, now).await?;
    Ok(ActivityTerminalLog::dead_lettered(row.row()))
}

async fn finish_attempt(
    connection: &mut crate::DurableConnection,
    claim: &ActivityClaim,
    outcome: AttemptOutcome,
    category: Option<String>,
    message: Option<String>,
    provider_result: Option<String>,
    now: DbMillis,
) -> Result<(), DurableError> {
    let changed = diesel::update(
        durable_activity_attempt::table
            .find((claim.row.id, claim.attempt_number))
            .filter(durable_activity_attempt::lease_token.eq(&claim.lease_token))
            .filter(durable_activity_attempt::finished_at.is_null()),
    )
    .set((
        durable_activity_attempt::finished_at.eq(Some(now)),
        durable_activity_attempt::outcome.eq(Some(outcome)),
        durable_activity_attempt::error_category.eq(category),
        durable_activity_attempt::error_message.eq(message),
        durable_activity_attempt::provider_result_json.eq(provider_result),
    ))
    .execute(connection)
    .await?;
    ensure_fenced(changed)
}

async fn wake_workflow(
    connection: &mut crate::DurableConnection,
    claim: &ActivityClaim,
    output: String,
    now: DbMillis,
) -> Result<(), DurableError> {
    let workflow = durable_workflow::table
        .find(claim.row.workflow_id)
        .for_update()
        .select((
            durable_workflow::status,
            durable_workflow::wait_reference_id,
            durable_workflow::delivered_event_sequence,
        ))
        .first::<(WorkflowStatus, Option<i64>, i32)>(connection)
        .await?;
    if workflow.0 != WorkflowStatus::WaitingActivity || workflow.1 != Some(claim.row.id.get()) {
        return Err(DurableError::FencedWrite);
    }
    let workflow_id = claim.row.workflow_id;
    let sequence = persistence::next_event_sequence(connection, workflow_id).await?;
    let event = WorkflowEvent::ActivitySucceeded {
        command_sequence: u32::try_from(claim.row.command_sequence).map_err(|_| {
            DurableError::InvalidState("negative activity command sequence".to_string())
        })?,
        result: ActivityResult::new(claim.row.kind.clone(), claim.row.version, output)?,
    };
    persistence::append_event(
        connection,
        NewWorkflowEventRow {
            workflow_id: claim.row.workflow_id,
            sequence,
            delivery_sequence: Some(workflow.2.saturating_add(1)),
            event_type: "activity_succeeded".to_string(),
            metadata_json: Some(serde_json::to_string(&event)?),
            actor_type: Some("system".to_string()),
            actor_id: None,
            reason: None,
            created_at: now,
        },
    )
    .await?;
    let changed = diesel::update(
        durable_workflow::table
            .find(claim.row.workflow_id)
            .filter(durable_workflow::status.eq(WorkflowStatus::WaitingActivity))
            .filter(durable_workflow::wait_reference_id.eq(Some(claim.row.id.get()))),
    )
    .set((
        durable_workflow::status.eq(WorkflowStatus::Ready),
        persistence::WaitColumns::cleared(),
        durable_workflow::available_at.eq(now),
        durable_workflow::updated_at.eq(now),
    ))
    .execute(connection)
    .await?;
    ensure_fenced(changed)
}

async fn block_workflow(
    connection: &mut crate::DurableConnection,
    row: Locked<'_, &ActivityRow>,
    category: &str,
    message: &str,
    now: DbMillis,
) -> Result<(), DurableError> {
    let row = row.row();
    let changed = diesel::update(
        durable_workflow::table
            .find(row.workflow_id)
            .filter(durable_workflow::status.eq(WorkflowStatus::WaitingActivity))
            .filter(durable_workflow::wait_reference_id.eq(Some(row.id.get()))),
    )
    .set((
        durable_workflow::status.eq(WorkflowStatus::Blocked),
        durable_workflow::error_category.eq(Some(category.to_string())),
        durable_workflow::error_message.eq(Some(message.to_string())),
        durable_workflow::updated_at.eq(now),
    ))
    .execute(connection)
    .await?;
    ensure_fenced(changed)?;
    let workflow_id = row.workflow_id;
    let sequence = persistence::next_event_sequence(connection, workflow_id).await?;
    persistence::append_event(
        connection,
        NewWorkflowEventRow {
            workflow_id: row.workflow_id,
            sequence,
            delivery_sequence: None,
            event_type: "activity_dead_lettered".to_string(),
            metadata_json: None,
            actor_type: Some("system".to_string()),
            actor_id: None,
            reason: Some(message.to_string()),
            created_at: now,
        },
    )
    .await
}

fn activity_error_parts(error: ActivityError) -> (String, String) {
    match error {
        ActivityError::Retryable { category, message }
        | ActivityError::Permanent { category, message } => (category, message),
    }
}

fn duration_millis(duration: Duration) -> Result<i64, DurableError> {
    i64::try_from(duration.as_millis()).map_err(|_| {
        DurableError::InvalidDefinition("duration exceeds the database range".to_string())
    })
}

fn duration_from_millis(millis: i64) -> Result<Duration, DurableError> {
    let millis = u64::try_from(millis).map_err(|_| {
        DurableError::InvalidState("stored duration cannot be negative".to_string())
    })?;
    Ok(Duration::from_millis(millis))
}

fn topic_value(topic: &str, value: serde_json::Value) -> serde_json::Value {
    serde_json::Value::Object(serde_json::Map::from_iter([(topic.to_string(), value)]))
}

/// Declares `TW1_Claim` when the transaction reconciled, quarantined or
/// claimed a row; a claim that did none of these commits unchanged.
fn declare_activity_claims<'tx>(
    trace: Trace<'tx, Undeclared>,
    topics: &[String],
    reconciled: &[serde_json::Value],
    quarantined: &[serde_json::Value],
    claims: &[ActivityClaim],
) -> Step<'tx> {
    let wrote = !(claims.is_empty() && reconciled.is_empty() && quarantined.is_empty());
    trace.declare_if(wrote, || {
        crate::trace::Action::new(
            "TW1_Claim",
            serde_json::json!({
                "topics": topics,
                "reconciled": reconciled,
                "quarantined": quarantined,
                "claimed": claims
                    .iter()
                    .map(|claim| serde_json::json!({
                        "activity_id": claim.row.id,
                        "attempt": claim.attempt_number,
                        "token": claim.lease_token,
                        "lease_expires_at": claim.row.lease_expires_at,
                        "workflow_id": claim.row.workflow_id,
                    }))
                    .collect::<Vec<_>>(),
            }),
        )
    })
}

/// `TW3_Finish` with the handler outcome; `available_at` for a retry.
fn declare_finish<'tx>(
    trace: Trace<'tx, Undeclared>,
    claim: &ActivityClaim,
    outcome: &'static str,
    available_at: Option<i64>,
) -> Trace<'tx, Declared> {
    crate::trace::touch_act(claim.row.id);
    crate::trace::touch_att(claim.row.id, claim.attempt_number);
    crate::trace::touch_wf(claim.row.workflow_id);
    trace.declare(|| {
        crate::trace::Action::new(
            "TW3_Finish",
            serde_json::json!({
                "activity_id": claim.row.id,
                "attempt": claim.attempt_number,
                "max_attempts": claim.row.max_attempts,
                "token": claim.lease_token,
                "outcome": outcome,
                "available_at": available_at,
                "workflow_id": claim.row.workflow_id,
            }),
        )
    })
}

/// A local step of execution `(worker, activity, token)`: `HandlerReturn`,
/// `LocalDeadline`, `TW3_FenceMiss`. The caller holds no pooled
/// connection; a handler polled on the same task may (see `trace::record_local`).
async fn record_execution_step(
    pool: &DurablePool,
    actor: &str,
    claim: &ActivityClaim,
    name: &str,
    extra: Option<serde_json::Value>,
) {
    if !crate::trace::ENABLED {
        return;
    }
    let mut params = serde_json::json!({
        "activity_id": claim.row.id,
        "attempt": claim.attempt_number,
        "token": claim.lease_token,
    });
    if let (Some(serde_json::Value::Object(extra)), serde_json::Value::Object(params)) =
        (extra, &mut params)
    {
        params.extend(extra);
    }
    crate::trace::record_local(pool, actor, crate::trace::Action::new(name, params)).await;
}

/// `TW2_FenceMiss` / `TW2_Drop` of heartbeat `hb`.
async fn record_heartbeat_step(pool: &DurablePool, actor: &str, name: &str, hb: u64) {
    if crate::trace::ENABLED {
        crate::trace::record_local(
            pool,
            actor,
            crate::trace::Action::new(name, serde_json::json!({ "hb": hb })),
        )
        .await;
    }
}

fn ensure_fenced(changed: usize) -> Result<(), DurableError> {
    if changed == 1 {
        Ok(())
    } else {
        Err(DurableError::FencedWrite)
    }
}
