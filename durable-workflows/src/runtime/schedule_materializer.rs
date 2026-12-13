use std::sync::Arc;

use crate::DbMillis;
use diesel::{
    dsl::not, ExpressionMethods, JoinOnDsl, NullableExpressionMethods, OptionalExtension, QueryDsl,
    SelectableHelper,
};
use diesel_async::RunQueryDsl;

use crate::{
    persistence::{
        self, NewScheduleRunRow, ScheduleRunRow, ScheduleRunStatus, ScheduleStateRow,
        WorkflowStatus,
    },
    schedule::ScheduleCursor,
    schema::{durable_schedule_run, durable_schedule_state, durable_workflow},
    tx::{self, Locked, Tx},
    DurableError, DurablePool, LocalTimeDisposition, MisfirePolicy, OverlapPolicy,
    ScheduleCalendar, ScheduleOccurrence, ScheduleRegistry, ScheduleRunId,
    ScheduleStateReconcileOutcome,
};

const MAX_DUE_OCCURRENCES_PER_TICK: usize = 10_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleMaterializationReport {
    pub schedule_key: String,
    pub inspected: u32,
    pub started: u32,
    pub queued: u32,
    pub skipped: u32,
    pub coalesced: u32,
    pub paused: bool,
}

impl ScheduleMaterializationReport {
    fn empty(schedule_key: &str) -> Self {
        Self {
            schedule_key: schedule_key.to_string(),
            inspected: 0,
            started: 0,
            queued: 0,
            skipped: 0,
            coalesced: 0,
            paused: false,
        }
    }
}

pub struct ScheduleMaterializer<C> {
    pool: DurablePool,
    context: Arc<C>,
    registry: Arc<ScheduleRegistry<C>>,
}

impl<C> ScheduleMaterializer<C>
where
    C: Send + Sync + 'static,
{
    pub fn new(pool: DurablePool, context: Arc<C>, registry: Arc<ScheduleRegistry<C>>) -> Self {
        Self {
            pool,
            context,
            registry,
        }
    }

    pub async fn materialize_schedule_now(
        &self,
        schedule_key: &str,
    ) -> Result<ScheduleMaterializationReport, DurableError> {
        let mut connection = self.pool.get().await?;
        let now = persistence::database_now_millis(&mut connection).await?;
        drop(connection);
        self.materialize_schedule(schedule_key, now).await
    }

    pub async fn materialize_schedule(
        &self,
        schedule_key: &str,
        now: DbMillis,
    ) -> Result<ScheduleMaterializationReport, DurableError> {
        match self
            .registry
            .reconcile_state(schedule_key, &self.pool, now)
            .await?
        {
            ScheduleStateReconcileOutcome::Inserted | ScheduleStateReconcileOutcome::Upgraded => {
                return Ok(ScheduleMaterializationReport::empty(schedule_key));
            }
            ScheduleStateReconcileOutcome::Preserved => {}
            ScheduleStateReconcileOutcome::NewerPersisted => {
                return Err(DurableError::Conflict(format!(
                    "schedule {schedule_key} has a newer persisted definition"
                )));
            }
        }

        let metadata =
            self.registry
                .get(schedule_key)
                .cloned()
                .ok_or_else(|| DurableError::NotFound {
                    resource: "schedule definition",
                    identifier: schedule_key.to_string(),
                })?;
        let calendar = self
            .registry
            .calendar(schedule_key)
            .cloned()
            .ok_or_else(|| DurableError::NotFound {
                resource: "schedule calendar",
                identifier: schedule_key.to_string(),
            })?;
        let context = self.context.clone();
        let registry = self.registry.clone();
        let schedule_key = schedule_key.to_string();
        let mut connection = self.pool.get().await?;
        crate::dialect::transaction(
            &mut connection,
            async move |Tx {
                            connection,
                            scope,
                            trace,
                        }| {
                let trace = trace.declare_unmodeled("schedule_materialize", true);
                let state = tx::lock_first(
                    connection,
                    scope,
                    durable_schedule_state::table
                        .find(&schedule_key)
                        .for_update()
                        .select(ScheduleStateRow::as_select()),
                )
                .await?;
                if state.definition_version != metadata.version
                    || state.definition_fingerprint != metadata.fingerprint
                {
                    return Err(DurableError::Conflict(format!(
                        "schedule {schedule_key} definition changed while materializing"
                    )));
                }
                let mut report = ScheduleMaterializationReport::empty(&schedule_key);
                if state.paused_at.is_some() {
                    report.paused = true;
                    return Ok(trace.commit(report));
                }
                let cursor = ScheduleCursor::load(&schedule_key, &state.next_local_occurrence)?;
                let mut occurrence = calendar.occurrence_at_local(cursor.local().datetime())?;
                if occurrence.local_occurrence != state.next_local_occurrence
                    || occurrence.due_at != state.next_occurrence_at.get()
                {
                    return Err(DurableError::InvalidState(format!(
                        "schedule {schedule_key} persisted local and UTC occurrences disagree"
                    )));
                }
                let (due, next, outcomes) = plan_due_chunk(
                    &calendar,
                    occurrence,
                    metadata.misfire,
                    metadata.misfire_grace_millis,
                    now,
                )?;
                occurrence = next;
                report.inspected = u32::try_from(due.len()).map_err(|_| {
                    DurableError::InvalidState("schedule occurrence count exceeds u32".to_string())
                })?;
                let mut overlap = match metadata.overlap {
                    OverlapPolicy::Allow => OverlapState::Allow,
                    OverlapPolicy::SkipIfActive => OverlapState::SkipIfActive {
                        active: !due.is_empty()
                            && active_workflow_count(connection, state.as_ref()).await? > 0,
                    },
                    OverlapPolicy::QueueOne => {
                        let queued_run = oldest_queued_run(connection, state.as_ref()).await?;
                        let active = (queued_run.is_some() || !due.is_empty())
                            && active_workflow_count(connection, state.as_ref()).await? > 0;
                        if let Some(run_id) = queued_run.filter(|_| !active) {
                            promote_queued(
                                connection,
                                state.as_ref(),
                                registry.as_ref(),
                                context.as_ref(),
                                run_id,
                            )
                            .await?;
                            report.started = report.started.saturating_add(1);
                            OverlapState::QueueOne {
                                active: true,
                                queued: false,
                            }
                        } else {
                            OverlapState::QueueOne {
                                active,
                                queued: queued_run.is_some(),
                            }
                        }
                    }
                };
                for (occurrence, outcome) in due.into_iter().zip(outcomes) {
                    let target = MaterializationTarget {
                        registry: registry.as_ref(),
                        context: context.as_ref(),
                        schedule_key: &schedule_key,
                        overlap: &mut overlap,
                        now,
                    };
                    materialize_occurrence(connection, target, occurrence, outcome, &mut report)
                        .await?;
                }
                if report.inspected == 0 {
                    return Ok(trace.commit(report));
                }
                let cursor = cursor.advance_to(occurrence.local())?;
                let changed = diesel::update(
                    durable_schedule_state::table
                        .find(&schedule_key)
                        .filter(durable_schedule_state::definition_version.eq(metadata.version))
                        .filter(
                            durable_schedule_state::definition_fingerprint
                                .eq(&metadata.fingerprint),
                        )
                        .filter(
                            durable_schedule_state::next_local_occurrence
                                .eq(&state.next_local_occurrence),
                        ),
                )
                .set((
                    durable_schedule_state::next_local_occurrence.eq(cursor.local().to_string()),
                    durable_schedule_state::next_occurrence_at
                        .eq(DbMillis::from_requested_millis(occurrence.due_at)),
                    durable_schedule_state::last_materialized_at.eq(Some(now)),
                    durable_schedule_state::updated_at.eq(now),
                ))
                .execute(connection)
                .await?;
                ensure_single_change(changed)?;
                Ok(trace.commit(report))
            },
        )
        .await
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OccurrenceOutcome {
    Start,
    Skip(&'static str),
    Coalesce,
}

fn plan_due_chunk(
    calendar: &ScheduleCalendar,
    mut occurrence: ScheduleOccurrence,
    policy: MisfirePolicy,
    grace_millis: i64,
    now: DbMillis,
) -> Result<
    (
        Vec<ScheduleOccurrence>,
        ScheduleOccurrence,
        Vec<OccurrenceOutcome>,
    ),
    DurableError,
> {
    let mut due = Vec::new();
    while occurrence.due_at <= now.get() && due.len() < MAX_DUE_OCCURRENCES_PER_TICK {
        due.push(occurrence.clone());
        occurrence = calendar.next_after_local(occurrence.local_datetime)?;
    }
    let budget = match policy {
        MisfirePolicy::Skip => 0,
        MisfirePolicy::RunLatest => 1,
        MisfirePolicy::CatchUp { max_occurrences } => max_occurrences,
    };
    let mut following_runnable = 0;
    if occurrence.due_at <= now.get() {
        if let Some(last) = due.last() {
            let mut after = last.local_datetime;
            // Later runnable slots determine which entries in this chunk are
            // outside the global latest-N budget. They remain pending for the next tick.
            while following_runnable < budget {
                let Some(next) = calendar.next_runnable_through(after, now.get())? else {
                    break;
                };
                following_runnable += 1;
                after = next.local_datetime;
            }
        }
    }
    let outcomes = classify(&due, policy, grace_millis, now, following_runnable);
    Ok((due, occurrence, outcomes))
}

fn classify(
    due: &[ScheduleOccurrence],
    policy: MisfirePolicy,
    grace_millis: i64,
    now: DbMillis,
    following_runnable: u32,
) -> Vec<OccurrenceOutcome> {
    let mut outcomes = vec![OccurrenceOutcome::Skip("dst_gap"); due.len()];
    let runnable = due
        .iter()
        .enumerate()
        .filter_map(|(index, occurrence)| {
            (occurrence.disposition != LocalTimeDisposition::Gap).then_some(index)
        })
        .collect::<Vec<_>>();
    match policy {
        MisfirePolicy::Skip => {
            for index in runnable {
                outcomes[index] = if due[index].due_at.saturating_add(grace_millis) < now.get() {
                    OccurrenceOutcome::Skip("misfire_skip")
                } else {
                    OccurrenceOutcome::Start
                };
            }
        }
        MisfirePolicy::RunLatest => {
            if let Some((&latest, earlier)) = runnable.split_last() {
                outcomes[latest] = if following_runnable == 0 {
                    OccurrenceOutcome::Start
                } else {
                    OccurrenceOutcome::Coalesce
                };
                for index in earlier {
                    outcomes[*index] = OccurrenceOutcome::Coalesce;
                }
            }
        }
        MisfirePolicy::CatchUp { max_occurrences } => {
            let start_count = usize::try_from(max_occurrences.saturating_sub(following_runnable))
                .unwrap_or(usize::MAX)
                .min(runnable.len());
            let split = runnable.len().saturating_sub(start_count);
            for index in &runnable[..split] {
                outcomes[*index] = OccurrenceOutcome::Skip("catch_up_limit");
            }
            for index in &runnable[split..] {
                outcomes[*index] = OccurrenceOutcome::Start;
            }
        }
    }
    outcomes
}

enum OverlapState {
    Allow,
    SkipIfActive { active: bool },
    QueueOne { active: bool, queued: bool },
}

impl OverlapState {
    fn record_started(&mut self) {
        match self {
            Self::Allow => {}
            Self::SkipIfActive { active } | Self::QueueOne { active, .. } => *active = true,
        }
    }
}

struct MaterializationTarget<'a, C> {
    registry: &'a ScheduleRegistry<C>,
    context: &'a C,
    schedule_key: &'a str,
    overlap: &'a mut OverlapState,
    now: DbMillis,
}

async fn materialize_occurrence<C>(
    connection: &mut crate::DurableConnection,
    target: MaterializationTarget<'_, C>,
    occurrence: ScheduleOccurrence,
    outcome: OccurrenceOutcome,
    report: &mut ScheduleMaterializationReport,
) -> Result<(), DurableError>
where
    C: Send + Sync + 'static,
{
    let outcome = match (outcome, &mut *target.overlap) {
        (OccurrenceOutcome::Start, OverlapState::SkipIfActive { active: true }) => {
            OccurrenceOutcome::Skip("overlap_active")
        }
        (
            OccurrenceOutcome::Start,
            OverlapState::QueueOne {
                active: true,
                queued: true,
            },
        ) => OccurrenceOutcome::Skip("overlap_queue_full"),
        (
            OccurrenceOutcome::Start,
            OverlapState::QueueOne {
                active: true,
                queued,
            },
        ) => {
            diesel::insert_into(durable_schedule_run::table)
                .values(NewScheduleRunRow {
                    schedule_key: target.schedule_key.to_string(),
                    local_occurrence: occurrence.local_occurrence,
                    scheduled_for: DbMillis::from_requested_millis(occurrence.scheduled_for),
                    materialized_at: target.now,
                    status: ScheduleRunStatus::Queued,
                    reason: Some("overlap_queue_one".to_string()),
                    actor_id: None,
                    workflow_id: None,
                    created_at: target.now,
                })
                .execute(connection)
                .await?;
            *queued = true;
            report.queued = report.queued.saturating_add(1);
            return Ok(());
        }
        (
            OccurrenceOutcome::Start,
            OverlapState::Allow
            | OverlapState::SkipIfActive { active: false }
            | OverlapState::QueueOne { active: false, .. },
        ) => OccurrenceOutcome::Start,
        (OccurrenceOutcome::Skip(_) | OccurrenceOutcome::Coalesce, _) => outcome,
    };
    let (status, reason) = match outcome {
        OccurrenceOutcome::Start => (ScheduleRunStatus::Materializing, None),
        OccurrenceOutcome::Skip(reason) => (ScheduleRunStatus::Skipped, Some(reason.to_string())),
        OccurrenceOutcome::Coalesce => {
            (ScheduleRunStatus::Coalesced, Some("run_latest".to_string()))
        }
    };
    let run_id = crate::dialect::insert_schedule_run(
        connection,
        NewScheduleRunRow {
            schedule_key: target.schedule_key.to_string(),
            local_occurrence: occurrence.local_occurrence,
            scheduled_for: DbMillis::from_requested_millis(occurrence.scheduled_for),
            materialized_at: target.now,
            status,
            reason,
            actor_id: None,
            workflow_id: None,
            created_at: target.now,
        },
    )
    .await?;
    match outcome {
        OccurrenceOutcome::Start => {
            let schedule_run_id = run_id;
            let workflow_id = target
                .registry
                .start_occurrence(
                    target.schedule_key,
                    target.context,
                    connection,
                    schedule_run_id,
                    occurrence.scheduled_for,
                )
                .await?;
            let changed = diesel::update(
                durable_schedule_run::table
                    .find(schedule_run_id)
                    .filter(durable_schedule_run::status.eq(ScheduleRunStatus::Materializing)),
            )
            .set((
                durable_schedule_run::status.eq(ScheduleRunStatus::Started),
                durable_schedule_run::workflow_id.eq(Some(workflow_id)),
            ))
            .execute(connection)
            .await?;
            ensure_single_change(changed)?;
            target.overlap.record_started();
            report.started = report.started.saturating_add(1);
        }
        OccurrenceOutcome::Skip(_) => report.skipped = report.skipped.saturating_add(1),
        OccurrenceOutcome::Coalesce => report.coalesced = report.coalesced.saturating_add(1),
    }
    Ok(())
}

/// Non-terminal workflows started by runs of the schedule whose state row
/// `state` locked (S29). The key comes from the locked row.
pub(crate) async fn active_workflow_count(
    connection: &mut crate::DurableConnection,
    state: Locked<'_, &ScheduleStateRow>,
) -> Result<i64, DurableError> {
    let schedule_key = state.row().schedule_key.as_str();
    Ok(durable_workflow::table
        .inner_join(
            durable_schedule_run::table
                .on(durable_workflow::schedule_run_id.eq(durable_schedule_run::id.nullable())),
        )
        .filter(durable_schedule_run::schedule_key.eq(schedule_key))
        .filter(not(
            durable_workflow::status.eq_any(WorkflowStatus::TERMINAL)
        ))
        .count()
        .get_result::<i64>(connection)
        .await?)
}

/// The schedule-state lock serializes the candidate read with queue creation
/// and promotion. The status/timeline index finds the oldest queued row
/// without traversing other statuses.
async fn oldest_queued_run(
    connection: &mut crate::DurableConnection,
    state: Locked<'_, &ScheduleStateRow>,
) -> Result<Option<ScheduleRunId>, DurableError> {
    Ok(durable_schedule_run::table
        .filter(durable_schedule_run::schedule_key.eq(&state.schedule_key))
        .filter(durable_schedule_run::status.eq(ScheduleRunStatus::Queued))
        .order((
            durable_schedule_run::scheduled_for.asc(),
            durable_schedule_run::id.asc(),
        ))
        .select(durable_schedule_run::id)
        .first(connection)
        .await
        .optional()?)
}

async fn promote_queued<C>(
    connection: &mut crate::DurableConnection,
    state: Locked<'_, &ScheduleStateRow>,
    registry: &ScheduleRegistry<C>,
    context: &C,
    run_id: ScheduleRunId,
) -> Result<(), DurableError>
where
    C: Send + Sync + 'static,
{
    let schedule_key = state.schedule_key.as_str();
    // Lock by ID only when promoting, so an empty queue takes no run-row lock.
    let run = tx::lock_first(
        connection,
        state.scope(),
        durable_schedule_run::table
            .find(run_id)
            .filter(durable_schedule_run::schedule_key.eq(schedule_key))
            .filter(durable_schedule_run::status.eq(ScheduleRunStatus::Queued))
            .for_update()
            .select(ScheduleRunRow::as_select()),
    )
    .await?;
    let schedule_run_id = run.id;
    let workflow_id = registry
        .start_occurrence(
            schedule_key,
            context,
            connection,
            schedule_run_id,
            run.scheduled_for.get(),
        )
        .await?;
    let changed = diesel::update(
        durable_schedule_run::table
            .find(run.id)
            .filter(durable_schedule_run::status.eq(ScheduleRunStatus::Queued)),
    )
    .set((
        durable_schedule_run::status.eq(ScheduleRunStatus::Started),
        durable_schedule_run::workflow_id.eq(Some(workflow_id)),
        durable_schedule_run::reason.eq(Some("queue_one_promoted".to_string())),
    ))
    .execute(connection)
    .await?;
    ensure_single_change(changed)
}

fn ensure_single_change(changed: usize) -> Result<(), DurableError> {
    if changed == 1 {
        Ok(())
    } else {
        Err(DurableError::FencedWrite)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};

    fn assert_chunked_matches_full(timezone: &str, start: chrono::DateTime<Utc>, now: DbMillis) {
        let calendar = ScheduleCalendar::new("0 * * * * *", timezone).expect("calendar");
        let first = calendar.next_after(start).expect("first occurrence");
        let mut next = first.clone();
        let mut all = Vec::new();
        while next.due_at <= now.get() {
            all.push(next.clone());
            next = calendar
                .next_after_local(next.local_datetime)
                .expect("next");
        }
        assert!(all.len() > MAX_DUE_OCCURRENCES_PER_TICK);
        for policy in [
            MisfirePolicy::Skip,
            MisfirePolicy::RunLatest,
            MisfirePolicy::CatchUp { max_occurrences: 2 },
            MisfirePolicy::CatchUp {
                max_occurrences: 100,
            },
        ] {
            let expected = classify(&all, policy, 60_000, now, 0);
            let mut actual = Vec::new();
            let mut occurrence = first.clone();
            let mut ticks = 0;
            while occurrence.due_at <= now.get() {
                let (due, next, outcomes) =
                    plan_due_chunk(&calendar, occurrence.clone(), policy, 60_000, now)
                        .expect("recoverable chunk");
                assert!(!due.is_empty());
                assert!(due.len() <= MAX_DUE_OCCURRENCES_PER_TICK);
                assert!(next.local_datetime > occurrence.local_datetime);
                actual.extend(due.into_iter().zip(outcomes));
                occurrence = next;
                ticks += 1;
                assert!(ticks <= 4, "recovery must make bounded progress");
            }
            assert_eq!(
                actual,
                all.iter().cloned().zip(expected).collect::<Vec<_>>()
            );
        }
    }

    #[test]
    fn over_bound_backlog_recovers_without_repeating_the_latest_n_budget() {
        let start = Utc
            .with_ymd_and_hms(2026, 1, 1, 0, 0, 0)
            .single()
            .expect("start");
        assert_chunked_matches_full(
            "UTC",
            start,
            DbMillis::from_database_millis(start.timestamp_millis() + 20_001 * 60_000),
        );
    }

    #[test]
    fn chunk_boundary_preserves_dst_gap_and_fold_policies() {
        for (month, day, hour) in [(3, 8, 9), (11, 1, 7)] {
            let boundary = Utc
                .with_ymd_and_hms(2026, month, day, hour, 0, 0)
                .single()
                .expect("boundary");
            let start = boundary - chrono::Duration::minutes(10_000);
            assert_chunked_matches_full(
                "America/Denver",
                start,
                DbMillis::from_database_millis(
                    (boundary + chrono::Duration::hours(3)).timestamp_millis(),
                ),
            );
        }
    }
}
