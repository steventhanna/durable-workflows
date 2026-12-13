mod support;

use durable_workflows::DbMillis;
use std::{sync::Arc, time::Duration};

use chrono::{TimeZone, Utc};
use diesel::{ExpressionMethods, QueryDsl, SelectableHelper};
use diesel_async::RunQueryDsl;
use durable_workflows::DurableConnection;
use durable_workflows::{
    admin::{AdminControlService, Operator},
    persistence::ScheduleRunRow,
    schema::{durable_schedule_run, durable_workflow},
    ActivityRegistry, DurableError, DurableSchedule, DurableStore, DurableWorkflow, MisfirePolicy,
    OverlapPolicy, ScheduleHandler, ScheduleMaterializer, ScheduleRegistry, ScheduleRunId,
    StartOptions, WorkflowContext, WorkflowError, WorkflowEvent, WorkflowHandler, WorkflowId,
    WorkflowRegistry, WorkflowTransition,
};

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct OverlapWorkflow;

impl DurableWorkflow for OverlapWorkflow {
    const KIND: &'static str = "overlap_test_workflow";
    const VERSION: i32 = 1;
}

impl WorkflowHandler for OverlapWorkflow {
    type Context = ();
    type State = ();
    type Approval = bool;
    type Output = ();

    fn initial_state(&self) -> Self::State {}

    async fn step(
        &self,
        _context: WorkflowContext<'_, Self::Context>,
        _state: Self::State,
        _event: WorkflowEvent,
    ) -> Result<WorkflowTransition<Self::State, Self::Approval, Self::Output>, WorkflowError> {
        Ok(WorkflowTransition::Complete { output: () })
    }
}

macro_rules! overlap_schedule {
    ($name:ident, $key:literal, $overlap:expr) => {
        struct $name;

        impl DurableSchedule for $name {
            const KEY: &'static str = $key;
            const VERSION: i32 = 1;
            const CRON: &'static str = "0 * * * * *";
            const TIMEZONE: &'static str = "UTC";
            const MISFIRE: MisfirePolicy = MisfirePolicy::CatchUp { max_occurrences: 3 };
            const OVERLAP: OverlapPolicy = $overlap;
            const MISFIRE_GRACE: Duration = Duration::from_secs(10);
        }

        impl ScheduleHandler for $name {
            type Context = ();

            async fn start_occurrence(
                _context: &Self::Context,
                connection: &mut DurableConnection,
                schedule_run_id: ScheduleRunId,
                _scheduled_for: i64,
            ) -> Result<WorkflowId, DurableError> {
                Ok(DurableStore::start_with_conn(
                    connection,
                    &OverlapWorkflow,
                    StartOptions::default().with_schedule_run_id(schedule_run_id),
                )
                .await?
                .workflow_id)
            }
        }
    };
}

overlap_schedule!(AllowSchedule, "allow_overlap", OverlapPolicy::Allow);
overlap_schedule!(
    SkipActiveSchedule,
    "skip_active",
    OverlapPolicy::SkipIfActive
);
overlap_schedule!(QueueOneSchedule, "queue_one", OverlapPolicy::QueueOne);

fn registry() -> Arc<ScheduleRegistry<()>> {
    let mut registry = ScheduleRegistry::new();
    registry.register::<AllowSchedule>().expect("allow");
    registry
        .register::<SkipActiveSchedule>()
        .expect("skip active");
    registry.register::<QueueOneSchedule>().expect("queue one");
    Arc::new(registry)
}

fn at_minute(minute: i64) -> i64 {
    Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0)
        .single()
        .expect("instant")
        .timestamp_millis()
        + minute * 60_000
}

async fn runs(pool: &durable_workflows::DurablePool, key: &str) -> Vec<ScheduleRunRow> {
    let mut connection = pool.get().await.expect("connection");
    durable_schedule_run::table
        .filter(durable_schedule_run::schedule_key.eq(key))
        .order((
            durable_schedule_run::scheduled_for.asc(),
            durable_schedule_run::id.asc(),
        ))
        .select(ScheduleRunRow::as_select())
        .load(&mut connection)
        .await
        .expect("runs")
}

#[tokio::test]
async fn overlap_policies_apply_globally_to_each_selected_occurrence() {
    let Some(pool) = support::fresh_pool().await else {
        return;
    };
    let registry = registry();
    for key in [
        AllowSchedule::KEY,
        SkipActiveSchedule::KEY,
        QueueOneSchedule::KEY,
    ] {
        registry
            .reconcile_state(key, &pool, DbMillis::from_database_millis(at_minute(0)))
            .await
            .expect("state");
    }
    let materializer = ScheduleMaterializer::new(pool.clone(), Arc::new(()), registry);
    let allow = materializer
        .materialize_schedule(
            AllowSchedule::KEY,
            DbMillis::from_database_millis(at_minute(3)),
        )
        .await
        .expect("allow");
    assert_eq!((allow.started, allow.queued, allow.skipped), (3, 0, 0));

    let skip = materializer
        .materialize_schedule(
            SkipActiveSchedule::KEY,
            DbMillis::from_database_millis(at_minute(3)),
        )
        .await
        .expect("skip active");
    assert_eq!((skip.started, skip.queued, skip.skipped), (1, 0, 2));
    assert_eq!(
        runs(&pool, SkipActiveSchedule::KEY)
            .await
            .iter()
            .map(|run| run.status.as_str())
            .collect::<Vec<_>>(),
        vec!["started", "skipped", "skipped"]
    );
    let skipped_runs = runs(&pool, SkipActiveSchedule::KEY).await;
    let blocked_workflow_id = skipped_runs[0].workflow_id.expect("started workflow");
    let mut connection = pool.get().await.expect("connection");
    diesel::update(durable_workflow::table.find(blocked_workflow_id))
        .set((
            durable_workflow::status.eq("blocked"),
            durable_workflow::error_category.eq(Some("activity_retry_exhausted")),
        ))
        .execute(&mut connection)
        .await
        .expect("block exhausted workflow");
    drop(connection);
    let after_block = materializer
        .materialize_schedule(
            SkipActiveSchedule::KEY,
            DbMillis::from_database_millis(at_minute(4)),
        )
        .await
        .expect("materialize after blocked occurrence");
    assert_eq!((after_block.started, after_block.skipped), (0, 1));

    let queue = materializer
        .materialize_schedule(
            QueueOneSchedule::KEY,
            DbMillis::from_database_millis(at_minute(3)),
        )
        .await
        .expect("queue one");
    assert_eq!((queue.started, queue.queued, queue.skipped), (1, 1, 1));
    assert_eq!(
        runs(&pool, QueueOneSchedule::KEY)
            .await
            .iter()
            .map(|run| run.status.as_str())
            .collect::<Vec<_>>(),
        vec!["started", "queued", "skipped"]
    );
}

#[tokio::test]
async fn queue_one_promotes_once_after_the_active_workflow_finishes() {
    let Some(pool) = support::fresh_pool().await else {
        return;
    };
    let registry = registry();
    registry
        .reconcile_state(
            QueueOneSchedule::KEY,
            &pool,
            DbMillis::from_database_millis(at_minute(0)),
        )
        .await
        .expect("state");
    let initial = ScheduleMaterializer::new(pool.clone(), Arc::new(()), registry.clone());
    initial
        .materialize_schedule(
            QueueOneSchedule::KEY,
            DbMillis::from_database_millis(at_minute(3)),
        )
        .await
        .expect("initial queue");
    let initial_runs = runs(&pool, QueueOneSchedule::KEY).await;
    let active_workflow_id = initial_runs[0].workflow_id.expect("active workflow");
    let mut connection = pool.get().await.expect("connection");
    diesel::update(durable_workflow::table.find(active_workflow_id))
        .set((
            durable_workflow::status.eq("succeeded"),
            durable_workflow::completed_at.eq(Some(DbMillis::from_database_millis(at_minute(3)))),
        ))
        .execute(&mut connection)
        .await
        .expect("complete active workflow");
    drop(connection);

    let left = ScheduleMaterializer::new(pool.clone(), Arc::new(()), registry.clone());
    let right = ScheduleMaterializer::new(pool.clone(), Arc::new(()), registry);
    let (left, right) = tokio::join!(
        left.materialize_schedule(
            QueueOneSchedule::KEY,
            DbMillis::from_database_millis(at_minute(3) + 1)
        ),
        right.materialize_schedule(
            QueueOneSchedule::KEY,
            DbMillis::from_database_millis(at_minute(3) + 1)
        ),
    );
    assert_eq!(
        left.expect("left").started + right.expect("right").started,
        1
    );
    let promoted = runs(&pool, QueueOneSchedule::KEY).await;
    assert_eq!(
        promoted
            .iter()
            .map(|run| run.status.as_str())
            .collect::<Vec<_>>(),
        vec!["started", "started", "skipped"]
    );
    assert_eq!(promoted[1].reason.as_deref(), Some("queue_one_promoted"));
    assert!(promoted[1].workflow_id.is_some());
}

#[cfg(not(feature = "trace-model"))]
#[tokio::test]
async fn schedule_polling_small_history() {
    poll_with_terminal_history(100).await;
}

#[cfg(not(feature = "trace-model"))]
#[tokio::test]
async fn schedule_polling_large_history() {
    poll_with_terminal_history(50_000).await;
}

#[cfg(not(feature = "trace-model"))]
async fn poll_with_terminal_history(history_size: i64) {
    use durable_workflows::persistence::{NewScheduleRunRow, ScheduleRunStatus};

    let Some(pool) = support::fresh_pool().await else {
        return;
    };
    let registry = registry();
    let left = ScheduleMaterializer::new(pool.clone(), Arc::new(()), registry.clone());
    let right = ScheduleMaterializer::new(pool.clone(), Arc::new(()), registry.clone());
    let initial = DbMillis::from_database_millis(at_minute(0));
    let due = DbMillis::from_database_millis(at_minute(3));

    for (key, expected) in [
        (
            SkipActiveSchedule::KEY,
            [
                ScheduleRunStatus::Started,
                ScheduleRunStatus::Skipped,
                ScheduleRunStatus::Skipped,
            ],
        ),
        (
            QueueOneSchedule::KEY,
            [
                ScheduleRunStatus::Started,
                ScheduleRunStatus::Queued,
                ScheduleRunStatus::Skipped,
            ],
        ),
    ] {
        registry
            .reconcile_state(key, &pool, initial)
            .await
            .expect("state");
        let mut connection = pool.get().await.expect("connection");
        for chunk_start in (0..history_size).step_by(500) {
            let history = (chunk_start..(chunk_start + 500).min(history_size))
                .map(|offset| {
                    let millis = at_minute(offset - history_size);
                    let local = chrono::DateTime::from_timestamp_millis(millis)
                        .expect("historical occurrence")
                        .format("%Y-%m-%dT%H:%M:%S");
                    let time = DbMillis::from_database_millis(millis);
                    NewScheduleRunRow {
                        schedule_key: key.to_string(),
                        local_occurrence: local.to_string(),
                        scheduled_for: time,
                        materialized_at: time,
                        status: ScheduleRunStatus::Skipped,
                        reason: None,
                        actor_id: None,
                        workflow_id: None,
                        created_at: time,
                    }
                })
                .collect::<Vec<_>>();
            diesel::insert_into(durable_schedule_run::table)
                .values(&history)
                .execute(&mut connection)
                .await
                .expect("seed terminal history");
        }
        drop(connection);

        let idle = left
            .materialize_schedule(key, initial)
            .await
            .expect("idle poll");
        assert_eq!((idle.inspected, idle.started, idle.queued), (0, 0, 0));

        let (left_report, right_report) = tokio::join!(
            left.materialize_schedule(key, due),
            right.materialize_schedule(key, due),
        );
        let mut inspected = [0; 2];
        for (slot, result) in inspected.iter_mut().zip([left_report, right_report]) {
            let report = match result {
                Ok(report) => report,
                // MySQL reconciliation can deadlock on a shared-to-exclusive
                // state-lock upgrade. A fresh poll is how the runtime recovers.
                Err(error) if error.is_transient() => right
                    .materialize_schedule(key, due)
                    .await
                    .expect("retry due poll after transient error"),
                Err(error) => panic!("due poll failed: {error}"),
            };
            *slot = report.inspected;
        }
        inspected.sort_unstable();
        assert_eq!(inspected, [0, 3]);

        let mut connection = pool.get().await.expect("connection");
        let materialized = durable_schedule_run::table
            .filter(durable_schedule_run::schedule_key.eq(key))
            .filter(durable_schedule_run::scheduled_for.gt(initial))
            .order(durable_schedule_run::scheduled_for.asc())
            .select(durable_schedule_run::status)
            .load::<ScheduleRunStatus>(&mut connection)
            .await
            .expect("due runs");
        assert_eq!(materialized, expected);
    }
}

async fn complete_workflow(
    pool: &durable_workflows::DurablePool,
    workflow_id: durable_workflows::WorkflowId,
) {
    let mut connection = pool.get().await.expect("connection");
    diesel::update(durable_workflow::table.find(workflow_id))
        .set((
            durable_workflow::status.eq("succeeded"),
            durable_workflow::completed_at.eq(Some(DbMillis::from_database_millis(at_minute(1)))),
        ))
        .execute(&mut connection)
        .await
        .expect("complete workflow");
}

/// G12: run-now respects the overlap policy (S29) and ignores the pause.
#[tokio::test]
async fn run_now_respects_the_overlap_policy_and_ignores_the_pause() {
    let Some(pool) = support::fresh_pool().await else {
        return;
    };
    let registry = registry();
    let materializer = ScheduleMaterializer::new(pool.clone(), Arc::new(()), registry.clone());
    for key in [
        AllowSchedule::KEY,
        SkipActiveSchedule::KEY,
        QueueOneSchedule::KEY,
    ] {
        registry
            .reconcile_state(key, &pool, DbMillis::from_database_millis(at_minute(0)))
            .await
            .expect("state");
        let report = materializer
            .materialize_schedule(key, DbMillis::from_database_millis(at_minute(1)))
            .await
            .expect("first occurrence");
        assert_eq!(report.started, 1);
    }
    let mut workflows = WorkflowRegistry::new();
    workflows
        .register::<OverlapWorkflow>()
        .expect("workflow registration");
    let service = AdminControlService::new(
        pool.clone(),
        Arc::new(workflows),
        Arc::new(ActivityRegistry::new()),
    )
    .with_schedules(Arc::new(()), registry);
    let operator = Operator::new("42", "Operational backfill").expect("operator");

    for (key, policy) in [
        (SkipActiveSchedule::KEY, "SkipIfActive"),
        (QueueOneSchedule::KEY, "QueueOne"),
    ] {
        match service.run_schedule_now(key, &operator).await {
            Err(DurableError::Conflict(message)) => assert_eq!(
                message,
                format!(
                    "schedule {key} has an active run; overlap policy {policy} rejects run-now"
                )
            ),
            other => panic!("run-now on {key} with an active run: {other:?}"),
        }
        assert_eq!(runs(&pool, key).await.len(), 1, "no manual run for {key}");
    }
    service
        .run_schedule_now(AllowSchedule::KEY, &operator)
        .await
        .expect("Allow runs now while a run is active");

    let active = runs(&pool, SkipActiveSchedule::KEY).await[0]
        .workflow_id
        .expect("active workflow");
    complete_workflow(&pool, active).await;
    service
        .run_schedule_now(SkipActiveSchedule::KEY, &operator)
        .await
        .expect("SkipIfActive runs now once no run is active");

    service
        .pause_schedule(QueueOneSchedule::KEY, &operator)
        .await
        .expect("pause");
    let active = runs(&pool, QueueOneSchedule::KEY).await[0]
        .workflow_id
        .expect("active workflow");
    complete_workflow(&pool, active).await;
    let manual = service
        .run_schedule_now(QueueOneSchedule::KEY, &operator)
        .await
        .expect("run-now ignores the pause");
    let queue_runs = runs(&pool, QueueOneSchedule::KEY).await;
    assert_eq!(queue_runs.len(), 2);
    assert_eq!(queue_runs[1].workflow_id, Some(manual.workflow_id));
}
