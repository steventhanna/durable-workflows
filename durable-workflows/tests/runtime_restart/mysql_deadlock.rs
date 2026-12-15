use std::sync::atomic::{AtomicUsize, Ordering};

use diesel::SelectableHelper;
use durable_workflows::{
    persistence::{ScheduleRunRow, ScheduleRunStatus, ScheduleStateRow},
    schema::{durable_schedule_run, durable_schedule_state},
    DbMillis, DurableError, DurableSchedule, MisfirePolicy, OverlapPolicy, ScheduleHandler,
    ScheduleRegistry, ScheduleRunId, WorkflowId,
};

use super::*;

const DUE_SLOT: i64 = 1_767_225_600_000; // 2026-01-01 00:00:00 UTC
const NEXT_SLOT: i64 = DUE_SLOT + 60_000;
const DEADLOCK: &str = include_str!("../fixtures/vitess-deadlock.txt");

struct Context {
    rollbacks: usize,
    attempts: AtomicUsize,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct ScheduledProbe;

impl DurableWorkflow for ScheduledProbe {
    const KIND: &'static str = "schedule_deadlock_probe";
    const VERSION: i32 = 1;
}

impl WorkflowHandler for ScheduledProbe {
    type Context = Context;
    type State = ();
    type Approval = ();
    type Output = ();

    fn initial_state(&self) {}

    async fn step(
        &self,
        _: WorkflowContext<'_, Context>,
        _: (),
        _: WorkflowEvent,
    ) -> Result<WorkflowTransition<(), (), ()>, WorkflowError> {
        Ok(WorkflowTransition::Complete { output: () })
    }
}

struct Schedule;

impl DurableSchedule for Schedule {
    const KEY: &'static str = "schedule_deadlock";
    const VERSION: i32 = 1;
    const CRON: &'static str = "0 * * * * *";
    const TIMEZONE: &'static str = "UTC";
    const MISFIRE: MisfirePolicy = MisfirePolicy::RunLatest;
    const OVERLAP: OverlapPolicy = OverlapPolicy::Allow;
    const MISFIRE_GRACE: Duration = Duration::from_secs(30);
}

impl ScheduleHandler for Schedule {
    type Context = Context;

    async fn start_occurrence(
        context: &Context,
        connection: &mut DurableConnection,
        schedule_run_id: ScheduleRunId,
        scheduled_for: i64,
    ) -> Result<WorkflowId, DurableError> {
        assert_eq!(scheduled_for, DUE_SLOT);
        let workflow = DurableStore::start_with_conn(
            connection,
            &ScheduledProbe,
            StartOptions::default().with_schedule_run_id(schedule_run_id),
        )
        .await?;
        if context.attempts.fetch_add(1, Ordering::Relaxed) < context.rollbacks {
            // Inject the diagnostic Diesel exposes, after writing within the
            // schedule transaction so the failed attempt must roll back.
            return Err(diesel::result::Error::DatabaseError(
                diesel::result::DatabaseErrorKind::Unknown,
                Box::new(DEADLOCK.trim_end().to_owned()),
            )
            .into());
        }
        Ok(workflow.workflow_id)
    }
}

async fn runtime_with_due_slot(
    pool: DurablePool,
    context: Arc<Context>,
    config: RuntimeConfig,
) -> DurableRuntime<Context> {
    let mut connection = pool.get().await.expect("schedule connection");
    support::freeze_database_clock(&mut connection, DUE_SLOT + 1_000).await;
    drop(connection);

    let mut schedules = ScheduleRegistry::new();
    schedules.register::<Schedule>().expect("schedule");
    schedules
        .reconcile_state(
            Schedule::KEY,
            &pool,
            DbMillis::from_database_millis(DUE_SLOT - 1_000),
        )
        .await
        .expect("reconcile due slot");

    DurableRuntime::new(
        pool,
        context,
        Arc::new(durable_workflows::register_durable_workflows!(Context; ScheduledProbe).unwrap()),
        Arc::new(ActivityRegistry::new()),
        Arc::new(TopicRegistry::new()),
        "schedule-deadlock",
        config.with_schedule_poll_interval(Duration::from_millis(20)),
    )
    .expect("runtime definition")
    .with_schedules(Arc::new(schedules))
}

async fn cursor(connection: &mut DurableConnection) -> ScheduleStateRow {
    durable_schedule_state::table
        .find(Schedule::KEY)
        .select(ScheduleStateRow::as_select())
        .first(connection)
        .await
        .expect("schedule state")
}

fn assert_restart_delays(logs: &CapturedLogs, delays: &[u64]) {
    let stops = logs.lines(TASK_STOPPED);
    assert!(stops.len() >= delays.len(), "{stops:#?}");
    for (line, delay) in stops.iter().zip(delays) {
        assert!(line.contains("task=schedule:schedule_deadlock "), "{line}");
        assert!(
            line.contains("failure_kind=\"transient_rolled_back\""),
            "{line}"
        );
        assert!(line.contains(&format!("restart_in_ms={delay} ")), "{line}");
    }
}

#[tokio::test]
async fn wrapped_deadlock_retries_commit_exactly_one_due_slot() {
    // A single session keeps the disposable database clock fixed across
    // schedule polls, workflow completion and the assertions below.
    let Some(pool) = support::fresh_pool_with_max_size(1).await else {
        return;
    };
    let context = Arc::new(Context {
        rollbacks: 4,
        attempts: AtomicUsize::new(0),
    });
    let runtime = runtime_with_due_slot(pool.clone(), context.clone(), config()).await;
    let logs = CapturedLogs::default();
    let _logging = logs.install();
    let handle = runtime.spawn().await.expect("runtime starts");
    let completion = handle.completion_token();

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            assert!(
                !completion.is_cancelled(),
                "{:?}",
                logs.lines(RUNTIME_STOPPED)
            );
            let mut connection = pool.get().await.expect("test connection");
            let runs = durable_schedule_run::table
                .select(ScheduleRunRow::as_select())
                .load::<ScheduleRunRow>(&mut connection)
                .await
                .expect("schedule runs");
            assert!(runs.len() <= 1, "multiple runs for one due slot: {runs:?}");
            if let Some(run) = runs.as_slice().first() {
                assert_eq!(run.status, ScheduleRunStatus::Started);
                let workflow_id = run.workflow_id.expect("started run workflow");
                let status = durable_workflow::table
                    .find(workflow_id)
                    .select(durable_workflow::status)
                    .first::<String>(&mut connection)
                    .await
                    .expect("workflow status");
                if status == "succeeded" {
                    assert_eq!(run.scheduled_for.get(), DUE_SLOT);
                    let state = cursor(&mut connection).await;
                    assert_eq!(state.next_occurrence_at.get(), NEXT_SLOT);
                    assert_eq!(state.next_local_occurrence, "2026-01-01T00:01:00");
                    assert_eq!(
                        durable_workflow::table
                            .count()
                            .get_result::<i64>(&mut connection)
                            .await
                            .expect("workflow count"),
                        1,
                    );
                    break;
                }
            }
            drop(connection);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the only due slot succeeds within its grace");

    assert_eq!(AtomicUsize::load(&context.attempts, Ordering::Relaxed), 5);
    assert_eq!(logs.lines(TASK_STOPPED).len(), 4);
    assert_restart_delays(&logs, &[10, 20, 40, 80]);
    assert!(logs.lines(RUNTIME_STOPPED).is_empty());
    let shutdown = handle
        .shutdown(Duration::from_secs(5))
        .await
        .expect_err("rolled-back attempts are reported at shutdown");
    assert_eq!(shutdown.errors.len(), 4);
}

#[tokio::test]
async fn wrapped_deadlock_outage_leaves_due_slot_uncommitted() {
    let Some(pool) = support::fresh_pool_with_max_size(1).await else {
        return;
    };
    let runtime = runtime_with_due_slot(
        pool.clone(),
        Arc::new(Context {
            rollbacks: usize::MAX,
            attempts: AtomicUsize::new(0),
        }),
        config().with_max_transient_outage(Duration::from_millis(400)),
    )
    .await;
    let logs = CapturedLogs::default();
    let _logging = logs.install();
    let handle = runtime.spawn().await.expect("runtime starts");
    tokio::time::timeout(
        Duration::from_secs(10),
        handle.completion_token().cancelled(),
    )
    .await
    .expect("runtime stops after the transient outage limit");

    let stops = logs.lines(RUNTIME_STOPPED);
    let [stop] = stops.as_slice() else {
        panic!("expected one runtime stop, got {stops:#?}");
    };
    assert!(
        stop.contains("reason=\"transient_outage_exceeded\""),
        "{stop}"
    );
    assert!(
        stop.contains("failure_kind=\"transient_rolled_back\""),
        "{stop}"
    );
    handle
        .shutdown(Duration::from_secs(5))
        .await
        .expect_err("outage stop reported");

    let mut connection = pool.get().await.expect("test connection");
    let state = cursor(&mut connection).await;
    assert_eq!(state.next_occurrence_at.get(), DUE_SLOT);
    assert_eq!(state.next_local_occurrence, "2026-01-01T00:00:00");
    assert!(state.last_materialized_at.is_none());
    assert_eq!(
        durable_schedule_run::table
            .count()
            .get_result::<i64>(&mut connection)
            .await
            .unwrap(),
        0,
    );
    assert_eq!(
        durable_workflow::table
            .count()
            .get_result::<i64>(&mut connection)
            .await
            .unwrap(),
        0,
    );
}
