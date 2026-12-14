use std::{
    io,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        OnceLock,
    },
};

use diesel::{ExpressionMethods, JoinOnDsl, NullableExpressionMethods};
use durable_workflows::{
    schema::{durable_activity, durable_activity_attempt, durable_schedule_run, durable_workflow},
    ActivityCommand, ActivityContext, ActivityError, ActivityHandler, ActivityId, ActivityTopic,
    DbMillis, DurableActivity, DurableError, DurableSchedule, MisfirePolicy, OverlapPolicy,
    ProgressEvent, ProgressReporter, RetryPolicy, ScheduleHandler, ScheduleRegistry, ScheduleRunId,
    WorkflowId,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::*;

const RESET: &str =
    "rpc error: code = Unknown desc = connection error: desc = \"read: connection reset by peer\"";
const QUERY_RESETS: usize = 4;

#[derive(Default)]
struct Context {
    schedule_calls: AtomicUsize,
    first_workflow: OnceLock<WorkflowId>,
    reporters: Mutex<Vec<(ActivityId, ProgressReporter)>>,
}

struct Schedule;

impl DurableSchedule for Schedule {
    const KEY: &'static str = "reset_schedule";
    const VERSION: i32 = 1;
    const CRON: &'static str = "* * * * * *";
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
        _: i64,
    ) -> Result<WorkflowId, DurableError> {
        if context.schedule_calls.fetch_add(1, Ordering::Relaxed) < QUERY_RESETS {
            // The server/proxy message is the only available diagnostic for
            // this Diesel query error kind.
            return Err(diesel::result::Error::DatabaseError(
                diesel::result::DatabaseErrorKind::Unknown,
                Box::new(RESET.to_owned()),
            )
            .into());
        }
        let workflow_id = DurableStore::start_with_conn(
            connection,
            &ScheduledWorkflow,
            StartOptions::default().with_schedule_run_id(schedule_run_id),
        )
        .await?
        .workflow_id;
        context.first_workflow.get_or_init(|| workflow_id);
        Ok(workflow_id)
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct ScheduledWorkflow;

impl DurableWorkflow for ScheduledWorkflow {
    const KIND: &'static str = "reset_workflow";
    const VERSION: i32 = 1;
}

impl WorkflowHandler for ScheduledWorkflow {
    type Context = Context;
    type State = ();
    type Approval = ();
    type Output = ();

    fn initial_state(&self) {}

    async fn step(
        &self,
        _: WorkflowContext<'_, Context>,
        _: (),
        event: WorkflowEvent,
    ) -> Result<WorkflowTransition<(), (), ()>, WorkflowError> {
        match event {
            WorkflowEvent::Started => Ok(WorkflowTransition::RunActivity {
                state: (),
                activity: ActivityCommand::new(&ScheduledActivity, None).expect("activity command"),
            }),
            WorkflowEvent::ActivitySucceeded { .. } => {
                Ok(WorkflowTransition::Complete { output: () })
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }
}

#[derive(Clone, Copy)]
struct Topic;

impl ActivityTopic for Topic {
    fn key(self) -> &'static str {
        "reset_topic"
    }

    fn max_concurrency(self) -> u32 {
        1
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct ScheduledActivity;

impl DurableActivity for ScheduledActivity {
    type Topic = Topic;

    const KIND: &'static str = "reset_activity";
    const VERSION: i32 = 1;
    const MAX_ATTEMPTS: u32 = 3;
    const TIMEOUT: Duration = Duration::from_secs(5);
    const LEASE_DURATION: Duration = Duration::from_secs(10);

    fn topic() -> Self::Topic {
        Topic
    }

    fn retry_policy() -> RetryPolicy {
        RetryPolicy::fixed(1).expect("activity retry")
    }
}

impl ActivityHandler for ScheduledActivity {
    type Context = Context;
    type Output = ();

    async fn execute(&self, context: ActivityContext<'_, Context>) -> Result<(), ActivityError> {
        context.application().reporters.lock().unwrap().push((
            context.activity_id().expect("activity id"),
            context
                .progress_reporter()
                .expect("activity reporter")
                .clone(),
        ));
        Ok(())
    }
}

#[tokio::test]
async fn mysql_resets_back_off_and_recover_after_a_lost_schedule_commit_reply() {
    let Some(pool) = support::fresh_pool().await else {
        return;
    };
    let url = support::durable_database_url().expect("test database URL");
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("proxy listener");
    let proxy_url = proxy_url(&url, listener.local_addr().expect("proxy address"));
    let upstream = upstream_address(&url);
    let lost_reply = Arc::new(AtomicBool::new(false));
    let proxy = tokio::spawn(serve(listener, upstream, lost_reply.clone()));

    let mut schedules = ScheduleRegistry::new();
    schedules.register::<Schedule>().expect("schedule");
    let now = support::db_now(&pool).await;
    schedules
        .reconcile_state(
            Schedule::KEY,
            &pool,
            DbMillis::from_database_millis(now - 1_000),
        )
        .await
        .expect("due schedule");

    let context = Arc::new(Context::default());
    let logs = CapturedLogs::default();
    let _logging = logs.install();
    let handle = DurableRuntime::new(
        pool_for(proxy_url).await,
        context.clone(),
        Arc::new(
            durable_workflows::register_durable_workflows!(Context; ScheduledWorkflow).unwrap(),
        ),
        Arc::new(
            durable_workflows::register_durable_activities!(Context; ScheduledActivity).unwrap(),
        ),
        Arc::new(durable_workflows::register_durable_topics!(Topic).unwrap()),
        "schedule-reset",
        config().with_schedule_poll_interval(Duration::from_millis(20)),
    )
    .expect("runtime definition")
    .with_schedules(Arc::new(schedules))
    .spawn()
    .await
    .expect("runtime starts");

    let completion = handle.completion_token();
    let mut connection = pool.get().await.expect("direct database connection");
    let runs = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            assert!(!completion.is_cancelled(), "{:?}", logs.lines(TASK_STOPPED));
            let runs = durable_schedule_run::table
                .inner_join(
                    durable_workflow::table
                        .on(durable_schedule_run::workflow_id.eq(durable_workflow::id.nullable())),
                )
                .filter(durable_schedule_run::schedule_key.eq(Schedule::KEY))
                .order(durable_schedule_run::scheduled_for)
                .limit(2)
                .select((
                    durable_schedule_run::scheduled_for,
                    durable_workflow::id,
                    durable_workflow::status,
                ))
                .load::<(DbMillis, WorkflowId, String)>(&mut connection)
                .await
                .expect("completed schedule runs");
            // Check the first slot even if later slots have already finished.
            if runs.len() == 2 && runs.iter().all(|(_, _, status)| status == "succeeded") {
                break runs;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("two completed schedule slots");
    assert!(
        lost_reply.as_ref().load(Ordering::Relaxed),
        "did not intercept COMMIT"
    );
    assert_eq!(Some(&runs[0].1), context.first_workflow.get());

    let shutdown = handle
        .shutdown(Duration::from_secs(5))
        .await
        .expect_err("reset errors are reported at shutdown");
    proxy.abort();
    assert_eq!(shutdown.errors.len(), QUERY_RESETS + 1);
    let stops = logs.lines(TASK_STOPPED);
    assert_eq!(stops.len(), QUERY_RESETS + 1, "{stops:#?}");
    for (line, delay) in stops.iter().zip([10, 20, 40, 80, 80]) {
        assert!(line.contains("task=schedule:reset_schedule "), "{line}");
        assert!(
            line.contains("failure_kind=\"transient_unavailable\""),
            "{line}"
        );
        assert!(line.contains(&format!("restart_in_ms={delay} ")), "{line}");
        assert!(line.contains(RESET), "{line}");
    }

    let reporters = std::mem::take(&mut *context.reporters.lock().unwrap());
    for (slot, workflow_id, _) in runs {
        let occurrences = durable_schedule_run::table
            .filter(durable_schedule_run::schedule_key.eq(Schedule::KEY))
            .filter(durable_schedule_run::scheduled_for.eq(slot))
            .count()
            .get_result::<i64>(&mut connection)
            .await
            .expect("occurrence count");
        assert_eq!(occurrences, 1);
        let activities = durable_activity::table
            .filter(durable_activity::workflow_id.eq(workflow_id))
            .select((durable_activity::id, durable_activity::lease_token))
            .load::<(ActivityId, Option<String>)>(&mut connection)
            .await
            .expect("activities");
        let [(activity_id, None)] = activities.as_slice() else {
            panic!("expected one activity with a cleared lease: {activities:?}");
        };
        let attempts = durable_activity_attempt::table
            .filter(durable_activity_attempt::activity_id.eq(*activity_id))
            .select((
                durable_activity_attempt::attempt_number,
                durable_activity_attempt::outcome,
            ))
            .load::<(i32, Option<String>)>(&mut connection)
            .await
            .expect("activity attempts");
        assert_eq!(attempts, [(1, Some("succeeded".to_owned()))]);
        let mut executions = reporters.iter().filter(|(id, _)| id == activity_id);
        let (_, reporter) = executions.next().expect("activity executed");
        assert!(executions.next().is_none(), "activity executed twice");
        assert!(matches!(
            reporter
                .report(ProgressEvent::new("probe", "stale attempt"))
                .await,
            Err(DurableError::FencedWrite)
        ));
    }
    support::drop_durable_tables(&mut connection).await;
}

async fn serve(listener: TcpListener, upstream: String, lost_reply: Arc<AtomicBool>) {
    while let Ok((client, _)) = listener.accept().await {
        let upstream = upstream.clone();
        let lost_reply = lost_reply.clone();
        tokio::spawn(async move {
            let server = TcpStream::connect(upstream).await?;
            relay(client, server, &lost_reply).await
        });
    }
}

/// The test URL uses the default uncompressed MySQL protocol over loopback.
/// Replace the successful COMMIT reply of the first transaction that starts
/// a schedule run, after MySQL has actually committed it.
async fn relay(client: TcpStream, server: TcpStream, lost_reply: &AtomicBool) -> io::Result<()> {
    client.set_nodelay(true)?;
    server.set_nodelay(true)?;
    let (mut client_read, mut client_write) = client.into_split();
    let (mut server_read, mut server_write) = server.into_split();
    let intercept_reply = AtomicBool::new(false);
    let requests = async {
        let mut starts_schedule_run = false;
        loop {
            let (sequence, payload) = read_packet(&mut client_read).await?;
            if sequence == 0 {
                // COM_STMT_PREPARE for the schedule run's final update. Its
                // first preparation follows the successful occurrence callback.
                if payload.starts_with(b"\x16UPDATE `durable_schedule_run`") {
                    starts_schedule_run = true;
                } else if payload == b"\x03COMMIT" || payload == b"\x03ROLLBACK" {
                    intercept_reply.store(
                        starts_schedule_run && payload == b"\x03COMMIT",
                        Ordering::Relaxed,
                    );
                    starts_schedule_run = false;
                }
            }
            write_packet(&mut server_write, sequence, &payload).await?;
        }
    };
    let replies = async {
        loop {
            let (sequence, payload) = read_packet(&mut server_read).await?;
            if intercept_reply.swap(false, Ordering::Relaxed)
                && payload.starts_with(&[0x00])
                && !lost_reply.swap(true, Ordering::Relaxed)
            {
                // MySQL ERR packet, generic server error 1105 and HY000.
                let mut error = b"\xff\x51\x04#HY000".to_vec();
                error.extend_from_slice(RESET.as_bytes());
                write_packet(&mut client_write, sequence, &error).await?;
            } else {
                write_packet(&mut client_write, sequence, &payload).await?;
            }
        }
    };
    tokio::select! {
        result = requests => result,
        result = replies => result,
    }
}

async fn read_packet(stream: &mut (impl AsyncRead + Unpin)) -> io::Result<(u8, Vec<u8>)> {
    let mut header = [0; 4];
    stream.read_exact(&mut header).await?;
    let [lo, mid, hi, sequence] = header;
    let len = u32::from_le_bytes([lo, mid, hi, 0]) as usize;
    let mut payload = vec![0; len];
    stream.read_exact(&mut payload).await?;
    Ok((sequence, payload))
}

async fn write_packet(
    stream: &mut (impl AsyncWrite + Unpin),
    sequence: u8,
    payload: &[u8],
) -> io::Result<()> {
    let [lo, mid, hi, _] = (payload.len() as u32).to_le_bytes();
    let mut packet = Vec::with_capacity(4 + payload.len());
    packet.extend_from_slice(&[lo, mid, hi, sequence]);
    packet.extend_from_slice(payload);
    stream.write_all(&packet).await
}
