// Synthetic snapshots are not protocol traces. See docs/RUNTIME_COST.md.
use super::*;
use diesel::connection::InstrumentationEvent;
use diesel_async::{AsyncConnection, SimpleAsyncConnection};
use durable_workflows::{
    observability::HealthScanner, ActivityRegistry, ActivityWorker, ApprovalExpiryMaterializer,
    DurableConnection, DurablePool, DurableSchedule, MisfirePolicy, OverlapPolicy, ScheduleHandler,
    ScheduleMaterializer, ScheduleRegistry, ScheduleRunId, TimerMaterializer, TopicRegistry,
    WorkflowCoordinator, WorkflowId, WorkflowRegistry,
};
use std::{collections::HashMap, sync::atomic::AtomicUsize, time::Instant};

// MySQL sets the isolation level in a separate statement per transaction.
const SET_ISOLATION: usize = cfg!(feature = "mysql") as usize;

struct Queue;

impl DurableSchedule for Queue {
    const KEY: &'static str = "queue";
    const VERSION: i32 = 1;
    const CRON: &'static str = "0 * * * * *";
    const TIMEZONE: &'static str = "UTC";
    const MISFIRE: MisfirePolicy = MisfirePolicy::Skip;
    const OVERLAP: OverlapPolicy = OverlapPolicy::QueueOne;
    const MISFIRE_GRACE: Duration = Duration::from_secs(10);
}

impl ScheduleHandler for Queue {
    type Context = ();
    async fn start_occurrence(
        _: &(),
        _: &mut DurableConnection,
        _: ScheduleRunId,
        _: i64,
    ) -> Result<WorkflowId, DurableError> {
        panic!("idle poll started an occurrence")
    }
}

// Generate bounded chunks on the server. The fresh database has no other writers.
// No client-side vector grows with the history size.
async fn seed(conn: &mut DurableConnection, rows: usize) {
    const CHUNK: usize = 10_000;
    conn.batch_execute(
        "CREATE TEMPORARY TABLE digit (n INT PRIMARY KEY);
        INSERT INTO digit VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9);",
    )
    .await
    .unwrap();
    // MySQL cannot reference the same temporary table twice in one query.
    for name in ["tens", "hundreds", "thousands"] {
        conn.batch_execute(&format!(
            "CREATE TEMPORARY TABLE {name} AS SELECT * FROM digit"
        ))
        .await
        .unwrap();
    }
    conn.batch_execute(
        "CREATE TEMPORARY TABLE offsets_ AS
        SELECT d.n + 10*t.n + 100*h.n + 1000*k.n AS n
        FROM digit d CROSS JOIN tens t CROSS JOIN hundreds h CROSS JOIN thousands k",
    )
    .await
    .unwrap();
    #[cfg(feature = "mysql")]
    let local = "DATE_FORMAT(DATE_ADD('2000-01-01', INTERVAL n MINUTE), '%Y-%m-%dT%H:%i:%s')";
    #[cfg(feature = "postgres")]
    let local =
        "to_char(timestamp '2000-01-01' + n * interval '1 minute', 'YYYY-MM-DD\"T\"HH24:MI:SS')";
    for start in (0..rows).step_by(CHUNK) {
        let size = CHUNK.min(rows - start);
        let source = format!("(SELECT n + {start} AS n FROM offsets_ WHERE n < {size}) seq");
        for sql in [
            format!("INSERT INTO durable_workflow
                (id,kind,version,input_json,state_json,status,available_at,max_activation_attempts,created_at,updated_at,completed_at)
                SELECT n+1,'activity_host',1,'null','null','succeeded',0,3,0,1,1 FROM {source}"),
            format!("INSERT INTO durable_activity
                (workflow_id,command_sequence,kind,version,topic,payload_json,status,available_at,max_attempts,
                 timeout_millis,lease_duration_millis,retry_policy_json,created_at,updated_at,completed_at)
                SELECT n+1,1,'test_activity',1,'external','{{}}','succeeded',0,3,5000,10000,'{{}}',0,1,1 FROM {source}"),
            format!("INSERT INTO durable_schedule_run
                (schedule_key,local_occurrence,scheduled_for,materialized_at,status,created_at)
                SELECT 'queue',{local},946684800000+60000.0*n,946684800000+60000.0*n,'skipped',946684800000+60000.0*n FROM {source}"),
        ] {
            assert_eq!(diesel::sql_query(sql).execute(conn).await.unwrap(), size);
        }
    }
}

struct Meter {
    pool: DurablePool,
    queries: Arc<AtomicUsize>,
}

impl Meter {
    async fn new(pool: DurablePool, size: usize) -> Self {
        let queries = Arc::new(AtomicUsize::new(0));
        let mut connections = Vec::new();
        for _ in 0..size {
            let mut c = pool.get().await.unwrap();
            let count = queries.clone();
            c.set_instrumentation(move |event: InstrumentationEvent<'_>| {
                if let InstrumentationEvent::StartQuery { .. } = event {
                    count.fetch_add(1, Ordering::Relaxed);
                }
            });
            connections.push(c);
        }
        drop(connections);
        Self { pool, queries }
    }

    fn begin(&self) -> (Instant, Duration) {
        self.queries.store(0, Ordering::Relaxed);
        (Instant::now(), self.pool.state().statistics.get_wait_time)
    }

    fn report(
        &self,
        op: &str,
        (start, wait): (Instant, Duration),
        mut samples: Vec<u128>,
        budget: usize,
    ) {
        let wall = start.elapsed();
        let stats = self.pool.state().statistics;
        let statements = AtomicUsize::load(&self.queries, Ordering::Relaxed);
        let n = samples.len();
        samples.sort_unstable();
        let percentile = |p: usize| samples[(p * n).div_ceil(100) - 1];
        eprintln!(
            "{}",
            serde_json::json!({
                "op":op,"calls":n,"statements":statements,"pool_wait_us":(stats.get_wait_time-wait).as_micros(),
                "p50_us":percentile(50),"p95_us":percentile(95),"p99_us":percentile(99),
                "calls_per_s":n as f64/wall.as_secs_f64()
            })
        );
        assert!(
            statements >= n && statements <= n * budget,
            "{op}: {statements} queries for {n} calls"
        );
        assert_eq!(
            stats.connections_created,
            self.pool.state().connections as u64
        );
    }
}

#[tokio::test]
async fn recurring_statement_budgets() {
    run(100, 3).await;
}

#[tokio::test]
#[ignore = "opt-in history and contention matrix"]
async fn history_matrix() {
    let rows = std::env::var("HISTORY_ROWS").unwrap().parse().unwrap();
    assert!(matches!(rows, 10_000 | 100_000 | 1_000_000 | 10_000_000));
    run(rows, 20).await;
}

async fn run(rows: usize, repeats: usize) {
    let Some(pool) = support::fresh_pool_with_max_size(2).await else {
        return;
    };
    let now = DbMillis::from_database_millis(1_767_225_600_000);
    let mut schedules = ScheduleRegistry::new();
    schedules.register::<Queue>().unwrap();
    schedules
        .reconcile_state(Queue::KEY, &pool, now)
        .await
        .unwrap();
    let schedule = ScheduleMaterializer::new(pool.clone(), Arc::new(()), Arc::new(schedules));
    let mut conn = pool.get().await.unwrap();
    seed(&mut conn, rows).await;
    // Explicit workflow IDs do not advance the Postgres identity sequence.
    #[cfg(feature = "postgres")]
    diesel::sql_query(format!(
        "SELECT setval(pg_get_serial_sequence('durable_workflow','id'),{rows})"
    ))
    .execute(&mut conn)
    .await
    .unwrap();
    #[cfg(feature = "postgres")]
    conn.batch_execute(
        "ANALYZE durable_activity; ANALYZE durable_workflow; ANALYZE durable_schedule_run",
    )
    .await
    .unwrap();
    #[cfg(feature = "mysql")]
    conn.batch_execute("ANALYZE TABLE durable_activity, durable_workflow, durable_schedule_run")
        .await
        .unwrap();
    drop(conn);
    let topics = Arc::new(durable_workflows::register_durable_topics!(Topics::External).unwrap());
    let activities = Arc::new(
        durable_workflows::register_durable_activities!(TestContext; TestActivity).unwrap(),
    );
    let health = HealthScanner::new(
        pool.clone(),
        Arc::new(WorkflowRegistry::new()),
        activities.clone(),
        topics.clone(),
        Default::default(),
    )
    .unwrap();
    let workflows =
        Arc::new(durable_workflows::register_durable_workflows!(() ; HostWorkflow).unwrap());
    let mut coordinator = WorkflowCoordinator::new(
        pool.clone(),
        Arc::new(()),
        workflows,
        Arc::new(ActivityRegistry::new()),
        "poll",
        Default::default(),
    )
    .unwrap();
    let timer = TimerMaterializer::new(pool.clone());
    let approval = ApprovalExpiryMaterializer::new(pool.clone());
    let meter = Meter::new(pool.clone(), 2).await;
    eprintln!(
        "backend={:?} history_per_table={rows}",
        durable_workflows::BACKEND
    );
    macro_rules! measure {
        ($name:literal, $budget:expr, $count:expr, $body:block) => {{
            let mut samples = Vec::new();
            let start = meter.begin();
            for _ in 0..$count {
                let tick = Instant::now();
                $body
                samples.push(tick.elapsed().as_micros());
            }
            meter.report($name, start, samples, $budget);
        }};
    }
    measure!(
        "health",
        if cfg!(feature = "mysql") { 12 } else { 10 },
        repeats,
        {
            assert!(health.scan_once(now).await.unwrap().alerts.is_empty());
        }
    );
    measure!("queue", 10 + 2 * SET_ISOLATION, repeats, {
        assert_eq!(
            schedule
                .materialize_schedule(Queue::KEY, now)
                .await
                .unwrap()
                .inspected,
            0
        );
    });
    measure!("workflow", 6 + SET_ISOLATION, repeats, {
        assert!(coordinator.claim_one().await.unwrap().is_none());
    });
    measure!("timer", 6 + SET_ISOLATION, repeats, {
        assert!(timer.materialize_next().await.unwrap().is_none());
    });
    measure!("approval", 4, repeats, {
        assert!(approval.expire_next().await.unwrap().is_none());
    });
    dispatch(&meter, activities.clone(), repeats, 0).await;

    let worker = worker(pool.clone(), Arc::new(TestContext::default()), "owner");
    let (_, id) = schedule_activity(&pool, "external", 3, 5000, 60000).await;
    let claim = worker.claim_one("external").await.unwrap().unwrap();
    assert_eq!(claim.activity_id(), id);
    measure!("heartbeat", 7 + SET_ISOLATION, repeats, {
        worker.heartbeat(&claim).await.unwrap();
    });
    dispatch(&meter, activities, repeats, 1).await;
    let mut conn = pool.get().await.unwrap();
    let expired = DbMillis::from_database_millis(support::expired_lease_at(&mut conn).await);
    diesel::update(durable_activity::table.find(id))
        .set(durable_activity::lease_expires_at.eq(Some(expired)))
        .execute(&mut conn)
        .await
        .unwrap();
    drop(conn);
    measure!("reconcile", 14 + SET_ISOLATION, 1, {
        assert!(worker.claim_one("external").await.unwrap().is_none());
    });
    assert!(matches!(
        worker.heartbeat(&claim).await,
        Err(DurableError::FencedWrite)
    ));
    let mut conn = pool.get().await.unwrap();
    let status = durable_activity::table
        .find(id)
        .select((durable_activity::status, durable_activity::attempt_count))
        .first::<(String, i32)>(&mut conn)
        .await
        .unwrap();
    assert_eq!(status, ("pending".into(), 1));
    support::drop_durable_tables(&mut conn).await;
}

#[derive(Clone, Copy)]
struct Topic(&'static str);
impl ActivityTopic for Topic {
    fn key(self) -> &'static str {
        self.0
    }
    fn max_concurrency(self) -> u32 {
        1
    }
}

async fn dispatch(
    meter: &Meter,
    activities: Arc<ActivityRegistry<TestContext>>,
    repeats: usize,
    occupied: usize,
) {
    let keys = [
        "external", "a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m", "n", "o",
    ];
    for count in [1, 4, 16] {
        let mut registry = TopicRegistry::new();
        let mut capacity = HashMap::new();
        for &key in &keys[..count] {
            registry.register(Topic(key)).unwrap();
            capacity.insert(key.to_string(), 1);
        }
        let registry = Arc::new(registry);
        for workers in [1, 4] {
            let mut clients = Vec::new();
            for id in 0..workers {
                let client = ActivityWorker::new(
                    meter.pool.clone(),
                    Arc::new(TestContext::default()),
                    activities.clone(),
                    registry.clone(),
                    format!("poll-{id}"),
                    Default::default(),
                )
                .unwrap();
                assert!(client
                    .claim_batch(count, &capacity)
                    .await
                    .unwrap()
                    .is_empty());
                clients.push(client);
            }
            let start = meter.begin();
            let mut tasks = tokio::task::JoinSet::new();
            for client in clients {
                let capacity = capacity.clone();
                tasks.spawn(async move {
                    let mut samples = Vec::new();
                    for _ in 0..repeats {
                        let tick = Instant::now();
                        assert!(client
                            .claim_batch(count, &capacity)
                            .await
                            .unwrap()
                            .is_empty());
                        samples.push(tick.elapsed().as_micros());
                    }
                    samples
                });
            }
            let mut samples = Vec::new();
            while let Some(result) = tasks.join_next().await {
                samples.extend(result.unwrap());
            }
            meter.report(
                &format!("dispatch-{count}t-{workers}w-{occupied}busy"),
                start,
                samples,
                5 + SET_ISOLATION + 3 * count - occupied,
            );
        }
    }
}
