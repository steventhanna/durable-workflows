mod support;

use durable_workflows::DbMillis;
use std::{
    io,
    sync::{Arc, Mutex},
    time::Duration,
};

use diesel::{ExpressionMethods, QueryDsl};
use diesel_async::RunQueryDsl;
use durable_workflows::{
    admin::{AdminControlService, Operator},
    observability::{
        emit_schedule_materialization_alert, lease_fingerprint, HealthAlert, HealthScanReport,
        HealthScanner, HealthScannerConfig,
    },
    persistence::NewActivityRow,
    schema::{durable_activity, durable_workflow},
    ActivityCommand, ActivityContext, ActivityError, ActivityHandler, ActivityRegistry,
    ActivityTopic, ActivityWorker, CoordinatorConfig, DurableActivity, DurableError,
    DurableRuntime, DurableStore, DurableWorkflow, MisfirePolicy, OverlapPolicy, RetryPolicy,
    RuntimeConfig, ScheduleDefinitionMetadata, StartOptions, TopicRegistry, WorkerConfig,
    WorkflowContext, WorkflowCoordinator, WorkflowError, WorkflowEvent, WorkflowHandler,
    WorkflowRegistry, WorkflowTransition,
};
use tracing_subscriber::fmt::{format::FmtSpan, MakeWriter};

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct SecretWorkflow {
    customer_secret: String,
}

impl DurableWorkflow for SecretWorkflow {
    const KIND: &'static str = "missing_observability_workflow";
    const VERSION: i32 = 7;
}

impl WorkflowHandler for SecretWorkflow {
    type Context = ();
    type State = String;
    type Approval = bool;
    type Output = String;

    fn initial_state(&self) -> Self::State {
        self.customer_secret.clone()
    }

    async fn step(
        &self,
        _context: WorkflowContext<'_, Self::Context>,
        state: Self::State,
        event: WorkflowEvent,
    ) -> Result<WorkflowTransition<Self::State, Self::Approval, Self::Output>, WorkflowError> {
        match (state.as_str(), event) {
            ("customer-secret-activation-failure", _) => Err(WorkflowError::new("fixture", state)),
            ("customer-secret-dead-letter", WorkflowEvent::Started) => {
                let activity = ActivityCommand::new(
                    &SecretActivity {
                        customer_secret: state.clone(),
                    },
                    Some("fixture-operation".to_string()),
                )
                .expect("activity command");
                Ok(WorkflowTransition::RunActivity { state, activity })
            }
            _ => Ok(WorkflowTransition::Complete { output: state }),
        }
    }
}

#[derive(Clone, Copy)]
enum ObservabilityTopic {
    External,
}

impl ActivityTopic for ObservabilityTopic {
    fn key(self) -> &'static str {
        "observability_external"
    }

    fn max_concurrency(self) -> u32 {
        1
    }
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct SecretActivity {
    customer_secret: String,
}

impl DurableActivity for SecretActivity {
    type Topic = ObservabilityTopic;

    const KIND: &'static str = "observability_activity";
    const VERSION: i32 = 4;
    const MAX_ATTEMPTS: u32 = 2;
    const TIMEOUT: Duration = Duration::from_secs(5);
    const LEASE_DURATION: Duration = Duration::from_secs(10);

    fn topic() -> Self::Topic {
        ObservabilityTopic::External
    }

    fn retry_policy() -> RetryPolicy {
        RetryPolicy::fixed(1).expect("retry policy")
    }
}

impl ActivityHandler for SecretActivity {
    type Context = ();
    type Output = ();

    async fn execute(
        &self,
        _context: ActivityContext<'_, Self::Context>,
    ) -> Result<Self::Output, ActivityError> {
        if self.customer_secret == "customer-secret-dead-letter" {
            return Err(ActivityError::permanent("fixture", &self.customer_secret));
        }
        Ok(())
    }
}

#[derive(Clone, Default)]
struct LogBuffer(Arc<Mutex<Vec<u8>>>);

struct LogWriter(Arc<Mutex<Vec<u8>>>);

impl<'a> MakeWriter<'a> for LogBuffer {
    type Writer = LogWriter;

    fn make_writer(&'a self) -> Self::Writer {
        LogWriter(self.0.clone())
    }
}

impl io::Write for LogWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().expect("log buffer").extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl LogBuffer {
    fn contents(&self) -> String {
        String::from_utf8(self.0.lock().expect("log buffer").clone()).expect("UTF-8 logs")
    }
}

#[tokio::test]
async fn health_scan_classifies_bounded_identifier_only_alerts_and_redacts_payloads() {
    let Some(pool) = support::fresh_pool().await else {
        return;
    };
    let store = DurableStore::new(pool.clone());
    let stale_workflow = store
        .start(
            &SecretWorkflow {
                customer_secret: "customer-secret-workflow".to_string(),
            },
            StartOptions::default(),
        )
        .await
        .expect("stale workflow")
        .workflow_id;
    let exhausted_workflow = store
        .start(
            &SecretWorkflow {
                customer_secret: "customer-secret-exhausted".to_string(),
            },
            StartOptions::default(),
        )
        .await
        .expect("exhausted workflow")
        .workflow_id;
    let now = support::db_now(&pool).await;
    let mut connection = pool.get().await.expect("connection");
    diesel::update(durable_workflow::table.find(stale_workflow))
        .set((
            durable_workflow::status.eq("running"),
            durable_workflow::lease_owner.eq(Some("worker-secret".to_string())),
            durable_workflow::lease_token
                .eq(Some("00000000-0000-0000-0000-000000000999".to_string())),
            durable_workflow::lease_expires_at
                .eq(Some(DbMillis::from_database_millis(now - 120_000))),
        ))
        .execute(&mut connection)
        .await
        .expect("stale workflow state");
    diesel::update(durable_workflow::table.find(exhausted_workflow))
        .set((
            durable_workflow::status.eq("failed"),
            durable_workflow::error_category.eq(Some("activation".to_string())),
            durable_workflow::error_message.eq(Some("customer-secret-error".to_string())),
            durable_workflow::completed_at.eq(Some(DbMillis::from_database_millis(now - 1))),
        ))
        .execute(&mut connection)
        .await
        .expect("exhausted workflow state");
    diesel::insert_into(durable_activity::table)
        .values([
            activity_row(stale_workflow, 1, "running", now - 120_000),
            activity_row(exhausted_workflow, 2, "dead_lettered", now - 1),
        ])
        .execute(&mut connection)
        .await
        .expect("activities");
    drop(connection);

    let scanner = HealthScanner::new(
        pool,
        Arc::new(WorkflowRegistry::<()>::new()),
        Arc::new(ActivityRegistry::<()>::new()),
        Arc::new(TopicRegistry::new()),
        HealthScannerConfig::default()
            .with_stale_after(Duration::from_secs(60))
            .with_max_alerts_per_kind(10),
    )
    .expect("scanner");
    let report = scanner
        .scan_once(DbMillis::from_database_millis(now))
        .await
        .expect("health scan");
    assert!(report.alerts.iter().any(|alert| matches!(
        alert,
        HealthAlert::MissingWorkflowDefinition { kind, version }
            if kind == SecretWorkflow::KIND && *version == SecretWorkflow::VERSION
    )));
    assert!(report.alerts.iter().any(|alert| matches!(
        alert,
        HealthAlert::ActivationExhausted { workflow_id, .. }
            if *workflow_id == exhausted_workflow
    )));
    assert!(report
        .alerts
        .iter()
        .any(|alert| matches!(alert, HealthAlert::ActivityDeadLettered { .. })));
    assert!(report.alerts.iter().any(|alert| matches!(
        alert,
        HealthAlert::StaleWorkflow { workflow_id, .. } if *workflow_id == stale_workflow
    )));
    assert!(report
        .alerts
        .iter()
        .any(|alert| matches!(alert, HealthAlert::StaleActivity { .. })));

    let buffer = LogBuffer::default();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .without_time()
        .with_target(false)
        .with_writer(buffer.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    report.emit();
    let logs = buffer.contents();
    assert!(logs.contains("durable workflow health alert"));
    assert!(logs.contains(&stale_workflow.to_string()));
    assert!(!logs.contains("activation_exhausted"));
    assert!(!logs.contains("activity_dead_lettered"));
    for prohibited in [
        "customer-secret-workflow",
        "customer-secret-exhausted",
        "customer-secret-activity",
        "customer-secret-provider-result",
        "customer-secret-error",
        "00000000-0000-0000-0000-000000000999",
        "worker-secret",
    ] {
        assert!(!logs.contains(prohibited), "logs exposed {prohibited}");
    }
}

#[tokio::test]
async fn health_scan_caps_after_resolving_replacements_and_includes_unregistered_topics() {
    let Some(pool) = support::fresh_pool().await else {
        return;
    };
    let workflow = DurableStore::new(pool.clone())
        .start(
            &SecretWorkflow {
                customer_secret: "health-scan-fixture".to_string(),
            },
            StartOptions::default(),
        )
        .await
        .expect("workflow")
        .workflow_id;
    let now = support::db_now(&pool).await;
    let mut connection = pool.get().await.expect("connection");
    let mut older_failure = activity_row(workflow, 2, "dead_lettered", now);
    older_failure.topic = "z-late-topic".to_string();
    let mut newer_failure = activity_row(workflow, 3, "dead_lettered", now);
    newer_failure.topic = "a-early-topic".to_string();
    let mut expired = activity_row(workflow, 4, "running", now - 60_000);
    expired.topic = "unregistered_health_topic".to_string();
    let mut fresh = activity_row(workflow, 5, "running", now - 59_999);
    fresh.topic = expired.topic.clone();
    let mut later_expired = activity_row(workflow, 6, "running", now - 60_000);
    later_expired.topic = newer_failure.topic.clone();
    let mut history = vec![
        activity_row(workflow, 1, "dead_lettered", now),
        older_failure,
        newer_failure,
        expired,
        fresh,
        later_expired,
    ];
    // Live leases fill the first MySQL topic batch without supplying stale
    // alerts themselves. The older alerts sort into the next batch.
    for sequence in 7..=70 {
        let mut live = activity_row(workflow, sequence, "running", now);
        live.topic = format!("live-topic-{sequence}");
        history.push(live);
    }
    diesel::insert_into(durable_activity::table)
        .values(&history)
        .execute(&mut connection)
        .await
        .expect("activity candidates and history");
    let ids = durable_activity::table
        .filter(durable_activity::workflow_id.eq(workflow))
        .order(durable_activity::command_sequence.asc())
        .select(durable_activity::id)
        .load::<durable_workflows::ActivityId>(&mut connection)
        .await
        .expect("candidate IDs");
    let mut recovered = activity_row(workflow, 1, "succeeded", now);
    recovered.replacement_number = 1;
    recovered.root_activity_id = Some(ids[0]);
    recovered.replaces_activity_id = Some(ids[0]);
    diesel::insert_into(durable_activity::table)
        .values(&recovered)
        .execute(&mut connection)
        .await
        .expect("first recovery");
    drop(connection);

    let scanner = HealthScanner::new(
        pool.clone(),
        Arc::new(WorkflowRegistry::<()>::new()),
        Arc::new(ActivityRegistry::<()>::new()),
        Arc::new(TopicRegistry::new()),
        HealthScannerConfig::default()
            .with_stale_after(Duration::from_secs(60))
            .with_max_alerts_per_kind(1),
    )
    .expect("scanner");
    let scan = async || {
        scanner
            .scan_once(DbMillis::from_database_millis(now))
            .await
            .expect("health scan")
            .alerts
            .into_iter()
            .filter_map(|alert| match alert {
                HealthAlert::ActivityDeadLettered { activity_id, .. }
                | HealthAlert::StaleActivity { activity_id, .. } => Some(activity_id),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(scan().await, [ids[1], ids[3]]);

    recovered.command_sequence = 2;
    recovered.root_activity_id = Some(ids[1]);
    recovered.replaces_activity_id = Some(ids[1]);
    let mut connection = pool.get().await.expect("connection");
    diesel::insert_into(durable_activity::table)
        .values(&recovered)
        .execute(&mut connection)
        .await
        .expect("second recovery");
    diesel::update(durable_activity::table.filter(durable_activity::id.eq_any([ids[3], ids[5]])))
        .set(durable_activity::lease_expires_at.eq(Some(DbMillis::from_database_millis(now))))
        .execute(&mut connection)
        .await
        .expect("lease renewal");
    drop(connection);
    assert_eq!(scan().await, [ids[2]]);
}

#[cfg(feature = "mysql")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_health_scan_keeps_topic_discovery_and_alerts_on_one_snapshot() {
    use diesel::connection::InstrumentationEvent;
    use diesel_async::AsyncConnection;
    use durable_workflows::persistence::ActivityStatus;

    let Some(pool) = support::fresh_pool_with_max_size(2).await else {
        return;
    };
    let workflow = DurableStore::new(pool.clone())
        .start(
            &SecretWorkflow {
                customer_secret: "health-snapshot-fixture".to_string(),
            },
            StartOptions::default(),
        )
        .await
        .expect("workflow")
        .workflow_id;
    let now = support::db_now(&pool).await;
    let captured_at = DbMillis::from_database_millis(now);
    let mut older = activity_row(workflow, 1, "pending", now);
    older.topic = "older-topic".to_string();
    let mut newer = activity_row(workflow, 2, "pending", now);
    newer.topic = "discovered-topic".to_string();
    let mut lease = activity_row(workflow, 3, "running", now);
    lease.topic = newer.topic.clone();

    let mut writer = pool.get().await.expect("writer");
    diesel::insert_into(durable_activity::table)
        .values([older, newer, lease])
        .execute(&mut writer)
        .await
        .expect("fixture activities");
    let ids = durable_activity::table
        .filter(durable_activity::workflow_id.eq(workflow))
        .order(durable_activity::command_sequence.asc())
        .select(durable_activity::id)
        .load::<durable_workflows::ActivityId>(&mut writer)
        .await
        .expect("activity IDs");

    let (arrived, arrival) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let mut arrived = Some(arrived);
    // The writer holds the other pool connection while the scan runs.
    let mut reader = pool.get().await.expect("reader");
    reader.set_instrumentation(move |event: InstrumentationEvent<'_>| {
        if let InstrumentationEvent::FinishQuery {
            query, error: None, ..
        } = event
        {
            let query = query.to_string().replace('`', "");
            if query.starts_with("SELECT DISTINCT durable_activity.topic FROM durable_activity")
                && query.contains(" OR ")
            {
                let Some(arrived) = arrived.take() else {
                    return;
                };
                arrived.send(()).expect("test awaits discovery");
                tokio::task::block_in_place(|| {
                    released
                        .recv_timeout(Duration::from_secs(10))
                        .expect("test releases the scan");
                });
            }
        }
    });
    drop(reader);

    let scanner = HealthScanner::new(
        pool.clone(),
        Arc::new(WorkflowRegistry::<()>::new()),
        Arc::new(ActivityRegistry::<()>::new()),
        Arc::new(TopicRegistry::new()),
        HealthScannerConfig::default().with_max_alerts_per_kind(1),
    )
    .expect("scanner");
    let running_scan = tokio::spawn(async move {
        let report = scanner.scan_once(captured_at).await.expect("first scan");
        (scanner, report)
    });
    tokio::time::timeout(Duration::from_secs(5), arrival)
        .await
        .expect("discovery completes")
        .expect("discovery reaches the test");
    for id in [ids[0], ids[1]] {
        diesel::update(durable_activity::table.find(id))
            .set((
                durable_activity::status.eq(ActivityStatus::DeadLettered),
                durable_activity::completed_at.eq(Some(captured_at)),
            ))
            .execute(&mut writer)
            .await
            .expect("concurrent terminal fixture update");
    }
    release.send(()).expect("scan resumes");
    let (scanner, report) = running_scan.await.expect("scan joins");
    let dead_letters = |report: HealthScanReport| {
        report
            .alerts
            .into_iter()
            .filter_map(|alert| match alert {
                HealthAlert::ActivityDeadLettered { activity_id, .. } => Some(activity_id),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    assert!(dead_letters(report).is_empty());
    assert_eq!(
        dead_letters(scanner.scan_once(captured_at).await.expect("next scan")),
        [ids[0]]
    );
    let mut replacement = activity_row(workflow, 1, "succeeded", now);
    replacement.replacement_number = 1;
    replacement.replaces_activity_id = Some(ids[0]);
    replacement.root_activity_id = Some(ids[0]);
    diesel::insert_into(durable_activity::table)
        .values(&replacement)
        .execute(&mut writer)
        .await
        .expect("recover older failure");
    assert_eq!(
        dead_letters(scanner.scan_once(captured_at).await.expect("recovery scan")),
        [ids[1]]
    );
}

#[tokio::test]
async fn terminal_failures_log_at_commit_and_recoveries_identify_the_replacements() {
    let Some(pool) = support::fresh_pool().await else {
        return;
    };
    let store = DurableStore::new(pool.clone());
    let mut workflows = WorkflowRegistry::new();
    workflows
        .register::<SecretWorkflow>()
        .expect("workflow definition");
    let workflows = Arc::new(workflows);
    let activities = Arc::new(
        durable_workflows::register_durable_activities!(() ; SecretActivity).expect("activities"),
    );
    let topics = Arc::new(
        durable_workflows::register_durable_topics!(ObservabilityTopic::External).expect("topics"),
    );
    let mut coordinator = WorkflowCoordinator::new(
        pool.clone(),
        Arc::new(()),
        workflows.clone(),
        activities.clone(),
        "terminal-coordinator",
        CoordinatorConfig::default().with_max_activation_attempts(1),
    )
    .expect("coordinator");
    let worker = ActivityWorker::new(
        pool.clone(),
        Arc::new(()),
        activities.clone(),
        topics.clone(),
        "terminal-worker",
        WorkerConfig::default(),
    )
    .expect("worker");

    let buffer = LogBuffer::default();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .without_time()
        .with_target(false)
        .with_writer(buffer.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let failed_id = store
        .start(
            &SecretWorkflow {
                customer_secret: "customer-secret-activation-failure".to_string(),
            },
            StartOptions::default(),
        )
        .await
        .expect("activation fixture starts")
        .workflow_id;
    coordinator
        .activate_one()
        .await
        .expect("activation fails terminally");
    let blocked_id = store
        .start(
            &SecretWorkflow {
                customer_secret: "customer-secret-dead-letter".to_string(),
            },
            StartOptions::default(),
        )
        .await
        .expect("activity fixture starts")
        .workflow_id;
    coordinator
        .activate_one()
        .await
        .expect("activation schedules activity");
    let topic = ObservabilityTopic::External.key();
    let dead_id = worker
        .run_one(topic)
        .await
        .expect("activity fails terminally")
        .expect("claimed");

    for _ in 0..2 {
        // Independent scanners have no shared process cache.
        let scanner = HealthScanner::new(
            pool.clone(),
            workflows.clone(),
            activities.clone(),
            topics.clone(),
            HealthScannerConfig::default(),
        )
        .expect("scanner");
        let report = scanner
            .scan_once(DbMillis::from_database_millis(support::db_now(&pool).await))
            .await
            .expect("health scan");
        assert!(report.alerts.iter().any(|alert| matches!(alert,
            HealthAlert::ActivationExhausted { workflow_id, .. } if *workflow_id == failed_id
        )));
        assert!(report.alerts.iter().any(|alert| matches!(alert,
            HealthAlert::ActivityDeadLettered { activity_id, .. } if *activity_id == dead_id
        )));
        report.emit();
    }

    let (scans, mut reports) = tokio::sync::mpsc::unbounded_channel();
    let runtime = DurableRuntime::new(
        pool.clone(),
        Arc::new(()),
        workflows.clone(),
        activities.clone(),
        topics.clone(),
        "terminal-observability-runtime",
        RuntimeConfig::default().with_health_scan_interval(Duration::from_millis(50)),
    )
    .expect("runtime")
    .with_health_alert_sink(Arc::new(move |report: &HealthScanReport| {
        scans.send(report.clone()).expect("health receiver is live");
    }))
    .spawn()
    .await
    .expect("runtime starts with outstanding terminal work");
    for _ in 0..2 {
        let report = tokio::time::timeout(Duration::from_secs(5), reports.recv())
            .await
            .expect("health scan remains live")
            .expect("health sink remains live");
        assert!(report.alerts.iter().any(|alert| matches!(alert,
            HealthAlert::ActivityDeadLettered { activity_id, .. } if *activity_id == dead_id
        )));
    }
    runtime
        .shutdown(Duration::from_secs(5))
        .await
        .expect("runtime stops");

    let admin = AdminControlService::new(pool.clone(), workflows.clone(), activities.clone());
    let operator = Operator::new("fixture", "verify recovery").expect("operator");
    let recovery_input = r#"{"customer_secret":"customer-secret-recovered"}"#;
    let restarted = admin
        .correct_and_restart_workflow(failed_id, recovery_input, &operator)
        .await
        .expect("restart")
        .workflow_id;
    let replacement = admin
        .correct_and_retry_activity(dead_id, recovery_input, &operator)
        .await
        .expect("replace")
        .activity_id;
    assert!(!buffer.contents().contains("succeeded"));
    coordinator.activate_one().await.expect("restart succeeds");
    assert_eq!(
        worker.run_one(topic).await.expect("replacement succeeds"),
        Some(replacement)
    );

    let scanner = HealthScanner::new(
        pool.clone(),
        workflows,
        activities,
        topics,
        HealthScannerConfig::default(),
    )
    .expect("scanner");
    let report = scanner
        .scan_once(DbMillis::from_database_millis(support::db_now(&pool).await))
        .await
        .expect("health scan after recovery");
    assert!(!report.alerts.iter().any(|alert| matches!(alert,
        HealthAlert::ActivityDeadLettered { activity_id, .. } if *activity_id == dead_id
    )));
    report.emit();

    let logs = buffer.contents();
    let activation: Vec<_> = logs
        .lines()
        .filter(|line| line.contains("activation_exhausted"))
        .collect();
    assert_eq!(activation.len(), 1);
    assert!(activation[0].contains(&format!("workflow_id={failed_id}")));
    let activity: Vec<_> = logs
        .lines()
        .filter(|line| line.contains("activity_dead_lettered"))
        .collect();
    assert_eq!(activity.len(), 1);
    assert!(activity[0].contains(&format!("activity_id={dead_id}")));
    assert!(activity[0].contains(&format!("workflow_id={blocked_id}")));
    let workflow_recovery = logs
        .lines()
        .find(|line| line.contains("durable workflow restart succeeded"))
        .expect("workflow recovery log");
    assert!(workflow_recovery.contains(&format!("workflow_id={restarted}")));
    assert!(workflow_recovery.contains(&format!("previous_workflow_id={failed_id}")));
    let activity_recovery = logs
        .lines()
        .find(|line| line.contains("durable activity replacement succeeded"))
        .expect("activity recovery log");
    assert!(activity_recovery.contains(&format!("activity_id={replacement}")));
    assert!(activity_recovery.contains(&format!("replaced_activity_id={dead_id}")));
    assert!(!logs.contains("customer-secret"));
}

#[test]
fn lease_fingerprint_is_stable_bounded_and_does_not_expose_the_token() {
    let token = "00000000-0000-0000-0000-000000000999";
    let first = lease_fingerprint(token);
    assert_eq!(first, lease_fingerprint(token));
    assert_eq!(first.len(), 16);
    assert!(!first.is_empty());
    assert!(!token.contains(&first));
    assert!(!first.contains(token));
}

#[test]
fn schedule_alerts_classify_failures_without_logging_error_details() {
    let definition = ScheduleDefinitionMetadata {
        key: "safe_schedule_key".to_string(),
        version: 3,
        fingerprint: "fingerprint".to_string(),
        cron: "* * * * * *".to_string(),
        timezone: "UTC".to_string(),
        misfire: MisfirePolicy::RunLatest,
        overlap: OverlapPolicy::Allow,
        misfire_grace_millis: 1_000,
    };
    let errors = [
        DurableError::Conflict("customer-secret-drift".to_string()),
        DurableError::InvalidState(
            "schedule exceeds the per-tick occurrence scan bound: customer-secret-backlog"
                .to_string(),
        ),
        DurableError::InvalidState("customer-secret-failure".to_string()),
    ];
    let buffer = LogBuffer::default();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .without_time()
        .with_target(false)
        .with_writer(buffer.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    for error in &errors {
        emit_schedule_materialization_alert(
            &definition,
            error,
            DbMillis::from_database_millis(123),
        );
    }
    let logs = buffer.contents();
    for expected in [
        "schedule_definition_drift",
        "schedule_backlog_bound_exhausted",
        "schedule_materialization_failed",
        "safe_schedule_key",
    ] {
        assert!(logs.contains(expected));
    }
    assert!(!logs.contains("customer-secret"));
    assert!(!logs.contains("fingerprint"));
}

#[tokio::test]
async fn activation_span_has_safe_correlation_fields_without_token_or_payload() {
    let Some(pool) = support::fresh_pool().await else {
        return;
    };
    let workflow_id = DurableStore::new(pool.clone())
        .start(
            &SecretWorkflow {
                customer_secret: "customer-secret-span".to_string(),
            },
            StartOptions::default(),
        )
        .await
        .expect("workflow")
        .workflow_id;
    let mut workflows = WorkflowRegistry::new();
    workflows
        .register::<SecretWorkflow>()
        .expect("workflow definition");
    let mut coordinator = WorkflowCoordinator::new(
        pool,
        Arc::new(()),
        Arc::new(workflows),
        Arc::new(durable_workflows::ActivityRegistry::new()),
        "coordinator-safe",
        CoordinatorConfig::default(),
    )
    .expect("coordinator");
    let claim = coordinator
        .claim_one()
        .await
        .expect("claim")
        .expect("workflow claim");
    let raw_token = claim.lease_token().to_string();
    let fingerprint = lease_fingerprint(&raw_token);
    let buffer = LogBuffer::default();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .without_time()
        .with_target(false)
        .with_span_events(FmtSpan::NEW | FmtSpan::CLOSE)
        .with_writer(buffer.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    claim.activate().await.expect("activation");
    let logs = buffer.contents();
    assert!(logs.contains("durable.workflow.activation"));
    assert!(logs.contains(&workflow_id.to_string()));
    assert!(logs.contains(SecretWorkflow::KIND));
    assert!(logs.contains(&fingerprint));
    assert!(!logs.contains(&raw_token));
    assert!(!logs.contains("customer-secret-span"));
}

#[tokio::test]
async fn activity_span_has_safe_correlation_fields_without_token_or_payload() {
    let Some(pool) = support::fresh_pool().await else {
        return;
    };
    let workflow_id = DurableStore::new(pool.clone())
        .start(
            &SecretWorkflow {
                customer_secret: "customer-secret-host".to_string(),
            },
            StartOptions::default(),
        )
        .await
        .expect("workflow")
        .workflow_id;
    let now = support::db_now(&pool).await;
    let mut row = activity_row(workflow_id, 1, "pending", now);
    row.kind = SecretActivity::KIND.to_string();
    row.version = SecretActivity::VERSION;
    row.topic = ObservabilityTopic::External.key().to_string();
    row.payload_json = serde_json::to_string(&SecretActivity {
        customer_secret: "customer-secret-activity-span".to_string(),
    })
    .expect("activity JSON");
    row.max_attempts = 2;
    row.attempt_count = 0;
    row.timeout_millis = 5_000;
    row.lease_duration_millis = 10_000;
    row.lease_owner = None;
    row.lease_token = None;
    row.lease_expires_at = None;
    row.completed_at = None;
    let mut connection = pool.get().await.expect("connection");
    diesel::insert_into(durable_activity::table)
        .values(row)
        .execute(&mut connection)
        .await
        .expect("activity");
    let activity_id = durable_activity::table
        .select(durable_activity::id)
        .order(durable_activity::id.desc())
        .first::<durable_workflows::ActivityId>(&mut connection)
        .await
        .expect("activity ID");
    diesel::update(durable_workflow::table.find(workflow_id))
        .set((
            durable_workflow::status.eq("waiting_activity"),
            durable_workflow::wait_kind.eq(Some("activity".to_string())),
            durable_workflow::wait_reference_id.eq(Some(activity_id.get())),
            durable_workflow::command_sequence.eq(1),
            durable_workflow::delivered_event_sequence.eq(1),
        ))
        .execute(&mut connection)
        .await
        .expect("workflow wait");
    drop(connection);

    let activities = durable_workflows::register_durable_activities!(() ; SecretActivity)
        .expect("activity registry");
    let topics = durable_workflows::register_durable_topics!(ObservabilityTopic::External)
        .expect("topic registry");
    let worker = ActivityWorker::new(
        pool,
        Arc::new(()),
        Arc::new(activities),
        Arc::new(topics),
        "observability-worker",
        WorkerConfig::default(),
    )
    .expect("worker");
    let buffer = LogBuffer::default();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .without_time()
        .with_target(false)
        .with_span_events(FmtSpan::NEW | FmtSpan::CLOSE)
        .with_writer(buffer.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    assert_eq!(
        worker
            .run_one(ObservabilityTopic::External.key())
            .await
            .expect("activity execution")
            .expect("activity claim"),
        activity_id
    );
    let logs = buffer.contents();
    assert!(logs.contains("durable.activity.attempt"));
    assert!(logs.contains(&workflow_id.to_string()));
    assert!(logs.contains(&activity_id.to_string()));
    assert!(logs.contains(SecretActivity::KIND));
    assert!(logs.contains(ObservabilityTopic::External.key()));
    assert!(logs.contains("schedule_run_id="));
    assert!(logs.contains("lease_fingerprint="));
    assert!(!logs.contains("lease_token="));
    assert!(!logs.contains("customer-secret-activity-span"));
    assert!(!logs.contains("customer-secret-host"));
}

fn activity_row(
    workflow_id: durable_workflows::WorkflowId,
    command_sequence: i32,
    status: &str,
    lease_expires_at: i64,
) -> NewActivityRow {
    NewActivityRow {
        workflow_id,
        command_sequence,
        replacement_number: 0,
        kind: "missing_observability_activity".to_string(),
        version: 3,
        topic: "missing_observability_topic".to_string(),
        payload_json: r#"{"customer":"customer-secret-activity"}"#.to_string(),
        status: durable_workflows::persistence::ActivityStatus::try_from(status)
            .expect("valid fixture status"),
        available_at: DbMillis::from_database_millis(0),
        max_attempts: 1,
        attempt_count: 1,
        timeout_millis: 1_000,
        lease_duration_millis: 2_000,
        retry_policy_json: serde_json::to_string(&RetryPolicy::fixed(1).expect("retry policy"))
            .expect("retry JSON"),
        operation_key: Some(format!("operation-{command_sequence}")),
        provider_result_json: (status == "dead_lettered")
            .then(|| r#"{"secret":"customer-secret-provider-result"}"#.to_string()),
        last_error_category: (status == "dead_lettered").then(|| "provider".to_string()),
        last_error_message: (status == "dead_lettered")
            .then(|| "customer-secret-error".to_string()),
        lease_owner: (status == "running").then(|| "worker-secret".to_string()),
        lease_token: (status == "running")
            .then(|| "00000000-0000-0000-0000-000000000998".to_string()),
        lease_expires_at: (status == "running")
            .then_some(lease_expires_at)
            .map(DbMillis::from_database_millis),
        root_activity_id: None,
        replaces_activity_id: None,
        created_at: DbMillis::from_database_millis(1),
        updated_at: DbMillis::from_database_millis(1),
        completed_at: (status == "dead_lettered")
            .then_some(lease_expires_at)
            .map(DbMillis::from_database_millis),
    }
}
