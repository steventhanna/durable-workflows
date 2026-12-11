mod support;

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use durable_workflows::{
    ActivityCommand, ActivityContext, ActivityError, ActivityHandler, ActivityTopic,
    DurableActivity, DurableRuntime, DurableStore, DurableWorkflow, RetryPolicy, RuntimeConfig,
    StartOptions, WorkflowContext, WorkflowError, WorkflowEvent, WorkflowHandler,
    WorkflowTransition,
};
use tokio::time::Instant;

#[derive(Clone, Copy)]
struct WakeTopic;

impl ActivityTopic for WakeTopic {
    fn key(self) -> &'static str {
        "dispatcher_wake"
    }

    fn max_concurrency(self) -> u32 {
        1
    }
}

#[derive(Default)]
struct WakeContext {
    executed_at: Mutex<Option<Instant>>,
    executed: tokio::sync::Notify,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct WakeActivity;

impl DurableActivity for WakeActivity {
    type Topic = WakeTopic;

    const KIND: &'static str = "dispatcher_wake_activity";
    const VERSION: i32 = 1;
    const MAX_ATTEMPTS: u32 = 1;
    const TIMEOUT: Duration = Duration::from_secs(5);
    const LEASE_DURATION: Duration = Duration::from_secs(6);

    fn topic() -> Self::Topic {
        WakeTopic
    }

    fn retry_policy() -> RetryPolicy {
        RetryPolicy::fixed(1).expect("test retry policy is valid")
    }
}

impl ActivityHandler for WakeActivity {
    type Context = WakeContext;
    type Output = ();

    async fn execute(
        &self,
        context: ActivityContext<'_, Self::Context>,
    ) -> Result<Self::Output, ActivityError> {
        let application = context.application();
        *application.executed_at.lock().expect("executed_at mutex") = Some(Instant::now());
        application.executed.notify_one();
        Ok(())
    }
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct WakeWorkflow;

impl DurableWorkflow for WakeWorkflow {
    const KIND: &'static str = "dispatcher_wake_workflow";
    const VERSION: i32 = 1;
}

impl WorkflowHandler for WakeWorkflow {
    type Context = WakeContext;
    type State = ();
    type Approval = ();
    type Output = ();

    fn initial_state(&self) -> Self::State {}

    async fn step(
        &self,
        _context: WorkflowContext<'_, Self::Context>,
        state: Self::State,
        event: WorkflowEvent,
    ) -> Result<WorkflowTransition<Self::State, Self::Approval, Self::Output>, WorkflowError> {
        match event {
            WorkflowEvent::Started => Ok(WorkflowTransition::RunActivity {
                state,
                activity: ActivityCommand::new(&WakeActivity, None)
                    .map_err(|error| WorkflowError::new("command", error.to_string()))?,
            }),
            _ => Ok(WorkflowTransition::Complete { output: () }),
        }
    }
}

/// An activity that a workflow schedules while the dispatcher sleeps in its
/// idle backoff is claimed on the activation's wake, not when the sleep ends.
/// The runtime idles long enough to reach the 5 s backoff step (empty sweeps
/// at about 0 s, 1 s and 3 s); without the wake, the activity scheduled at
/// 3.5 s would wait until about 8 s.
#[tokio::test]
async fn activation_wakes_an_idle_dispatcher() {
    let Some(pool) = support::fresh_pool().await else {
        return;
    };
    let context = Arc::new(WakeContext::default());
    let workflows = durable_workflows::register_durable_workflows!(WakeContext; WakeWorkflow)
        .expect("workflow registry");
    let activities = durable_workflows::register_durable_activities!(WakeContext; WakeActivity)
        .expect("activity registry");
    let topics = durable_workflows::register_durable_topics!(WakeTopic).expect("topic registry");
    let handle = DurableRuntime::new(
        pool.clone(),
        context.clone(),
        Arc::new(workflows),
        Arc::new(activities),
        Arc::new(topics),
        "dispatcher-wake",
        RuntimeConfig::default().with_idle_delay(Duration::from_millis(10)),
    )
    .expect("runtime definition")
    .spawn()
    .await
    .expect("ready runtime");

    tokio::time::sleep(Duration::from_millis(3_500)).await;
    let started = Instant::now();
    DurableStore::new(pool.clone())
        .start(&WakeWorkflow, StartOptions::default())
        .await
        .expect("workflow start");
    tokio::time::timeout(Duration::from_secs(10), context.executed.notified())
        .await
        .expect("activity executed");
    let executed_at = context
        .executed_at
        .lock()
        .expect("executed_at mutex")
        .expect("execution time recorded");
    let latency = executed_at.duration_since(started);
    assert!(
        latency < Duration::from_millis(1_500),
        "an activation must wake the idle dispatcher; the activity waited {latency:?}"
    );

    handle
        .shutdown(Duration::from_secs(2))
        .await
        .expect("runtime shutdown");
    let mut connection = pool.get().await.expect("test connection");
    support::drop_durable_tables(&mut connection).await;
}
