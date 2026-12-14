//! A single pooled session lets PostgreSQL reuse the scanner's prepared
//! statements. Exercise the same result and cap under each planning policy.
#![cfg(all(feature = "postgres", not(feature = "trace-model")))]

mod support;

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use diesel_async::SimpleAsyncConnection;
use durable_workflows::{
    observability::{HealthAlert, HealthScanner, HealthScannerConfig},
    ActivityRegistry, DbMillis, DurableConnection, TopicRegistry, WorkflowRegistry,
};

#[tokio::test]
async fn repeated_health_scans_preserve_readiness_and_stale_order() {
    exercise(1000).await;
}

#[tokio::test]
#[ignore = "opt-in PostgreSQL history and prepared plan comparison"]
async fn compare_health_plans() {
    let rows = std::env::var("HISTORY_ROWS")
        .unwrap_or_else(|_| "100000".into())
        .parse()
        .unwrap();
    assert!(matches!(rows, 10_000 | 100_000 | 1_000_000));
    exercise(rows).await;
}

async fn exercise(history: i32) {
    let Some(pool) = support::fresh_pool_with_max_size(1).await else {
        return;
    };
    let mut conn = pool.get().await.unwrap();
    seed(&mut conn, history).await;
    drop(conn);

    let scanner = HealthScanner::new(
        pool.clone(),
        Arc::new(WorkflowRegistry::<()>::new()),
        Arc::new(ActivityRegistry::new()),
        Arc::new(TopicRegistry::new()),
        HealthScannerConfig::default()
            .with_stale_after(Duration::from_secs(1))
            .with_max_alerts_per_kind(3),
    )
    .unwrap();
    for mode in ["auto", "force_custom_plan", "force_generic_plan"] {
        let mut conn = pool.get().await.unwrap();
        conn.batch_execute(&format!("SET plan_cache_mode = {mode}"))
            .await
            .unwrap();
        drop(conn);
        let mut samples = Vec::new();
        // Include enough executions for auto to consider a generic plan.
        for iteration in 0..18 {
            let start = Instant::now();
            let report = scanner
                .scan_once(DbMillis::from_database_millis(6000))
                .await
                .unwrap();
            if iteration >= 6 {
                samples.push(start.elapsed().as_micros());
            }
            let mut missing = Vec::new();
            let mut stale = Vec::new();
            for alert in report.alerts {
                match alert {
                    HealthAlert::MissingWorkflowDefinition { kind, version } => {
                        missing.push((kind, version))
                    }
                    HealthAlert::StaleActivity { activity_id, .. } => {
                        stale.push(activity_id.get() - i64::from(history))
                    }
                    _ => {}
                }
            }
            assert_eq!(
                missing,
                [("active".into(), 2), ("future".into(), 3)],
                "{mode} iteration {iteration}"
            );
            // A fresh lease, pending activity and fourth stale ID are excluded.
            assert_eq!(stale, [2, 4, 5], "{mode} iteration {iteration}");
        }
        samples.sort_unstable();
        eprintln!(
            "history={history} mode={mode} calls={} p50_us={} p95_us={}",
            samples.len(),
            samples[5],
            samples[11]
        );
    }
    let mut conn = pool.get().await.unwrap();
    conn.batch_execute("RESET plan_cache_mode").await.unwrap();
    support::drop_durable_tables(&mut conn).await;
}

// Synthetic snapshots exercise the read predicates, including an unfamiliar
// status that must not silently disappear from readiness. Keep the few lease
// holders at the end of the ID range and vary their topic order.
async fn seed(conn: &mut DurableConnection, history: i32) {
    conn.batch_execute(&format!("
        INSERT INTO durable_workflow
          (id,kind,version,input_json,state_json,status,available_at,max_activation_attempts,created_at,updated_at)
        SELECT n,'retired',1,'null','null',
          (ARRAY['succeeded','failed','cancelled'])[1+n%3],0,3,0,0
        FROM generate_series(1,{history}) n;
        INSERT INTO durable_workflow
          (id,kind,version,input_json,state_json,status,available_at,max_activation_attempts,created_at,updated_at)
        VALUES ({history}+1,'active',2,'null','null','paused',0,3,0,0),
               ({history}+2,'active',2,'null','null','blocked',0,3,0,0),
               ({history}+3,'future',3,'null','null','new_status',0,3,0,0);
        INSERT INTO durable_activity
          (id,workflow_id,command_sequence,kind,version,topic,payload_json,status,lease_expires_at,
           available_at,max_attempts,timeout_millis,lease_duration_millis,retry_policy_json,created_at,updated_at)
        SELECT n,least(n,{history}+1),n,'work',1,
          CASE WHEN n={history}+2 THEN 'z' ELSE 'a' END,'{{}}',
          CASE n-{history} WHEN 1 THEN 'running' WHEN 2 THEN 'cancelling'
                 WHEN 3 THEN 'pending' WHEN 4 THEN 'running'
                 WHEN 5 THEN 'running' WHEN 6 THEN 'cancelling' ELSE 'succeeded' END,
          CASE n-{history} WHEN 1 THEN 5001 WHEN 2 THEN 5000 WHEN 5 THEN 4999 WHEN 6 THEN 4000 END,
          0,3,5000,10000,'{{}}',0,0 FROM generate_series(1,{history}+6) n;
        ANALYZE durable_workflow;
        ANALYZE durable_activity;
    ")).await.unwrap();
}
