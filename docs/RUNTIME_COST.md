# Measuring recurring runtime work

Start with the pass, then measure how often it runs. A local wake can interrupt
backoff. More replicas can issue more polls even when no jobs finish. An empty
result can still involve a scan, and a contended poll can return early.

## Inventory

These are the defaults in `RuntimeConfig` and `WorkerConfig`. A busy loop can
run again immediately. See [the protocol](INVARIANTS.md#2-actors-and-their-atomic-steps)
for the transaction boundaries and lock order.

| Actor | When | Database work |
| --- | --- | --- |
| Coordinator | 2 s idle delay | Sample time, page expired running leases, relock and recheck candidates, then look for ready work by registered kind and version. Workflow steps have a deadline and no periodic renewal. |
| Dispatcher | Jittered 1, 2, 5, 10 s empty backoff, also wakes on activation and completion | Seed topic locks once, lock in key order, sample time, reconcile expired attempts, count slot holders and seek eligible pending work when capacity remains. A skipped lock can end the sweep early. |
| Activity heartbeat | At most 5 s or a third of the lease, whichever is shorter | Lock and check the activity, renew its fenced lease and update the open attempt atomically. |
| Timer and approval expiry | Separate 10 s idle intervals | Sample time, seek due sleeping workflows or pending approvals, recheck and deliver under lock. |
| Schedule | One loop per key, 10 s idle | Sample time, reconcile definition and cursor, lock state and inspect due slots. QueueOne also checks for a queued run on idle ticks. Active checks depend on policy and due work. |
| Health | 60 s | Sample time, query required definitions and topics including recoverable dead letters, then check exhausted activations, stale leases and unresolved dead letters. MySQL groups candidate activity topics in batches of 64. |

## Regression checks

The normal integration suite runs
[`recurring_statement_budgets`](../durable-workflows/tests/activity_execution/runtime_cost.rs)
with 100 successful workflows, 100 successful activities and 100 skipped
occurrences. The opt-in test varies the **number per table**. The snapshots
model index distributions, omit event and attempt history for terminal rows,
and stay out of trace recording. The live claim uses the activity test fixture.

The ceilings below count Diesel query starts per call, including pool
validation and transaction control where emitted. The timer and approval
calls include clock reads. Health and schedule take the same fixed instant
on every call so an occurrence cannot become due during the run.

| Operation | MySQL | PostgreSQL |
| --- | ---: | ---: |
| Health without alerts | 12 | 10 |
| Idle QueueOne | 12 | 10 |
| Workflow claim without work | 7 | 6 |
| Timer | 7 | 6 |
| Approval expiry | 4 | 4 |
| Warm dispatch with T topics and B full topics | 6 + 3T − B | 5 + 3T − B |
| Activity heartbeat | 8 | 7 |
| Reconcile one expired activity | 15 | 14 |

The test checks each group against calls times its ceiling. A missing
instrumentation stream or a replaced connection invalidates the count.
It also checks that terminal history stays idle, the claimed activity renews,
expiry returns it to pending without consuming another attempt, and the old
claim is fenced (S6, S9–S12, S14, S17, S29).

## Larger runs

From the repository root with Docker, OpenSSL and the Rust toolchain installed, run
one case first. The wrapper creates a fresh loopback-only server, overrides
the database URL for the test and removes the container on exit.

```sh
scripts/runtime-cost.sh postgres 10000
PLANS=1 scripts/runtime-cost.sh mysql 100000
```

Allow space for three indexed tables plus transaction logs. The largest case
inserts 30 million rows. Run cases sequentially on an otherwise idle host.

```sh
set -e
for backend in mysql postgres; do
  for rows in 10000 100000 1000000 10000000; do
    scripts/runtime-cost.sh "$backend" "$rows"
  done
done
```

Each JSON line reports total statements, aggregate bb8 pool wait, nearest-rank
p50/p95/p99 call latency in microseconds and calls per wall second. A dispatch
label such as `16t-4w-1busy` means 16 registered topics, four concurrent
pollers sharing two connections and one occupied topic at its cap. The load
is concentrated on one topic. There are 20 calls per poller and one expiry
sample. A single sample describes one observation and p99 of 20 is the
maximum. These are back-to-back calls including runtime and driver overhead.
They exclude supervisor sleeps, handlers and network distance. Calls per
second measure polling capacity. Skipped sweeps can inflate that number.

Use a second run with `PLANS=1` for diagnostics. Logging affects latency.
Keep the printed temporary directory outside version control and remove it
after analysis. On MySQL, group the slow log by statement shape and examine
`rows_examined` for SELECTs, excluding setup and statement-close records.
On PostgreSQL, inspect `auto_explain` actual rows and rows removed by filter
at the scan nodes, accounting for loops and parallel workers. Those counters
are per-node averages. Summing all nodes double counts tuples. Check both
early and late executions for changes to prepared plans. Compare matched
server versions, build profile, CPU, pool sizes and data distributions.
Use counts in CI and investigate plan and latency shifts separately.

## Concurrency and recovery

Use dedicated disposable servers as in [CONTRIBUTING](../CONTRIBUTING.md).
Set the matching test URL and backend for each run. The trace pipeline
**drops all dwt_* databases** on its server. Run it alone after installing
the dependencies in `spec` with `npm ci`.

```sh
backend=postgres  # or mysql
cargo test -p durable-workflows --no-default-features --features "$backend,fake-clock" \
  --test schedule_state --test schedule_overlap --test schedule_materialization \
  --test activity_execution --test workflow_activation --test application_cancellation
scripts/trace-pipeline.sh "$backend" --workload
```

The schedule tests race materializers and check occurrence uniqueness,
cursor progress, overlap and rollback (S26–S29). The seeded workload uses
separate runtime pools, cancellation, retries, crashes and recovery of both
lease types. Check the replay results as well as the test exit status.
