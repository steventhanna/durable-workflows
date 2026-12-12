use durable_workflows::ActivityTiming;

fn main() {
    let _ = ActivityTiming { timeout_millis: 10, lease_millis: 5 };
}
