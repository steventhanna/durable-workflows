CREATE INDEX idx_durable_schedule_run_queue
    ON durable_schedule_run (schedule_key, status, scheduled_for, id);
