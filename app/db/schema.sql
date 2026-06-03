CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE SCHEMA IF NOT EXISTS ops_iaq;
CREATE SCHEMA IF NOT EXISTS dq_iaq;

CREATE TABLE IF NOT EXISTS ops_iaq.sensor_readings (
    event_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    event_timestamp TIMESTAMPTZ NOT NULL,
    created_ts TIMESTAMPTZ NOT NULL,
    ingest_ts TIMESTAMPTZ NOT NULL DEFAULT now(),
    household_id TEXT NOT NULL,
    room_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    firmware_version TEXT NOT NULL,
    pm25 DOUBLE PRECISION,
    pm10 DOUBLE PRECISION,
    co2 DOUBLE PRECISION,
    voc DOUBLE PRECISION,
    voc_index DOUBLE PRECISION,
    co DOUBLE PRECISION,
    no2 DOUBLE PRECISION,
    temperature DOUBLE PRECISION,
    humidity DOUBLE PRECISION,
    battery_level DOUBLE PRECISION,
    signal_strength DOUBLE PRECISION,
    source TEXT NOT NULL,
    raw_payload JSONB NOT NULL,
    is_late_arrival BOOLEAN NOT NULL DEFAULT false,
    PRIMARY KEY (event_id, event_timestamp)
);

DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conrelid = 'ops_iaq.sensor_readings'::regclass
          AND conname = 'sensor_readings_pkey'
          AND pg_get_constraintdef(oid) = 'PRIMARY KEY (event_id)'
    ) THEN
        ALTER TABLE ops_iaq.sensor_readings DROP CONSTRAINT sensor_readings_pkey;
        ALTER TABLE ops_iaq.sensor_readings ADD PRIMARY KEY (event_id, event_timestamp);
    ELSIF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conrelid = 'ops_iaq.sensor_readings'::regclass
          AND contype = 'p'
    ) THEN
        ALTER TABLE ops_iaq.sensor_readings ADD PRIMARY KEY (event_id, event_timestamp);
    END IF;
END
$$;

SELECT create_hypertable('ops_iaq.sensor_readings', 'event_timestamp', if_not_exists => TRUE);

CREATE INDEX IF NOT EXISTS idx_sensor_readings_room_ts ON ops_iaq.sensor_readings (room_id, event_timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_sensor_readings_household_ts ON ops_iaq.sensor_readings (household_id, event_timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_sensor_readings_device_ts ON ops_iaq.sensor_readings (device_id, event_timestamp DESC);

CREATE TABLE IF NOT EXISTS ops_iaq.rule_evaluations (
    rule_evaluation_id TEXT PRIMARY KEY,
    event_id TEXT NOT NULL,
    rule_id TEXT NOT NULL,
    household_id TEXT NOT NULL,
    room_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    metric_name TEXT NOT NULL,
    metric_value DOUBLE PRECISION,
    threshold DOUBLE PRECISION NOT NULL,
    operator TEXT NOT NULL,
    severity TEXT NOT NULL,
    triggered BOOLEAN NOT NULL,
    recommended_actions JSONB NOT NULL,
    created_ts TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (event_id, rule_id)
);

CREATE INDEX IF NOT EXISTS idx_rule_evaluations_room_ts ON ops_iaq.rule_evaluations (room_id, created_ts DESC);
CREATE INDEX IF NOT EXISTS idx_rule_evaluations_severity_ts ON ops_iaq.rule_evaluations (severity, created_ts DESC);

CREATE TABLE IF NOT EXISTS ops_iaq.notifications (
    notification_id TEXT PRIMARY KEY,
    rule_evaluation_id TEXT NOT NULL REFERENCES ops_iaq.rule_evaluations(rule_evaluation_id),
    household_id TEXT NOT NULL,
    room_id TEXT NOT NULL,
    severity TEXT NOT NULL,
    message TEXT NOT NULL,
    delivery_status TEXT NOT NULL DEFAULT 'created',
    created_ts TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ops_iaq.device_commands (
    command_id TEXT PRIMARY KEY,
    dedup_key TEXT UNIQUE NOT NULL,
    rule_evaluation_id TEXT NOT NULL REFERENCES ops_iaq.rule_evaluations(rule_evaluation_id),
    household_id TEXT NOT NULL,
    room_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    command_type TEXT NOT NULL,
    command_payload JSONB NOT NULL,
    command_status TEXT NOT NULL DEFAULT 'created',
    retry_count INTEGER NOT NULL DEFAULT 0,
    created_ts TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS dq_iaq.pipeline_runs (
    run_id TEXT PRIMARY KEY,
    job_name TEXT NOT NULL,
    status TEXT NOT NULL,
    started_ts TIMESTAMPTZ NOT NULL,
    finished_ts TIMESTAMPTZ,
    input_rows BIGINT DEFAULT 0,
    output_rows BIGINT DEFAULT 0,
    error_summary TEXT
);

CREATE TABLE IF NOT EXISTS dq_iaq.quarantine_records (
    quarantine_id TEXT PRIMARY KEY,
    source_name TEXT NOT NULL,
    raw_payload JSONB NOT NULL,
    error_message TEXT NOT NULL,
    created_ts TIMESTAMPTZ NOT NULL DEFAULT now()
);
