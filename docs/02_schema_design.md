# 02 - Indoor Air Quality Schema, Pipeline, and Serving Design

## 1. Goal Setup

### 1.1 Objective

Build a business-ready and operationally reliable data foundation for the **Indoor Air Quality Monitoring & Intervention System**.

The system must support:

- Near-realtime dashboard views from TimescaleDB.
- Rule-based alerts and device commands.
- Batch analytical models using Bronze/Silver/Gold lakehouse layers.
- Feature tables for future ML/LLM tracks.
- Data quality, lineage, SLA, and recovery evidence.

### 1.2 Modeling Approach

The design uses:

- **Operational time-series model** in TimescaleDB for recent readings, incidents, and commands.
- **Bronze/Silver/Gold lakehouse model** in object storage / local Parquet for analytics.
- **Fact-dimension + OBT + feature tables** for BI and downstream AI.

### 1.3 Naming Conventions

| Layer | Prefix | Example |
|---|---|---|
| Bronze | `raw_` | `raw_sensor_readings` |
| Silver | `stg_` | `stg_sensor_readings_clean` |
| Gold dimension | `dim_` | `dim_room` |
| Gold fact | `fact_` | `fact_sensor_reading` |
| Gold OBT | `obt_` | `obt_room_air_quality_daily` |
| Feature | `feat_` | `feat_room_air_quality_1h` |

TimescaleDB schemas:

- `ops_iaq`: operational serving tables.
- `dq_iaq`: data quality and run metadata.
- `gold_iaq`: optional SQL serving schema when Gold tables are loaded into Postgres/Timescale.

### 1.4 Input Data Profile from Section 01

| Source | Key Columns | Volume | Velocity | Known Issues |
|---|---|---:|---|---|
| `households` | `household_id` | ~300 rows | batch/static | city skew |
| `rooms` | `room_id`, `household_id` | ~600-1500 rows | batch/static | room-type skew |
| `devices` | `device_id`, `room_id` | ~600-1500 rows | batch/static | firmware evolution |
| `sensors` | `sensor_id`, `device_id` | ~5k-12k rows | batch/static | calibration drift metadata |
| `external_weather_aqi` | `city`, `event_timestamp` | cities × hours | hourly batch | outdoor AQI spikes |
| `sensor_readings` | `event_id`, `event_timestamp` | configurable; e.g. 80/min baseline | streaming | duplicates, late arrivals, nulls, out-of-order |
| `rule_evaluations` | `rule_evaluation_id`, `event_id`, `rule_id` | derived stream | streaming | repeated evaluation on retries |
| `device_commands` | `command_id`, `dedup_key` | derived stream | event-driven | idempotency required |

Timestamp contract:

- `event_timestamp`: time when the real-world measurement/action happened.
- `created_ts`: time when the source record/message was created.
- `ingest_ts`: time when the platform ingested the record.

### 1.5 Assumptions

- TimescaleDB is the source of truth for operational dashboard and alert history.
- Lakehouse Parquet is the source of truth for analytical backfills and dbt transformations.
- Kafka offsets are used for stream recovery.
- Rule engine is idempotent using `(event_id, rule_id)` and command `dedup_key`.
- For coursework constraints, local filesystem paths can emulate object storage; MinIO is included for S3-compatible evidence.

### 1.6 SLA Targets

| Component | Target |
|---|---:|
| MQTT to Kafka ingest freshness | <= 1 minute |
| Kafka to TimescaleDB operational write | <= 2 minutes |
| Rule evaluation latency | <= 2 minutes |
| Bronze batch export freshness | <= 15 minutes |
| Silver freshness | <= 30 minutes |
| Gold OBT freshness | <= 60 minutes |
| Feature freshness | 5-60 minutes depending on table |
| Scheduled pipeline success | >= 99% per week for demo schedule |

---

## 2. Operational TimescaleDB Design

### 2.1 Tables

| Table | Grain | Purpose |
|---|---|---|
| `ops_iaq.sensor_readings` | one per `(event_id, event_timestamp)` | Validated readings for dashboard and rules |
| `ops_iaq.rule_evaluations` | one per event/rule | Audit of rule decisions |
| `ops_iaq.notifications` | one per notification | User-facing alerts |
| `ops_iaq.device_commands` | one per command | Device intervention command log |
| `ops_iaq.device_heartbeats` | one per heartbeat | Device availability tracking |
| `dq_iaq.pipeline_runs` | one per job run | Observability and recovery metadata |
| `dq_iaq.quarantine_records` | one per bad record | Bad-record evidence and replay support |

### 2.2 Hypertable Strategy

`ops_iaq.sensor_readings` is a TimescaleDB hypertable partitioned by `event_timestamp`.

Important indexes:

- `(room_id, event_timestamp DESC)` for dashboard room drilldown.
- `(household_id, event_timestamp DESC)` for household history.
- `(device_id, event_timestamp DESC)` for device health.
- Composite primary key on `(event_id, event_timestamp)` for deduplication and TimescaleDB hypertable compatibility.

---

## 3. Dimension Tables

| Dimension | Grain | Key Columns | SCD Strategy |
|---|---|---|---|
| `dim_household` | one per household version | `household_key`, `household_id` | SCD2 if profile changes |
| `dim_room` | one per room version | `room_key`, `room_id` | SCD2 if room metadata changes |
| `dim_device` | one per device version | `device_key`, `device_id` | SCD2 for firmware/model changes |
| `dim_sensor` | one per sensor module version | `sensor_key`, `sensor_id` | SCD2 for calibration changes |
| `dim_date` | one per date | `date_key` | Type 0 |
| `dim_rule` | one per rule version | `rule_key`, `rule_id`, `rule_version` | SCD2 for threshold/action changes |

Surrogate keys are generated in Gold. Business keys remain stable and are used for merge/upsert logic.

---

## 4. Fact Tables

### 4.1 `fact_sensor_reading`

- Grain: one validated reading event.
- Keys: `sensor_reading_key`, `event_id`, `event_timestamp`, `household_key`, `room_key`, `device_key`, `date_key`.
- Measures: `pm25`, `pm10`, `co2`, `voc`, `voc_index`, `co`, `no2`, `temperature`, `humidity`, `battery_level`, `signal_strength`.
- Handling: deduplicate by `(event_id, event_timestamp)`, keep latest `created_ts`.

### 4.2 `fact_air_quality_incident`

- Grain: one incident interval per room/metric/severity.
- Keys: `incident_id`, `room_key`, `date_key`.
- Measures: `duration_minutes`, `peak_value`, `avg_value`, `severity`.
- Derived from Silver clean readings and rule evaluation events.

### 4.3 `fact_rule_evaluation`

- Grain: one rule decision per event/rule.
- Keys: `rule_evaluation_id`, `event_id`, `rule_key`, `room_key`.
- Measures: `metric_value`, `threshold`, `triggered_flag`.

### 4.4 `fact_device_command`

- Grain: one command emitted to a device.
- Keys: `command_id`, `device_key`, `room_key`, `rule_key`.
- Measures: command status, retry count, response latency.
- Dedup: unique `dedup_key` prevents duplicate commands after retry.

### 4.5 `fact_notification`

- Grain: one notification event.
- Keys: `notification_id`, `household_key`, `room_key`, `rule_key`.
- Measures: delivery status and severity.

---

## 5. OBT Design

### 5.1 `obt_room_air_quality_daily`

- Grain: one row per room per day.
- Purpose: BI/dashboard table for daily air-quality performance.
- Columns:
  - `event_date`
  - `household_id`, `room_id`, `room_type`, `city`
  - `avg_pm25`, `max_pm25`, `avg_pm10`, `avg_co2`, `avg_voc`
  - `unsafe_minutes_pm25`
  - `incident_count`
  - `notification_count`
  - `device_command_count`
  - `good_air_ratio`
  - `dominant_issue`

### 5.2 `obt_household_exposure_weekly`

- Grain: one row per household per week.
- Purpose: household-level weekly exposure summary.
- Columns:
  - `week_start_date`
  - `household_id`, `city`, `has_sensitive_member`
  - `avg_pm25_7d`, `max_pm25_7d`
  - `high_risk_room_count`
  - `total_incident_count`
  - `most_common_trigger_window`
  - `suggestion_category`

---

## 6. Refresh and Data Quality Plan

### 6.1 Refresh Plan

| Dataset | Refresh |
|---|---:|
| Operational readings | continuous stream |
| Rule evaluations | continuous stream |
| Bronze raw readings | every 5-15 minutes |
| Silver clean readings | every 15-30 minutes |
| Gold facts/OBT | every 30-60 minutes |
| `feat_room_air_quality_1h` | every 5-15 minutes |
| `feat_room_air_quality_24h` | hourly/daily |
| `feat_device_health` | hourly/daily |

### 6.2 Quality Checks

| Check | Target | Action on Failure |
|---|---|---|
| Schema validation | required fields present | quarantine invalid record |
| Timestamp parse | valid ISO timestamp | quarantine invalid record |
| Metric range | values within safe physical bounds | quarantine or null metric |
| Uniqueness | `(event_id, event_timestamp)` unique after dedup | keep latest `created_ts` |
| Referential integrity | readings link to known room/device | quarantine unknown keys |
| Freshness | latest event within SLA | alert pipeline owner |
| Volume anomaly | within configured baseline | warning/alert |
| Null rate | under metric-specific threshold | warning/alert |
| Rule idempotency | `(event_id, rule_id)` unique | upsert/no duplicate command |

---

## 7. Feature Store Design

Each feature row includes:

- `event_timestamp` for point-in-time joins.
- `created_ts` for dedup and lineage.
- `source_run_id` for reproducibility.

### 7.1 Feature Tables

| Table | Grain | Key Features | Refresh |
|---|---|---|---:|
| `feat_room_air_quality_1h` | room_id, event_timestamp | avg/max PM2.5, CO2, VOC, incident count | 5-15 min |
| `feat_room_air_quality_24h` | room_id, event_date | unsafe minutes, exposure score, good-air ratio | hourly/daily |
| `feat_household_exposure_7d` | household_id, event_date | 7d exposure score, high-risk rooms | daily |
| `feat_device_health` | device_id, event_date | missing rate, battery avg, signal avg | hourly/daily |
| `feat_rule_effectiveness` | rule_id, room_id, event_date | improvement after command, repeat incident rate | daily |

### 7.2 Point-in-Time Correctness

A feature at reference time `T` must only use readings and rule events with `event_timestamp <= T`. Late-arriving records trigger recomputation of affected windows only.

### 7.3 Dedup Policy

For feature rows with identical natural keys, keep the row with the latest `created_ts` and latest `source_run_id`.

---

## 8. Data Pipeline Plan and Implementation Scope

### 8.1 Bronze Ingestion

Inputs:

- JSON messages from Kafka topic `iaq.sensor_readings`.
- Offline Parquet from generator.
- TimescaleDB export snapshots.

Operations:

- Append raw messages with metadata: `ingest_ts`, `source_topic`, `source_partition`, `source_offset`, `batch_id`.
- Store Parquet partitioned by `event_date`.
- Do not mutate raw records.

Implemented artifacts:

- `app/services/stream_consumer.py`
- `app/services/export_minio.py`
- `dbt/iaq_analytics/models/bronze/raw_sensor_readings.sql`

### 8.2 Silver Transformation

Operations:

- Parse and normalize timestamps.
- Deduplicate by `(event_id, event_timestamp)`, latest `created_ts` wins.
- Standardize metric types.
- Add quality flags: `is_late_arrival`, `has_missing_metric`, `is_valid_range`.
- Quarantine invalid records.

Implemented artifacts:

- `app/common/validation.py`
- `dbt/iaq_analytics/models/silver/stg_sensor_readings_clean.sql`

### 8.3 Gold Modeling

Operations:

- Build dimensions from offline reference datasets.
- Build facts from clean readings, rule events, commands, and notifications.
- Build OBT summary tables for BI.

Implemented artifacts:

- `dbt/iaq_analytics/models/gold/dim_room.sql`
- `dbt/iaq_analytics/models/gold/fact_sensor_reading.sql`
- `dbt/iaq_analytics/models/gold/obt_room_air_quality_daily.sql`

### 8.4 Feature Pipelines

Operations:

- Compute rolling room features.
- Compute device health features.
- Publish freshness and row-count metadata.

Implemented artifacts:

- `dbt/iaq_analytics/models/gold/feat_room_air_quality_1h.sql`
- `dbt/iaq_analytics/models/gold/feat_device_health.sql`

### 8.5 Orchestration

Airflow DAG:

- `export_timescale_to_lakehouse`
- `dbt_run`
- `dbt_test`
- `write_lineage_summary`

Implemented artifact:

- `airflow/dags/iaq_batch_pipeline.py`

### 8.6 Update Strategy

| Layer | Strategy |
|---|---|
| Bronze | append-only |
| Silver | incremental dedup by `(event_id, event_timestamp)` |
| Gold facts | merge/upsert by stable `sensor_reading_key` |
| OBT | recompute affected dates/rooms |
| Features | rolling-window recompute and merge |

Backfill policy:

- Default: no full backfill during MVP.
- Allowed: idempotent rerun for last 1 day when late-arriving records are detected.

Late-arriving policy:

- Flag late records in Silver.
- Recompute affected 1h/24h windows.
- Reconcile Gold OBT and features for affected room/date partitions.

---

## 9. Rule Engine and Intervention Contract

### 9.1 Rule Config

Rules are configured in `app/rules/rules.yaml`.

Example:

```yaml
- rule_id: pm25_warning
  metric: pm25
  operator: ">="
  threshold: 35
  severity: warning
  actions:
    - notify_user
    - turn_on_air_purifier
```

### 9.2 Rule Evaluation Output

| Column | Type | Description |
|---|---|---|
| `rule_evaluation_id` | string | Unique evaluation key |
| `event_id` | string | Source reading |
| `rule_id` | string | Rule ID |
| `household_id` | string | Household key |
| `room_id` | string | Room key |
| `metric_name` | string | Evaluated metric |
| `metric_value` | float | Current value |
| `threshold` | float | Rule threshold |
| `triggered` | boolean | Whether rule fired |
| `severity` | string | info/warning/critical |
| `recommended_actions` | json | Suggested actions |
| `created_ts` | timestamp | Evaluation time |

### 9.3 Command Idempotency

Device command `dedup_key` is generated from:

```text
event_id + rule_id + device_id + command_type
```

This prevents duplicate commands during Kafka retries or rule-engine restarts.

---

## 10. Monitoring, Alerting, and Recovery

### 10.1 Metrics

- Consumer lag by topic/partition.
- Events ingested per minute.
- Validation failure count.
- Quarantine count.
- Latest event freshness.
- Rule-trigger count by severity.
- Command dedup count.
- dbt run status and row counts.

### 10.2 Alert Conditions

| Alert | Condition |
|---|---|
| Stream stale | no valid readings for 5 minutes |
| High quarantine | invalid records > 2% per run |
| Device offline | no reading for device > 30 minutes |
| Dangerous PM2.5 | PM2.5 >= critical threshold |
| Batch failure | dbt/Airflow task fails |
| Gold freshness breach | latest Gold partition older than SLA |

### 10.3 Recovery

| Failure | Recovery |
|---|---|
| Kafka consumer crash | restart from committed offset |
| TimescaleDB insert conflict | upsert by `(event_id, event_timestamp)` |
| Bad record | quarantine and continue |
| Rule engine duplicate | unique `(event_id, rule_id)` prevents duplicate evaluation |
| Command duplicate | unique `dedup_key` prevents duplicate command |
| Batch failure | rerun Airflow task/dbt model idempotently |
| Late arrivals | recompute affected rolling windows |

---

## 11. Lineage Tracking

For MVP, lineage is captured through:

- dbt DAG and manifest.
- Airflow DAG task graph.
- `dq_iaq.pipeline_runs` run metadata.
- `evidence/lineage_summary.json` generated by the Airflow DAG.

Lineage path:

```text
raw_sensor_readings
  → stg_sensor_readings_clean
  → fact_sensor_reading
  → obt_room_air_quality_daily
  → feat_room_air_quality_1h
```

---

## 12. Warehouse Optimization Plan

### 12.1 TimescaleDB

| Workload | Bottleneck | Optimization | Trade-off |
|---|---|---|---|
| Latest room readings | time-series scan | hypertable + `(room_id, event_timestamp DESC)` index | extra write cost |
| Household dashboard | filter by household/time | `(household_id, event_timestamp DESC)` index | extra storage |
| Device health | device/time lookup | `(device_id, event_timestamp DESC)` index | extra write cost |
| Incident history | severity/time filter | incident index by room/time/severity | extra storage |

### 12.2 Lakehouse/DuckDB/dbt

| Workload | Optimization | Trade-off |
|---|---|---|
| Daily room BI | partition by `event_date` | partition management |
| Room feature joins | cluster/order by `room_id`, `event_timestamp` where supported | additional sort cost |
| Gold OBT query | materialize OBT table | stale data until refresh |
| Feature computation | rolling-window incremental recompute | complexity for late arrivals |

### 12.3 Expected Measurement Evidence

Evidence should include before/after or at least baseline metrics:

- Query runtime for latest-room dashboard query.
- Rows scanned by OBT daily summary.
- dbt run duration.
- Ingest throughput events/sec.

---

## 13. Security and Governance Basics

- `.env` excluded from version control.
- Use least-privilege DB users in real deployment.
- Use TLS for MQTT/Kafka/API in production.
- Use device certificates for real sensors.
- Dashboard API requires authentication in production.
- Synthetic data only; no real health records are stored.
- Environmental recommendations must include non-medical disclaimer.

---

## 14. CI/CD Expectations

CI should run:

1. Python syntax and unit tests.
2. Generator smoke test with small config.
3. Pydantic validation on sample JSONL messages.
4. dbt parse/run/test on a small local DuckDB dataset.
5. Docker image build for app services.

Deployment expectations:

- Separate environments: local/dev/staging/prod.
- Config via environment variables.
- Database migrations applied before services start.
- Rollback by redeploying previous container image and dbt manifest.
