# 01 - Indoor Air Quality Data Generator Design

## 1. Domain Overview

This project simulates a **Smart Indoor Air Quality Monitoring & Intervention System** for households with people who may be sensitive to air-quality changes, such as family members with asthma, chronic sinusitis, young children, or elderly people.

The generator produces both:

- **Offline historical/reference datasets** in Parquet.
- **Streaming sensor/event data** in JSON Lines, suitable for Kafka or MQTT replay.

The generated data supports downstream ingestion, time-series storage, rule-based intervention, feature engineering, BI dashboards, and future AI-assisted environmental recommendations.

Medical boundary: the system provides environmental insights and actions only. It must not diagnose, treat, or replace professional medical advice.

---

## 2. Scope, Assumptions, and Boundaries

### 2.1 In Scope

- Simulate households, rooms, devices, sensors, room profiles, external AQI/weather, device commands, notifications, and sensor readings.
- Produce historical offline data and streaming data with realistic IoT data problems.
- Inject duplicates, late arrivals, out-of-order events, missing readings, burst pollution windows, and schema evolution.
- Produce quality-report evidence for skew, duplicates, late arrivals, null rates, and threshold incidents.
- Provide deterministic generation using `random_seed`.

### 2.2 Out of Scope

- Real sensor hardware integration.
- Medical diagnosis or patient-specific health treatment.
- Energy optimization logic. Energy-management data fields are intentionally deferred to future work.
- Production-grade device authentication and certificate provisioning.

### 2.3 Assumptions

- One household may have multiple rooms.
- One room may have one or more devices.
- One device may report multiple sensor metrics in a single unified reading event.
- MQTT/Kafka retries may duplicate events.
- Sensors may be intermittently offline and later send delayed readings.
- Firmware version changes can add fields or change optionality.

---

## 3. Offline Dataset Design

### 3.1 Offline Tables

| Dataset | Grain | Key Columns | Output |
|---|---:|---|---|
| `households` | one per household | `household_id`, `city`, `home_type`, `has_sensitive_member` | Parquet |
| `rooms` | one per room | `room_id`, `household_id`, `room_type`, `floor`, `area_m2` | Parquet |
| `devices` | one per IoT device | `device_id`, `household_id`, `room_id`, `firmware_version`, `installed_ts` | Parquet |
| `sensors` | one per sensor module | `sensor_id`, `device_id`, `sensor_type`, `unit`, `calibration_ts` | Parquet |
| `household_profiles` | one per household | `household_id`, `sensitive_group`, `cleaning_frequency`, `cooking_style` | Parquet |
| `external_weather_aqi` | one per city per hour | `city`, `event_timestamp`, `outdoor_pm25`, `outdoor_aqi`, `humidity` | Parquet partitioned by date |

### 3.2 Offline Data Contracts

#### households

| Column | Type | Nullable | Description |
|---|---|---:|---|
| `household_id` | string | no | Stable business key |
| `city` | string | no | City where household is located |
| `district` | string | no | District/area |
| `home_type` | string | no | apartment/house/townhouse |
| `has_sensitive_member` | boolean | no | Whether household has at-risk member |
| `created_ts` | timestamp | no | Row generation timestamp |

#### rooms

| Column | Type | Nullable | Description |
|---|---|---:|---|
| `room_id` | string | no | Stable room key |
| `household_id` | string | no | FK to households |
| `room_type` | string | no | bedroom/living_room/kitchen/baby_room |
| `floor` | integer | no | Floor number |
| `area_m2` | float | no | Room area |
| `ventilation_type` | string | no | natural/mechanical/mixed |
| `created_ts` | timestamp | no | Row generation timestamp |

#### devices

| Column | Type | Nullable | Description |
|---|---|---:|---|
| `device_id` | string | no | Stable device key |
| `household_id` | string | no | FK to households |
| `room_id` | string | no | FK to rooms |
| `device_model` | string | no | Device model |
| `firmware_version` | string | no | Firmware version at installation |
| `installed_ts` | timestamp | no | Install timestamp |
| `is_active` | boolean | no | Whether device is active |
| `created_ts` | timestamp | no | Row generation timestamp |

#### sensors

| Column | Type | Nullable | Description |
|---|---|---:|---|
| `sensor_id` | string | no | Sensor module key |
| `device_id` | string | no | FK to devices |
| `sensor_type` | string | no | pm25/pm10/co2/voc/co/no2/temp/humidity |
| `unit` | string | no | Measurement unit |
| `calibration_ts` | timestamp | no | Last calibration timestamp |
| `created_ts` | timestamp | no | Row generation timestamp |

#### external_weather_aqi

| Column | Type | Nullable | Description |
|---|---|---:|---|
| `city` | string | no | City |
| `event_timestamp` | timestamp | no | External observation time |
| `created_ts` | timestamp | no | Row generation timestamp |
| `outdoor_pm25` | float | no | Outdoor PM2.5 |
| `outdoor_aqi` | integer | no | AQI index |
| `temperature` | float | no | Outdoor temperature |
| `humidity` | float | no | Outdoor humidity |
| `weather_condition` | string | no | clear/rain/haze/cloudy |
| `event_date` | date | no | Partition column |

### 3.3 Offline Data Problems

| Problem | Generator Behavior | Downstream Impact |
|---|---|---|
| Skew | 65% households in HCMC, 45% room events in bedrooms/baby rooms | Tests partition/join skew handling |
| High cardinality | IDs are mostly unique: `event_id`, `device_id`, `room_id` | Tests dedup and primary-key design |
| Schema evolution | Older firmware readings do not contain `voc_index`; newer firmware includes it | Tests nullable columns and schema evolution handling |
| Missing values | Random PM/VOC/CO2 values are null at configured rates | Tests validation/quarantine policy |
| External AQI correlation | Indoor PM2.5 partly increases when outdoor AQI is high | Enables realistic insight generation |

---

## 4. Streaming Dataset Design

### 4.1 Topic Design

| Topic | Event Type | Producer | Consumer |
|---|---|---|---|
| `iaq.sensor_readings` | `sensor_reading` | Sensor simulator / MQTT ingestor | Stream consumer, rule engine |
| `iaq.rule_evaluations` | `rule_evaluation` | Rule engine | Notification service, analytics export |
| `iaq.device_commands` | `device_command` | Rule engine | Device gateway simulator |

For MVP, `iaq.sensor_readings` is the required stream. The other topics are included to make the intervention path explicit.

### 4.2 Unified Sensor Reading Schema

| Column | Type | Nullable | Description |
|---|---|---:|---|
| `event_id` | string | no | Business event identifier; deduplicated with `event_timestamp` downstream |
| `event_type` | string | no | Always `sensor_reading` for reading stream |
| `event_timestamp` | timestamp | no | Time when sensor measured air quality |
| `created_ts` | timestamp | no | Time when message was created/sent |
| `household_id` | string | no | Household key |
| `room_id` | string | no | Room key |
| `device_id` | string | no | Device key |
| `firmware_version` | string | no | Firmware at reading time |
| `pm25` | float | yes | PM2.5 ug/m3 |
| `pm10` | float | yes | PM10 ug/m3 |
| `co2` | float | yes | CO2 ppm |
| `voc` | float | yes | VOC ppb |
| `voc_index` | float | yes | New firmware field |
| `co` | float | yes | CO ppm |
| `no2` | float | yes | NO2 ppb |
| `temperature` | float | yes | Indoor temperature |
| `humidity` | float | yes | Indoor humidity |
| `battery_level` | float | yes | Battery percentage |
| `signal_strength` | float | yes | Signal dBm |
| `source` | string | no | `mqtt` or `simulator` |
| `ingest_hint` | object | yes | Debug info for challenge scenario |

### 4.3 Streaming Data Problems

| Problem | Config | Example |
|---|---:|---|
| Burst traffic | `burst_multiplier`, `burst_windows` | Cooking windows around 07:00 and 18:00 |
| Late arrivals | `late_arrival_rate` | Device reconnects and sends delayed readings |
| Out-of-order events | `out_of_order_rate` | Network delay changes arrival order |
| Duplicate events | `duplicate_rate_stream` | MQTT/Kafka retry sends same `event_id` again |
| Missing metric values | `missing_metric_rate` | PM2.5 sensor module unavailable |
| Calibration drift | `calibration_drift_rate` | PM2.5 gradually biased upward |
| Firmware schema evolution | `schema_change_date` | `voc_index` appears after firmware 2.x |

---

## 5. Feature Engineering Design

### 5.1 Realtime/Operational Features

| Feature | Grain | Window | Description |
|---|---|---:|---|
| `f_room_pm25_avg_15m` | `room_id`, `event_timestamp` | 15m | Avg PM2.5 for fast alert context |
| `f_room_pm25_max_15m` | `room_id`, `event_timestamp` | 15m | Max PM2.5 spike |
| `f_room_co2_avg_15m` | `room_id`, `event_timestamp` | 15m | Ventilation indicator |
| `f_room_voc_avg_15m` | `room_id`, `event_timestamp` | 15m | VOC exposure indicator |
| `f_device_offline_flag` | `device_id`, `event_timestamp` | heartbeat gap | Device availability flag |

### 5.2 Batch/Analytical Features

| Feature Table | Grain | Features |
|---|---|---|
| `feat_room_air_quality_1h` | room_id, event_timestamp | avg/max PM2.5, PM10, CO2, VOC, incident count |
| `feat_room_air_quality_24h` | room_id, event_date | daily exposure score, unsafe minutes, good-air ratio |
| `feat_household_exposure_7d` | household_id, event_date | 7-day exposure score, repeated incident rooms |
| `feat_device_health` | device_id, event_date | missing rate, battery avg, signal avg, offline flag |
| `feat_rule_effectiveness` | rule_id, room_id, event_date | incidents, commands, improvement after command |

Point-in-time rule: feature rows must use only source readings with `event_timestamp <= feature_event_timestamp`.

---

## 6. Generator Configuration

```yaml
n_households: 300
rooms_per_household_min: 2
rooms_per_household_max: 5
days_history: 30
stream_minutes: 240
base_events_per_min: 80
burst_multiplier: 8
burst_windows: ["07:00-07:20", "18:00-18:40"]
late_arrival_rate: 0.10
late_delay_min_max: [3, 60]
out_of_order_rate: 0.05
duplicate_rate_stream: 0.015
missing_metric_rate: 0.025
calibration_drift_rate: 0.08
schema_change_date: "2026-05-15"
random_seed: 42
```

---

## 7. Implementation Outputs

| Artifact | Path |
|---|---|
| Generator code | `app/generator/data_generator.py` |
| Config | `app/generator/config.yaml` |
| Offline Parquet | `data/offline/*.parquet` |
| Streaming JSONL | `data/streaming/sensor_readings.jsonl` |
| Quality report code | `app/generator/quality_report.py` |
| Quality report output | `evidence/quality_report.json` |

---

## 8. Quality Report Requirements

The report must include:

- Number of generated households, rooms, devices, sensors.
- Number of generated streaming events.
- Duplicate rate based on `event_id`.
- Late arrival rate where `created_ts > event_timestamp` by threshold.
- Out-of-order approximation based on arrival order.
- Null rate per metric.
- Percent of events above PM2.5 warning/critical thresholds.
- Firmware schema evolution evidence: `voc_index` null before schema-change date and populated after.
- City/room skew distribution.

---

## 9. Failure Handling and Recovery

| Failure | Handling |
|---|---|
| Invalid generator config | Pydantic/YAML validation fails fast |
| Output directory missing | Created automatically |
| Parquet write failure | Log error and stop with non-zero exit |
| Invalid generated reading | Written to quality report and optionally quarantine in downstream pipeline |
| Partial generation | Re-run is deterministic with same seed and overwrites target files |

---

## 10. Observability

- Structured logs include `run_id`, output path, row counts, and elapsed time.
- Quality report is stored as JSON evidence.
- Generator config is copied into the output metadata folder for reproducibility.
- Downstream consumer publishes run metadata into TimescaleDB pipeline tables.

---

## 11. Security Basics

- Generated household/person data is synthetic only.
- No real names, phone numbers, addresses, or medical records are generated.
- Sensitive member information is represented as coarse categories, not patient-level details.
- Secrets are loaded from `.env`, not hardcoded.

---

## 12. CI/CD Expectations

- Unit tests validate timestamp parsing, schema validation, and rule threshold logic.
- CI should run generator smoke test with a small config.
- CI should verify generated JSONL can pass Pydantic validation.
- CI should run dbt parse/test for the DuckDB project.
