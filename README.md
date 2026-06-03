# LiuSpace

The MVP system simulates indoor air-quality sensors, ingests streaming readings through MQTT / Redpanda, stores operational time-series in TimescaleDB, evaluates safety rules, emits notifications / device commands, and builds analytical Bronze/Silver/Gold/Feature datasets with MinIO + DuckDB/dbt.

> Medical boundary: this coursework system provides environmental suggestions only. It does not diagnose, treat, or replace professional medical advice.

## Architecture MVP

```text
Sensor Generator / Sensor Simulator
        ↓
      MQTT ─────────────┐
        ↓               │
 MQTT Ingestion Service │
        ↓               │
      Kafka ◄───────────┘
        ↓
 ┌──────────────────────────────┐
 │ Python Stream Consumer        │
 │ - validate schema             │
 │ - normalize timestamp         │
 │ - deduplicate                 │
 │ - write operational readings  │
 └──────────────┬───────────────┘
                ↓
          TimescaleDB
                ↓
           Dashboard API

Kafka
  ↓
Rule Engine
  ↓
Rule Evaluation Events
  ↓
Notification / Device Command tables

TimescaleDB export / Generated offline data
  ↓
MinIO + local lakehouse folders
  ↓
Airflow / DuckDB / dbt
  ↓
Bronze → Silver → Gold → Feature tables
```

## Repository Layout

```text
docs/
  01_data_generator.md
  02_schema_design.md
app/
  common/                 Shared config, validation, logging
  generator/              Offline + streaming data generator and quality report
  services/               MQTT ingestor, Redpanda producer/consumer, rule engine, API, export job
  db/schema.sql           TimescaleDB operational schema
  rules/rules.yaml        Rule engine config
airflow/dags/             Batch orchestration DAG
dbt/iaq_analytics/        DuckDB/dbt transformations
infra/mosquitto/          MQTT broker config
data/                     Generated data and local lakehouse outputs
evidence/                 Sample run artifacts
```

## Quick Start

### 1. Prepare environment

```bash
uv venv
source .venv/bin/activate
uv pip install -r requirements.txt
```

### 2. Generate offline and streaming datasets

```bash
python -m app.generator.data_generator --config app/generator/config.yaml --output-dir data

python -m app.generator.quality_report --data-dir data --output evidence/quality_report.json
```

Expected outputs:

```text
data/offline/*.parquet
data/streaming/sensor_readings.jsonl
evidence/quality_report.json
```

### 3. Start infrastructure

```bash
docker compose up -d timescaledb redpanda redpanda-console mosquitto minio createbuckets
```

Initialize TimescaleDB schema:

```bash
docker compose exec -T timescaledb psql -U iaq_user -d iaq_db < app/db/schema.sql
```

If a previous TimescaleDB init failed, the `timescale-data` volume may keep a partially created database and Docker will not rerun `/docker-entrypoint-initdb.d` automatically. Re-run the schema command above after updating the SQL, or reset the DB volume for a clean init:

```bash
docker compose down
docker volume rm liuspace_timescale-data
docker compose up -d timescaledb
```

### 4. Produce events and consume them

Produce generated JSONL stream into Kafka:

```bash
python -m app.services.stream_producer --input data/streaming/sensor_readings.jsonl --topic iaq.sensor_readings
```

Run operational consumer:

```bash
python -m app.services.stream_consumer
```

Run rule engine in another terminal:

```bash
python -m app.services.rule_engine
```

### 5. Run dashboard API

```bash
uvicorn app.services.dashboard_api:app --host 0.0.0.0 --port 8080
```

Open:

```text
http://localhost:8080/health

http://localhost:8080/rooms/latest

http://localhost:8080/incidents/recent
```

### 6. Batch export + dbt models

Export operational TimescaleDB readings to local lakehouse and MinIO:

```bash
python -m app.services.export_minio --local-output data/lakehouse/bronze/raw_sensor_readings
```

Run dbt with DuckDB:

```bash
cd dbt/iaq_analytics
DBT_PROFILES_DIR=. dbt deps || true
DBT_PROFILES_DIR=. dbt run
DBT_PROFILES_DIR=. dbt test
```

## Docker Compose Profiles

Core infra:

```bash
docker compose up -d timescaledb redpanda redpanda-console mosquitto minio createbuckets
```

App services:

```bash
docker compose --profile app up -d stream-consumer rule-engine dashboard-api
```

Optional Airflow local runner:

```bash
docker compose --profile airflow up -d airflow
```

## Security Notes

- `.env.example` is safe to commit; real `.env` must not be committed.
- Dashboard API is unauthenticated in local MVP only. Production should add JWT/OIDC, RBAC, TLS, network policies, and secret manager integration.

## CI/CD Intent

`.github/workflows/ci.yml` runs Python tests, lint-style compile checks, and dbt parse/test checks. Docker image build can be added as a protected branch gate.


## Technical Architecture Overview

```mermaid
flowchart LR
    classDef source fill:#FFF2CC,stroke:#D6B656,color:#1F2937,stroke-width:1px
    classDef realtime fill:#DAE8FC,stroke:#6C8EBF,color:#1F2937,stroke-width:1px
    classDef storage fill:#E1D5E7,stroke:#9673A6,color:#1F2937,stroke-width:1px
    classDef action fill:#F8CECC,stroke:#B85450,color:#1F2937,stroke-width:1px
    classDef batch fill:#D5E8D4,stroke:#82B366,color:#1F2937,stroke-width:1px
    classDef serving fill:#FFE6CC,stroke:#D79B00,color:#1F2937,stroke-width:1px

    subgraph Edge["1. Edge & Sources"]
        SENSOR["Indoor Sensors / Simulator\nPM2.5, PM10, CO2, VOC, Temp, Humidity"]:::source
        WEATHER["External Weather / AQI\nBatch Reference Data"]:::source
    end

    subgraph Ingestion["2. Realtime Ingestion"]
        MQTT["Mosquitto MQTT Broker"]:::realtime
        INGESTOR["MQTT Ingestor\napp.services.mqtt_ingestor"]:::realtime
        KAFKA["Redpanda / Kafka\nEvent Backbone"]:::realtime
    end

    subgraph Operations["3. Operational Processing"]
        CONSUMER["Stream Consumer\nvalidate, normalize, dedup"]:::realtime
        TSDB[("TimescaleDB\nOperational Time-Series Store")]:::storage
        API["FastAPI Dashboard API"]:::serving
        DASH["Dashboard / Monitoring UI"]:::serving
    end

    subgraph Rules["4. Rule Engine & Actions"]
        RULE["Rule Engine\nPM2.5 / CO2 / VOC / Humidity Rules"]:::action
        NOTIFY["Notification Service"]:::action
        COMMAND["Device Command Service\nAir Purifier / Ventilation"]:::action
    end

    subgraph Analytics["5. Lakehouse Analytics"]
        MINIO[("MinIO Bronze\nRaw Parquet / JSONL Objects")]:::storage
        AIRFLOW["Airflow DAGs\nBatch Orchestration"]:::batch
        DBT["DuckDB + dbt\nSilver / Gold Transformations"]:::batch
        GOLD["Gold + Feature Tables\nOBT, incidents, exposure, device health"]:::batch
        INSIGHT["Insights / Reports\nCoursework Evidence"]:::serving
    end

    SENSOR --> MQTT --> INGESTOR --> KAFKA
    SENSOR -. JSONL replay .-> KAFKA
    WEATHER --> MINIO

    KAFKA --> CONSUMER --> TSDB --> API --> DASH
    KAFKA --> RULE
    RULE --> NOTIFY --> TSDB
    RULE --> COMMAND --> TSDB
    RULE --> TSDB

    KAFKA --> MINIO
    TSDB --> MINIO
    MINIO --> AIRFLOW --> DBT --> GOLD --> INSIGHT
```

## Realtime Sequence Flow

```mermaid
sequenceDiagram
    autonumber
    participant Sensor as Sensor / Simulator
    participant MQTT as Mosquitto MQTT
    participant Ingestor as MQTT Ingestor
    participant Kafka as Redpanda Kafka
    participant Consumer as Stream Consumer
    participant Rule as Rule Engine
    participant DB as TimescaleDB
    participant Notify as Notification Service
    participant Device as Device Command Service
    participant API as Dashboard API

    Sensor->>MQTT: publish sensor reading
    MQTT->>Ingestor: subscribe readings
    Ingestor->>Kafka: produce iaq.sensor_readings

    Kafka->>Consumer: consume iaq.sensor_readings
    Consumer->>Consumer: validate schema, normalize timestamp, deduplicate
    Consumer->>DB: insert sensor_readings

    Kafka->>Rule: consume iaq.sensor_readings
    Rule->>Rule: evaluate air-quality rules

    alt rule matched
        Rule->>DB: persist rule_evaluations / incidents
        Rule->>Notify: create user notification
        Rule->>Device: create device command
        Notify->>DB: persist notification status
        Device->>DB: persist command status
    else no rule matched
        Rule->>DB: persist normal evaluation summary
    end

    API->>DB: query latest readings and incidents
    DB-->>API: return operational data
```

## Batch Lineage Flow

```mermaid
flowchart LR
    subgraph Sources["Sources"]
        K["Kafka Topics\niaq.sensor_readings / rule_evaluations"]
        T["TimescaleDB\nOperational Tables"]
        W["External Weather / AQI"]
    end

    subgraph Bronze["Bronze - Raw Lakehouse"]
        B1["raw_sensor_readings"]
        B2["raw_rule_evaluations"]
        B3["raw_device_commands"]
        B4["raw_notifications"]
        B5["raw_external_weather_aqi"]
    end

    subgraph Silver["Silver - Clean & Standardized"]
        S1["stg_sensor_readings_clean"]
        S2["stg_rule_evaluation_events"]
        S3["stg_device_command_events"]
        S4["stg_notification_events"]
        S5["stg_external_weather_aqi"]
    end

    subgraph Gold["Gold - Business Ready"]
        D1["dim_household"]
        D2["dim_room"]
        D3["dim_device"]
        D4["dim_sensor"]
        F1["fact_sensor_reading"]
        F2["fact_air_quality_incident"]
        F3["fact_device_command"]
        O1["obt_room_air_quality_daily"]
    end

    subgraph Features["Feature / Insight Tables"]
        FE1["feat_room_air_quality_1h"]
        FE2["feat_room_air_quality_24h"]
        FE3["feat_household_exposure_7d"]
        FE4["feat_device_health"]
        FE5["feat_rule_effectiveness"]
    end

    K --> B1
    K --> B2
    K --> B3
    K --> B4
    T --> B1
    T --> B2
    T --> B3
    T --> B4
    W --> B5

    B1 --> S1
    B2 --> S2
    B3 --> S3
    B4 --> S4
    B5 --> S5

    S1 --> D1
    S1 --> D2
    S1 --> D3
    S1 --> D4
    S1 --> F1
    S2 --> F2
    S3 --> F3
    S1 --> O1
    S2 --> O1

    F1 --> FE1
    F1 --> FE2
    F1 --> FE3
    F2 --> FE5
    F3 --> FE4
    S5 --> FE1
    S5 --> FE2
```
