from __future__ import annotations

import json
import logging
from uuid import uuid4

import psycopg2
import psycopg2.extras
from confluent_kafka import Consumer, KafkaException

from app.common.config import get_settings
from app.common.logging import configure_logging
from app.common.validation import SensorReading

LOGGER = logging.getLogger(__name__)

INSERT_SQL = """
INSERT INTO ops_iaq.sensor_readings (
    event_id, event_type, event_timestamp, created_ts, household_id, room_id, device_id,
    firmware_version, pm25, pm10, co2, voc, voc_index, co, no2, temperature, humidity,
    battery_level, signal_strength, source, raw_payload, is_late_arrival
) VALUES (
    %(event_id)s, %(event_type)s, %(event_timestamp)s, %(created_ts)s, %(household_id)s,
    %(room_id)s, %(device_id)s, %(firmware_version)s, %(pm25)s, %(pm10)s, %(co2)s,
    %(voc)s, %(voc_index)s, %(co)s, %(no2)s, %(temperature)s, %(humidity)s,
    %(battery_level)s, %(signal_strength)s, %(source)s, %(raw_payload)s, %(is_late_arrival)s
)
ON CONFLICT (event_id, event_timestamp) DO UPDATE SET
    created_ts = EXCLUDED.created_ts,
    raw_payload = EXCLUDED.raw_payload,
    is_late_arrival = EXCLUDED.is_late_arrival
WHERE ops_iaq.sensor_readings.created_ts <= EXCLUDED.created_ts;
"""

QUARANTINE_SQL = """
INSERT INTO dq_iaq.quarantine_records (quarantine_id, source_name, raw_payload, error_message)
VALUES (%s, %s, %s, %s);
"""


def _insert_reading(conn, reading: SensorReading, raw: dict) -> None:
    payload = reading.model_dump()
    payload["event_timestamp"] = reading.event_timestamp
    payload["created_ts"] = reading.created_ts
    payload["raw_payload"] = psycopg2.extras.Json(raw)
    payload["is_late_arrival"] = reading.is_late_arrival
    with conn.cursor() as cur:
        cur.execute(INSERT_SQL, payload)


def _quarantine(conn, raw: dict, error: Exception) -> None:
    with conn.cursor() as cur:
        cur.execute(
            QUARANTINE_SQL,
            (
                f"q_{uuid4().hex}",
                "kafka:iaq.sensor_readings",
                psycopg2.extras.Json(raw),
                str(error),
            ),
        )


def main() -> None:
    configure_logging()
    settings = get_settings()
    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": "iaq-stream-consumer",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe(["iaq.sensor_readings"])
    conn = psycopg2.connect(settings.postgres_dsn)
    conn.autocommit = False

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())
            raw = {}
            try:
                raw = json.loads(msg.value().decode("utf-8"))
                reading = SensorReading.model_validate(raw)
                _insert_reading(conn, reading, raw)
                conn.commit()
                consumer.commit(msg)
            except Exception as exc:
                conn.rollback()
                LOGGER.exception("Failed to process message: %s", exc)
                try:
                    _quarantine(
                        conn,
                        raw
                        or {"raw_value": msg.value().decode("utf-8", errors="replace")},
                        exc,
                    )
                    conn.commit()
                    consumer.commit(msg)
                except Exception:
                    conn.rollback()
                    raise
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()
