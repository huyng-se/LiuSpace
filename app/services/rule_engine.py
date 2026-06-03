from __future__ import annotations

import hashlib
import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import psycopg2
import psycopg2.extras
import yaml
from confluent_kafka import Consumer, KafkaException, Producer

from app.common.config import get_settings
from app.common.logging import configure_logging
from app.common.validation import SensorReading

LOGGER = logging.getLogger(__name__)

RULE_EVAL_SQL = """
INSERT INTO ops_iaq.rule_evaluations AS re (
    rule_evaluation_id, event_id, rule_id, household_id, room_id, device_id, metric_name,
    metric_value, threshold, operator, severity, triggered, recommended_actions
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (event_id, rule_id) DO UPDATE SET
    rule_evaluation_id = re.rule_evaluation_id
RETURNING rule_evaluation_id;
"""

NOTIFICATION_SQL = """
INSERT INTO ops_iaq.notifications (
    notification_id, rule_evaluation_id, household_id, room_id, severity, message
) VALUES (%s, %s, %s, %s, %s, %s)
ON CONFLICT (notification_id) DO NOTHING;
"""

COMMAND_SQL = """
INSERT INTO ops_iaq.device_commands (
    command_id, dedup_key, rule_evaluation_id, household_id, room_id, device_id,
    command_type, command_payload
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (dedup_key) DO NOTHING;
"""


def _load_rules(path: Path) -> list[dict]:
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    return raw["rules"]


def _compare(value: float, operator: str, threshold: float) -> bool:
    if operator == ">=":
        return value >= threshold
    if operator == ">":
        return value > threshold
    if operator == "<=":
        return value <= threshold
    if operator == "<":
        return value < threshold
    if operator == "==":
        return value == threshold
    raise ValueError(f"unsupported operator: {operator}")


def _dedup_key(*parts: str) -> str:
    return hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()


def _stable_id(prefix: str, *parts: str) -> str:
    return f"{prefix}_{_dedup_key(*parts)[:32]}"


def _evaluate(
    conn, producer: Producer, reading: SensorReading, raw: dict, rules: list[dict]
) -> None:
    for rule in rules:
        metric_name = rule["metric"]
        metric_value = getattr(reading, metric_name)
        if metric_value is None:
            continue
        triggered = _compare(
            float(metric_value), rule["operator"], float(rule["threshold"])
        )
        if not triggered:
            continue

        rule_evaluation_id = f"re_{uuid4().hex}"
        actions = rule.get("actions", [])
        with conn.cursor() as cur:
            cur.execute(
                RULE_EVAL_SQL,
                (
                    rule_evaluation_id,
                    reading.event_id,
                    rule["rule_id"],
                    reading.household_id,
                    reading.room_id,
                    reading.device_id,
                    metric_name,
                    float(metric_value),
                    float(rule["threshold"]),
                    rule["operator"],
                    rule["severity"],
                    True,
                    psycopg2.extras.Json(actions),
                ),
            )
            persisted_rule_evaluation_id = cur.fetchone()[0]

            if "notify_user" in actions:
                message = rule["message_template"].format(
                    room_id=reading.room_id, metric_value=round(float(metric_value), 2)
                )
                cur.execute(
                    NOTIFICATION_SQL,
                    (
                        _stable_id("ntf", persisted_rule_evaluation_id, "notify_user"),
                        persisted_rule_evaluation_id,
                        reading.household_id,
                        reading.room_id,
                        rule["severity"],
                        message,
                    ),
                )
            if "turn_on_air_purifier" in actions:
                dkey = _dedup_key(
                    persisted_rule_evaluation_id,
                    reading.device_id,
                    "turn_on_air_purifier",
                )
                cur.execute(
                    COMMAND_SQL,
                    (
                        f"cmd_{uuid4().hex}",
                        dkey,
                        persisted_rule_evaluation_id,
                        reading.household_id,
                        reading.room_id,
                        reading.device_id,
                        "turn_on_air_purifier",
                        psycopg2.extras.Json(
                            {"mode": "auto", "source_rule": rule["rule_id"]}
                        ),
                    ),
                )
        event = {
            "rule_evaluation_id": persisted_rule_evaluation_id,
            "event_id": reading.event_id,
            "rule_id": rule["rule_id"],
            "household_id": reading.household_id,
            "room_id": reading.room_id,
            "device_id": reading.device_id,
            "metric_name": metric_name,
            "metric_value": metric_value,
            "threshold": rule["threshold"],
            "operator": rule["operator"],
            "severity": rule["severity"],
            "triggered": True,
            "recommended_actions": actions,
            "created_ts": datetime.now(timezone.utc).isoformat(),
        }
        producer.produce(
            "iaq.rule_evaluations",
            key=persisted_rule_evaluation_id,
            value=json.dumps(event).encode("utf-8"),
        )


def main() -> None:
    configure_logging()
    settings = get_settings()
    rules = _load_rules(Path("app/rules/rules.yaml"))
    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": "iaq-rule-engine",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    producer = Producer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "enable.idempotence": True,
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
            try:
                raw = json.loads(msg.value().decode("utf-8"))
                reading = SensorReading.model_validate(raw)
                _evaluate(conn, producer, reading, raw, rules)
                conn.commit()
                producer.flush(5)
                consumer.commit(msg)
            except Exception as exc:
                conn.rollback()
                LOGGER.exception("Rule evaluation failed: %s", exc)
                consumer.commit(msg)
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()
