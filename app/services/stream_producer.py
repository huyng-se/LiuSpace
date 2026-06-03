from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path

from confluent_kafka import Producer
from tenacity import retry, stop_after_attempt, wait_exponential

from app.common.config import get_settings
from app.common.logging import configure_logging
from app.common.validation import SensorReading

LOGGER = logging.getLogger(__name__)


@retry(stop=stop_after_attempt(5), wait=wait_exponential(multiplier=1, min=1, max=10))
def _produce(producer: Producer, topic: str, key: str, value: str) -> None:
    producer.produce(topic, key=key, value=value.encode("utf-8"))
    producer.poll(0)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True, type=Path)
    parser.add_argument("--topic", default="iaq.sensor_readings")
    args = parser.parse_args()

    configure_logging()
    settings = get_settings()
    producer = Producer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "enable.idempotence": True,
        }
    )
    produced = 0

    with args.input.open("r", encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            raw = json.loads(line)
            reading = SensorReading.model_validate(raw)
            _produce(producer, args.topic, reading.event_id, json.dumps(raw))
            produced += 1
            if produced % 1000 == 0:
                LOGGER.info("Produced %s events", produced)

    producer.flush(30)
    LOGGER.info("Finished producing events=%s topic=%s", produced, args.topic)


if __name__ == "__main__":
    main()
