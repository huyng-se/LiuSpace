from __future__ import annotations

import json
import logging

import paho.mqtt.client as mqtt
from confluent_kafka import Producer

from app.common.config import get_settings
from app.common.logging import configure_logging
from app.common.validation import SensorReading

LOGGER = logging.getLogger(__name__)


def main() -> None:
    configure_logging()
    settings = get_settings()
    producer = Producer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "enable.idempotence": True,
        }
    )

    def on_connect(client, userdata, flags, reason_code, properties=None):
        LOGGER.info("MQTT connected reason=%s", reason_code)
        client.subscribe("iaq/sensor_readings")

    def on_message(client, userdata, msg):
        try:
            raw = json.loads(msg.payload.decode("utf-8"))
            reading = SensorReading.model_validate(raw)
            producer.produce(
                "iaq.sensor_readings",
                key=reading.event_id,
                value=json.dumps(raw).encode("utf-8"),
            )
            producer.poll(0)
        except Exception as exc:
            LOGGER.exception("Failed MQTT message: %s", exc)

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(settings.mqtt_host, settings.mqtt_port, keepalive=60)
    client.loop_forever()


if __name__ == "__main__":
    main()
