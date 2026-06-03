from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator, model_validator

METRIC_RANGES: dict[str, tuple[float, float]] = {
    "pm25": (0.0, 1000.0),
    "pm10": (0.0, 1500.0),
    "co2": (250.0, 10000.0),
    "voc": (0.0, 5000.0),
    "voc_index": (0.0, 500.0),
    "co": (0.0, 100.0),
    "no2": (0.0, 1000.0),
    "temperature": (-10.0, 60.0),
    "humidity": (0.0, 100.0),
    "battery_level": (0.0, 100.0),
    "signal_strength": (-120.0, -10.0),
}


class SensorReading(BaseModel):
    event_id: str = Field(min_length=8)
    event_type: Literal["sensor_reading"] = "sensor_reading"
    event_timestamp: datetime
    created_ts: datetime
    household_id: str = Field(min_length=3)
    room_id: str = Field(min_length=3)
    device_id: str = Field(min_length=3)
    firmware_version: str
    pm25: float | None = None
    pm10: float | None = None
    co2: float | None = None
    voc: float | None = None
    voc_index: float | None = None
    co: float | None = None
    no2: float | None = None
    temperature: float | None = None
    humidity: float | None = None
    battery_level: float | None = None
    signal_strength: float | None = None
    source: str = "simulator"
    ingest_hint: dict[str, Any] | None = None

    @field_validator("event_timestamp", "created_ts")
    @classmethod
    def ensure_timezone(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)

    @model_validator(mode="after")
    def validate_metric_ranges(self) -> "SensorReading":
        for metric, (low, high) in METRIC_RANGES.items():
            value = getattr(self, metric)
            if value is not None and not (low <= value <= high):
                raise ValueError(f"{metric} out of range: {value}")
        if all(
            getattr(self, metric) is None
            for metric in ["pm25", "pm10", "co2", "voc", "co", "no2"]
        ):
            raise ValueError("at least one air-quality metric must be present")
        return self

    @property
    def is_late_arrival(self) -> bool:
        return self.created_ts > self.event_timestamp


def parse_sensor_reading(raw: dict[str, Any]) -> SensorReading:
    return SensorReading.model_validate(raw)
