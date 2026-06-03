from datetime import datetime, timezone

import pytest

from app.common.validation import SensorReading


def _base_event() -> dict:
    return {
        "event_id": "evt_test_123456",
        "event_type": "sensor_reading",
        "event_timestamp": datetime(2026, 6, 1, tzinfo=timezone.utc),
        "created_ts": datetime(2026, 6, 1, 0, 1, tzinfo=timezone.utc),
        "household_id": "hh_001",
        "room_id": "room_001",
        "device_id": "dev_001",
        "firmware_version": "2.0.0",
        "pm25": 12.5,
        "source": "test",
    }


def test_valid_sensor_reading() -> None:
    reading = SensorReading.model_validate(_base_event())
    assert reading.event_id == "evt_test_123456"
    assert reading.is_late_arrival is True


def test_reject_out_of_range_metric() -> None:
    raw = _base_event()
    raw["pm25"] = -1
    with pytest.raises(ValueError):
        SensorReading.model_validate(raw)


def test_reject_all_air_metrics_missing() -> None:
    raw = _base_event()
    raw["pm25"] = None
    with pytest.raises(ValueError):
        SensorReading.model_validate(raw)
