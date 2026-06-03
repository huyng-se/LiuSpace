from __future__ import annotations

import argparse
import json
import logging
import random
import shutil
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

import numpy as np
import pandas as pd
import yaml
from pydantic import BaseModel, Field, model_validator

from app.common.logging import configure_logging
from app.common.validation import SensorReading

LOGGER = logging.getLogger(__name__)


class GeneratorConfig(BaseModel):
    n_households: int = Field(gt=0, le=100_000)
    rooms_per_household_min: int = Field(gt=0)
    rooms_per_household_max: int = Field(gt=0)
    days_history: int = Field(gt=0, le=3650)
    stream_minutes: int = Field(gt=0, le=60 * 24 * 7)
    base_events_per_min: int = Field(gt=0, le=20_000)
    burst_multiplier: int = Field(gt=1, le=100)
    burst_windows: list[str]
    late_arrival_rate: float = Field(ge=0, le=1)
    late_delay_min_max: tuple[int, int]
    out_of_order_rate: float = Field(ge=0, le=1)
    duplicate_rate_stream: float = Field(ge=0, le=1)
    missing_metric_rate: float = Field(ge=0, le=1)
    calibration_drift_rate: float = Field(ge=0, le=1)
    schema_change_date: str
    random_seed: int

    @model_validator(mode="after")
    def validate_ranges(self) -> "GeneratorConfig":
        if self.rooms_per_household_min > self.rooms_per_household_max:
            raise ValueError(
                "rooms_per_household_min must be <= rooms_per_household_max"
            )
        if self.late_delay_min_max[0] > self.late_delay_min_max[1]:
            raise ValueError("late_delay_min_max min must be <= max")
        return self


@dataclass(frozen=True)
class GeneratedData:
    households: pd.DataFrame
    rooms: pd.DataFrame
    devices: pd.DataFrame
    sensors: pd.DataFrame
    household_profiles: pd.DataFrame
    external_weather_aqi: pd.DataFrame
    readings: list[dict[str, Any]]


def _load_config(path: Path) -> GeneratorConfig:
    with path.open("r", encoding="utf-8") as f:
        raw = yaml.safe_load(f)
    return GeneratorConfig.model_validate(raw)


def _choice_weighted(
    rng: np.random.Generator, values: list[str], weights: list[float], size: int
) -> list[str]:
    return rng.choice(values, p=np.array(weights) / sum(weights), size=size).tolist()


def _in_burst_window(ts: datetime, windows: list[str]) -> bool:
    hhmm = ts.strftime("%H:%M")
    return any(start <= hhmm <= end for start, end in (w.split("-") for w in windows))


def _maybe_none(rng: np.random.Generator, value: float, rate: float) -> float | None:
    return None if rng.random() < rate else round(float(value), 3)


def generate(config: GeneratorConfig) -> GeneratedData:
    rng = np.random.default_rng(config.random_seed)
    random.seed(config.random_seed)
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    start_history = now - timedelta(days=config.days_history)
    schema_change_ts = datetime.fromisoformat(config.schema_change_date).replace(
        tzinfo=timezone.utc
    )

    cities = _choice_weighted(
        rng,
        ["HCMC", "Hanoi", "Da Nang", "Can Tho", "Hai Phong"],
        [0.65, 0.18, 0.08, 0.05, 0.04],
        config.n_households,
    )
    households = []
    profiles = []
    for i in range(config.n_households):
        household_id = f"hh_{i:06d}"
        has_sensitive = bool(rng.random() < 0.45)
        households.append(
            {
                "household_id": household_id,
                "city": cities[i],
                "district": f"district_{int(rng.integers(1, 25)):02d}",
                "home_type": rng.choice(
                    ["apartment", "house", "townhouse"], p=[0.6, 0.25, 0.15]
                ),
                "has_sensitive_member": has_sensitive,
                "created_ts": now,
            }
        )
        profiles.append(
            {
                "household_id": household_id,
                "sensitive_group": rng.choice(
                    ["young_child", "elderly", "asthma", "chronic_sinusitis", "none"],
                    p=[0.22, 0.12, 0.12, 0.10, 0.44],
                ),
                "cleaning_frequency": rng.choice(
                    ["daily", "weekly", "irregular"], p=[0.35, 0.5, 0.15]
                ),
                "cooking_style": rng.choice(
                    ["light", "normal", "heavy_frying"], p=[0.25, 0.55, 0.20]
                ),
                "created_ts": now,
            }
        )

    room_rows = []
    device_rows = []
    sensor_rows = []
    sensor_types = {
        "pm25": "ug/m3",
        "pm10": "ug/m3",
        "co2": "ppm",
        "voc": "ppb",
        "co": "ppm",
        "no2": "ppb",
        "temperature": "celsius",
        "humidity": "percent",
    }
    room_counter = 0
    device_counter = 0
    for hh in households:
        n_rooms = int(
            rng.integers(
                config.rooms_per_household_min, config.rooms_per_household_max + 1
            )
        )
        room_types = rng.choice(
            ["bedroom", "baby_room", "living_room", "kitchen", "office"],
            size=n_rooms,
            p=[0.32, 0.13, 0.25, 0.22, 0.08],
        )
        for rt in room_types:
            room_id = f"room_{room_counter:07d}"
            room_counter += 1
            room_rows.append(
                {
                    "room_id": room_id,
                    "household_id": hh["household_id"],
                    "room_type": rt,
                    "floor": int(rng.integers(1, 4)),
                    "area_m2": round(float(rng.normal(22, 8)), 2),
                    "ventilation_type": rng.choice(
                        ["natural", "mechanical", "mixed"], p=[0.45, 0.25, 0.30]
                    ),
                    "created_ts": now,
                }
            )
            device_id = f"dev_{device_counter:07d}"
            device_counter += 1
            firmware = (
                "2.0.0" if now >= schema_change_ts and rng.random() < 0.55 else "1.4.2"
            )
            device_rows.append(
                {
                    "device_id": device_id,
                    "household_id": hh["household_id"],
                    "room_id": room_id,
                    "device_model": rng.choice(
                        ["iaq-mini", "iaq-plus", "iaq-pro"], p=[0.45, 0.40, 0.15]
                    ),
                    "firmware_version": firmware,
                    "installed_ts": start_history
                    + timedelta(days=float(rng.uniform(0, config.days_history))),
                    "is_active": bool(rng.random() > 0.03),
                    "created_ts": now,
                }
            )
            for st, unit in sensor_types.items():
                sensor_rows.append(
                    {
                        "sensor_id": f"sensor_{device_id}_{st}",
                        "device_id": device_id,
                        "sensor_type": st,
                        "unit": unit,
                        "calibration_ts": now
                        - timedelta(days=int(rng.integers(1, 180))),
                        "created_ts": now,
                    }
                )

    households_df = pd.DataFrame(households)
    rooms_df = pd.DataFrame(room_rows)
    devices_df = pd.DataFrame(device_rows)
    sensors_df = pd.DataFrame(sensor_rows)
    profiles_df = pd.DataFrame(profiles)

    weather_rows = []
    for city in sorted(set(cities)):
        for h in range(config.days_history * 24):
            event_ts = start_history + timedelta(hours=h)
            haze = rng.random() < 0.20
            outdoor_pm25 = max(3, rng.normal(28 if haze else 16, 8))
            weather_rows.append(
                {
                    "city": city,
                    "event_timestamp": event_ts,
                    "created_ts": event_ts + timedelta(minutes=5),
                    "outdoor_pm25": round(float(outdoor_pm25), 2),
                    "outdoor_aqi": int(min(300, max(10, outdoor_pm25 * 4))),
                    "temperature": round(float(rng.normal(30, 4)), 2),
                    "humidity": round(float(rng.normal(72, 12)), 2),
                    "weather_condition": rng.choice(
                        ["clear", "rain", "haze", "cloudy"], p=[0.35, 0.25, 0.20, 0.20]
                    ),
                    "event_date": event_ts.date().isoformat(),
                }
            )
    weather_df = pd.DataFrame(weather_rows)

    active_devices = devices_df[devices_df["is_active"]].merge(
        rooms_df[["room_id", "room_type"]], on="room_id"
    )
    device_records = active_devices.to_dict("records")
    readings: list[dict[str, Any]] = []
    stream_start = now.replace(hour=0, minute=0) - timedelta(days=1)

    for minute in range(config.stream_minutes):
        base_ts = stream_start + timedelta(minutes=minute)
        count = config.base_events_per_min * (
            config.burst_multiplier
            if _in_burst_window(base_ts, config.burst_windows)
            else 1
        )
        for _ in range(count):
            dev = random.choice(device_records)
            is_burst = (
                _in_burst_window(base_ts, config.burst_windows)
                or dev["room_type"] == "kitchen"
                and rng.random() < 0.12
            )
            drift_multiplier = 1.0 + (
                rng.uniform(0.05, 0.25)
                if rng.random() < config.calibration_drift_rate
                else 0.0
            )
            pm25_base = (
                rng.normal(42 if is_burst else 15, 10 if is_burst else 5)
                * drift_multiplier
            )
            pm10_base = pm25_base * rng.uniform(1.4, 2.2)
            co2_base = rng.normal(
                1100 if dev["room_type"] in ["bedroom", "baby_room"] else 750, 180
            )
            voc_base = rng.normal(450 if is_burst else 160, 80)
            event_ts = base_ts + timedelta(seconds=int(rng.integers(0, 60)))
            late = rng.random() < config.late_arrival_rate
            delay = (
                int(
                    rng.integers(
                        config.late_delay_min_max[0], config.late_delay_min_max[1] + 1
                    )
                )
                if late
                else int(rng.integers(0, 3))
            )
            created_ts = event_ts + timedelta(minutes=delay)
            firmware = dev["firmware_version"]
            event = {
                "event_id": f"evt_{uuid4().hex}",
                "event_type": "sensor_reading",
                "event_timestamp": event_ts.isoformat(),
                "created_ts": created_ts.isoformat(),
                "household_id": dev["household_id"],
                "room_id": dev["room_id"],
                "device_id": dev["device_id"],
                "firmware_version": firmware,
                "pm25": _maybe_none(rng, max(0, pm25_base), config.missing_metric_rate),
                "pm10": _maybe_none(rng, max(0, pm10_base), config.missing_metric_rate),
                "co2": _maybe_none(rng, max(300, co2_base), config.missing_metric_rate),
                "voc": _maybe_none(rng, max(0, voc_base), config.missing_metric_rate),
                "voc_index": _maybe_none(
                    rng, min(500, max(0, voc_base / 10)), config.missing_metric_rate
                )
                if firmware.startswith("2.")
                else None,
                "co": _maybe_none(
                    rng,
                    max(0, rng.normal(1.0 if is_burst else 0.3, 0.25)),
                    config.missing_metric_rate,
                ),
                "no2": _maybe_none(
                    rng,
                    max(0, rng.normal(28 if is_burst else 12, 5)),
                    config.missing_metric_rate,
                ),
                "temperature": _maybe_none(
                    rng, rng.normal(29, 2.5), config.missing_metric_rate
                ),
                "humidity": _maybe_none(
                    rng,
                    min(100, max(30, rng.normal(70, 10))),
                    config.missing_metric_rate,
                ),
                "battery_level": _maybe_none(
                    rng, min(100, max(0, rng.normal(72, 18))), 0.005
                ),
                "signal_strength": _maybe_none(
                    rng, min(-20, max(-110, rng.normal(-67, 12))), 0.005
                ),
                "source": "simulator",
                "ingest_hint": {
                    "late": late,
                    "burst": bool(is_burst),
                    "drift_applied": drift_multiplier > 1.0,
                },
            }
            SensorReading.model_validate(event)
            readings.append(event)
            if rng.random() < config.duplicate_rate_stream:
                dup = dict(event)
                dup["created_ts"] = (
                    created_ts + timedelta(minutes=int(rng.integers(1, 4)))
                ).isoformat()
                dup["ingest_hint"] = {**event["ingest_hint"], "duplicate": True}
                readings.append(dup)

    # Approximate out-of-order arrival by swapping neighboring records.
    for idx in range(len(readings) - 1):
        if rng.random() < config.out_of_order_rate:
            readings[idx], readings[idx + 1] = readings[idx + 1], readings[idx]

    return GeneratedData(
        households_df,
        rooms_df,
        devices_df,
        sensors_df,
        profiles_df,
        weather_df,
        readings,
    )


def write_outputs(data: GeneratedData, config_path: Path, output_dir: Path) -> None:
    offline_dir = output_dir / "offline"
    streaming_dir = output_dir / "streaming"
    metadata_dir = output_dir / "metadata"
    for d in [offline_dir, streaming_dir, metadata_dir]:
        d.mkdir(parents=True, exist_ok=True)

    data.households.to_parquet(offline_dir / "households.parquet", index=False)
    data.rooms.to_parquet(offline_dir / "rooms.parquet", index=False)
    data.devices.to_parquet(offline_dir / "devices.parquet", index=False)
    data.sensors.to_parquet(offline_dir / "sensors.parquet", index=False)
    data.household_profiles.to_parquet(
        offline_dir / "household_profiles.parquet", index=False
    )
    data.external_weather_aqi.to_parquet(
        offline_dir / "external_weather_aqi.parquet", index=False
    )

    stream_file = streaming_dir / "sensor_readings.jsonl"
    with stream_file.open("w", encoding="utf-8") as f:
        for event in data.readings:
            f.write(json.dumps(event, ensure_ascii=False) + "\n")

    shutil.copy2(config_path, metadata_dir / "generator_config.yaml")
    LOGGER.info(
        "Generated outputs offline_dir=%s streaming_file=%s events=%s",
        offline_dir,
        stream_file,
        len(data.readings),
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--output-dir", required=True, type=Path)
    args = parser.parse_args()

    configure_logging()
    config = _load_config(args.config)
    generated = generate(config)
    write_outputs(generated, args.config, args.output_dir)


if __name__ == "__main__":
    main()
