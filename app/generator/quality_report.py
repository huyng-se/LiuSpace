from __future__ import annotations

import argparse
import json
from datetime import datetime
from pathlib import Path
from typing import Any

import pandas as pd

from app.common.logging import configure_logging


def _load_jsonl(path: Path) -> pd.DataFrame:
    rows: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as f:
        for line in f:
            if line.strip():
                rows.append(json.loads(line))
    return pd.DataFrame(rows)


def build_report(data_dir: Path) -> dict[str, Any]:
    offline = data_dir / "offline"
    stream_path = data_dir / "streaming" / "sensor_readings.jsonl"
    households = pd.read_parquet(offline / "households.parquet")
    rooms = pd.read_parquet(offline / "rooms.parquet")
    devices = pd.read_parquet(offline / "devices.parquet")
    sensors = pd.read_parquet(offline / "sensors.parquet")
    readings = _load_jsonl(stream_path)

    readings["event_timestamp_dt"] = pd.to_datetime(
        readings["event_timestamp"], utc=True
    )
    readings["created_ts_dt"] = pd.to_datetime(readings["created_ts"], utc=True)

    duplicate_events = int(readings.duplicated("event_id").sum())
    late_count = int((readings["created_ts_dt"] > readings["event_timestamp_dt"]).sum())
    pm25_warning_count = int((readings["pm25"].fillna(0) >= 35).sum())
    pm25_critical_count = int((readings["pm25"].fillna(0) >= 75).sum())
    out_of_order_count = int(
        (readings["event_timestamp_dt"].diff().dt.total_seconds().fillna(0) < 0).sum()
    )

    metric_cols = [
        "pm25",
        "pm10",
        "co2",
        "voc",
        "voc_index",
        "co",
        "no2",
        "temperature",
        "humidity",
    ]
    null_rates = {
        col: round(float(readings[col].isna().mean()), 6)
        for col in metric_cols
        if col in readings
    }

    before_voc_index = (
        readings[readings["firmware_version"].str.startswith("1.")]["voc_index"]
        .isna()
        .mean()
    )
    after_voc_index = (
        readings[readings["firmware_version"].str.startswith("2.")]["voc_index"]
        .notna()
        .mean()
    )

    return {
        "generated_at": datetime.utcnow().isoformat() + "Z",
        "counts": {
            "households": int(len(households)),
            "rooms": int(len(rooms)),
            "devices": int(len(devices)),
            "sensors": int(len(sensors)),
            "stream_events": int(len(readings)),
            "unique_stream_event_ids": int(readings["event_id"].nunique()),
        },
        "skew": {
            "city_distribution_pct": (
                households["city"].value_counts(normalize=True).mul(100).round(2)
            ).to_dict(),
            "room_type_distribution_pct": (
                rooms["room_type"].value_counts(normalize=True).mul(100).round(2)
            ).to_dict(),
        },
        "duplicates": {
            "duplicate_event_rows": duplicate_events,
            "duplicate_rate": round(duplicate_events / max(1, len(readings)), 6),
        },
        "late_arrivals": {
            "late_count": late_count,
            "late_rate": round(late_count / max(1, len(readings)), 6),
        },
        "out_of_order": {
            "approx_out_of_order_count": out_of_order_count,
            "approx_out_of_order_rate": round(
                out_of_order_count / max(1, len(readings)), 6
            ),
        },
        "null_rates": null_rates,
        "incidents": {
            "pm25_warning_count": pm25_warning_count,
            "pm25_warning_rate": round(pm25_warning_count / max(1, len(readings)), 6),
            "pm25_critical_count": pm25_critical_count,
            "pm25_critical_rate": round(pm25_critical_count / max(1, len(readings)), 6),
        },
        "schema_evolution": {
            "firmware_1_voc_index_null_rate": round(float(before_voc_index), 6)
            if pd.notna(before_voc_index)
            else None,
            "firmware_2_voc_index_present_rate": round(float(after_voc_index), 6)
            if pd.notna(after_voc_index)
            else None,
        },
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()

    configure_logging()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    report = build_report(args.data_dir)
    args.output.write_text(
        json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    print(json.dumps(report, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
