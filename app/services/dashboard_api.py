from __future__ import annotations

import psycopg2
import psycopg2.extras
from fastapi import FastAPI, HTTPException

from app.common.config import get_settings

app = FastAPI(title="Indoor Air Quality Dashboard API", version="0.1.0")


def _query(sql: str, params: tuple = ()) -> list[dict]:
    settings = get_settings()
    try:
        with psycopg2.connect(settings.postgres_dsn) as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(sql, params)
                return [dict(row) for row in cur.fetchall()]
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.get("/rooms/latest")
def latest_room_readings(limit: int = 50) -> list[dict]:
    return _query(
        """
        SELECT DISTINCT ON (room_id)
            room_id, household_id, device_id, event_timestamp, pm25, pm10, co2, voc,
            temperature, humidity, battery_level, signal_strength
        FROM ops_iaq.sensor_readings
        ORDER BY room_id, event_timestamp DESC
        LIMIT %s
        """,
        (limit,),
    )


@app.get("/rooms/{room_id}/history")
def room_history(room_id: str, limit: int = 200) -> list[dict]:
    return _query(
        """
        SELECT event_timestamp, pm25, pm10, co2, voc, temperature, humidity
        FROM ops_iaq.sensor_readings
        WHERE room_id = %s
        ORDER BY event_timestamp DESC
        LIMIT %s
        """,
        (room_id, limit),
    )


@app.get("/incidents/recent")
def recent_incidents(limit: int = 100) -> list[dict]:
    return _query(
        """
        SELECT rule_evaluation_id, event_id, rule_id, household_id, room_id, metric_name,
               metric_value, threshold, severity, created_ts
        FROM ops_iaq.rule_evaluations
        WHERE triggered = true
        ORDER BY created_ts DESC
        LIMIT %s
        """,
        (limit,),
    )
