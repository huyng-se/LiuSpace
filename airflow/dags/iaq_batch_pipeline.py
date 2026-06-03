from __future__ import annotations

import json
import subprocess
from datetime import datetime, timedelta
from pathlib import Path

from airflow.operators.python import PythonOperator

from airflow import DAG

PROJECT_DIR = Path("/opt/airflow/project")


def run_cmd(cmd: list[str], cwd: Path | None = None) -> None:
    result = subprocess.run(
        cmd, cwd=str(cwd or PROJECT_DIR), text=True, capture_output=True
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"Command failed: {' '.join(cmd)}\nSTDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}"
        )


def export_timescale_to_lakehouse() -> None:
    run_cmd(
        [
            "python",
            "-m",
            "app.services.export_minio",
            "--local-output",
            "data/lakehouse/bronze/raw_sensor_readings",
        ]
    )


def dbt_run() -> None:
    run_cmd(["dbt", "run"], cwd=PROJECT_DIR / "dbt/iaq_analytics")


def dbt_test() -> None:
    run_cmd(["dbt", "test"], cwd=PROJECT_DIR / "dbt/iaq_analytics")


def write_lineage_summary() -> None:
    evidence_dir = PROJECT_DIR / "evidence"
    evidence_dir.mkdir(exist_ok=True)
    lineage = {
        "generated_at": datetime.utcnow().isoformat() + "Z",
        "lineage": [
            {
                "from": "ops_iaq.sensor_readings",
                "to": "bronze.raw_sensor_readings",
                "job": "export_timescale_to_lakehouse",
            },
            {
                "from": "bronze.raw_sensor_readings",
                "to": "silver.stg_sensor_readings_clean",
                "job": "dbt_run",
            },
            {
                "from": "silver.stg_sensor_readings_clean",
                "to": "gold.fact_sensor_reading",
                "job": "dbt_run",
            },
            {
                "from": "gold.fact_sensor_reading",
                "to": "gold.obt_room_air_quality_daily",
                "job": "dbt_run",
            },
            {
                "from": "gold.fact_sensor_reading",
                "to": "gold.feat_room_air_quality_1h",
                "job": "dbt_run",
            },
        ],
    }
    (evidence_dir / "lineage_summary.json").write_text(
        json.dumps(lineage, indent=2), encoding="utf-8"
    )


with DAG(
    dag_id="iaq_batch_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule="*/30 * * * *",
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["iaq", "lakehouse", "dbt"],
) as dag:
    t1 = PythonOperator(
        task_id="export_timescale_to_lakehouse",
        python_callable=export_timescale_to_lakehouse,
    )
    t2 = PythonOperator(task_id="dbt_run", python_callable=dbt_run)
    t3 = PythonOperator(task_id="dbt_test", python_callable=dbt_test)
    t4 = PythonOperator(
        task_id="write_lineage_summary", python_callable=write_lineage_summary
    )

    t1 >> t2 >> t3 >> t4
