.PHONY: generate quality infra-up init-db produce consume rules api export dbt test zip

generate:
	python -m app.generator.data_generator --config app/generator/config.yaml --output-dir data

quality:
	python -m app.generator.quality_report --data-dir data --output evidence/quality_report.json

infra-up:
	docker compose up -d timescaledb redpanda redpanda-console mosquitto minio createbuckets

init-db:
	docker compose exec -T timescaledb psql -U iaq_user -d iaq_db < app/db/schema.sql

produce:
	python -m app.services.stream_producer --input data/streaming/sensor_readings.jsonl --topic iaq.sensor_readings

consume:
	python -m app.services.stream_consumer

rules:
	python -m app.services.rule_engine

api:
	uvicorn app.services.dashboard_api:app --host 0.0.0.0 --port 8080

export:
	python -m app.services.export_minio --local-output data/lakehouse/bronze/raw_sensor_readings

dbt:
	cd dbt/iaq_analytics && DBT_PROFILES_DIR=. dbt run && DBT_PROFILES_DIR=. dbt test

test:
	python -m pytest app/tests

zip:
	cd .. && zip -r iaq-coursework.zip iaq-coursework -x 'iaq-coursework/.venv/*' 'iaq-coursework/data/*' 'iaq-coursework/.git/*'
