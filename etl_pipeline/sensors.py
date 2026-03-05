# etl_pipeline/sensors.py
from dagster import (
    sensor,
    RunRequest,
    SkipReason,
    SensorEvaluationContext,
)
from .jobs import etl_job
import sqlalchemy
import os
from dotenv import load_dotenv

load_dotenv()



# ─────────────────────────────────────────
# Sensor 1 — Detects new rows in Neon DB
# ─────────────────────────────────────────
@sensor(
    job=etl_job,
    minimum_interval_seconds=30,
    description="Fires when new orders appear in source database",
)
def new_orders_sensor(context: SensorEvaluationContext):

    last_count = int(context.cursor or "0")

    try:
        engine = sqlalchemy.create_engine(
            os.getenv("SOURCE_DB_CONN"),
            connect_args={"sslmode": "require"},
            pool_pre_ping=True,
        )
        with engine.connect() as conn:
            result = conn.execute(
                sqlalchemy.text("SELECT COUNT(*) FROM raw_orders")
            )
            current_count = result.scalar()

    except Exception as e:
        yield SkipReason(f"Could not connect to database: {str(e)}")
        return

    if current_count > last_count:
        new_rows = current_count - last_count
        context.log.info(f"Detected {new_rows} new orders! Triggering ETL...")
        context.update_cursor(str(current_count))
        yield RunRequest(
            run_key=f"new_orders_{current_count}",
            run_config={},
            tags={"trigger": "sensor", "new_rows": str(new_rows)},
        )
    else:
        yield SkipReason(f"No new orders. Current count: {current_count}")


# ─────────────────────────────────────────
# Sensor 2 — Detects new CSV files
# ─────────────────────────────────────────
@sensor(
    job=etl_job,
    minimum_interval_seconds=10,
    description="Fires when a new CSV file appears in data/incoming/",
)
def new_file_sensor(context: SensorEvaluationContext):

    incoming_dir = "data/incoming"
    os.makedirs(incoming_dir, exist_ok=True)

    csv_files = [
        f for f in os.listdir(incoming_dir)
        if f.endswith(".csv")
    ]

    if not csv_files:
        yield SkipReason("No new CSV files found in data/incoming/")
        return

    for filename in csv_files:
        context.log.info(f"Found new file: {filename} - triggering ETL")
        yield RunRequest(
            run_key=filename,
            run_config={},
            tags={"source_file": filename},
        )