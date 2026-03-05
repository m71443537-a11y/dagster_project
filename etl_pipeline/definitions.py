# etl_pipeline/definitions.py
import os
from dotenv import load_dotenv
from dagster import Definitions
from .assets import (
    raw_orders,
    clean_orders,
    load_orders,
    orders_summary,
    check_no_nulls,
    check_positive_quantity,
)
from .resources import DatabaseResource
from .schedules import daily_etl_schedule, hourly_schedule
from .sensors import new_orders_sensor, new_file_sensor
from .jobs import etl_job

# ✅ load_dotenv works locally (reads .env)
# ✅ In cloud it does nothing (cloud injects env vars directly)
load_dotenv()

source_db_conn = os.getenv("SOURCE_DB_CONN")
target_db_conn = os.getenv("TARGET_DB_CONN")

if not source_db_conn:
    raise ValueError(
        "SOURCE_DB_CONN is not set! "
        "Locally: add it to .env file. "
        "Cloud: add it to Dagster Cloud Environment Variables."
    )
if not target_db_conn:
    raise ValueError(
        "TARGET_DB_CONN is not set! "
        "Locally: add it to .env file. "
        "Cloud: add it to Dagster Cloud Environment Variables."
    )

defs = Definitions(
    assets=[raw_orders, clean_orders, load_orders, orders_summary],
    asset_checks=[check_no_nulls, check_positive_quantity],
    resources={
        "source_db": DatabaseResource(connection_string=source_db_conn),
        "target_db": DatabaseResource(connection_string=target_db_conn),
    },
    schedules=[daily_etl_schedule, hourly_schedule],
    sensors=[new_orders_sensor, new_file_sensor],
    jobs=[etl_job],
)