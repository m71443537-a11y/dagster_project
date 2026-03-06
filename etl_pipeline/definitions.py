# etl_pipeline/definitions.py
import os
from dotenv import load_dotenv
from dagster import Definitions
from .config import config, DAGSTER_ENV
from .assets import (
    # Ingestion
    raw_orders, customers, products,
    # Transform
    clean_orders, enriched_orders,
    revenue_summary, vip_customers, pipeline_metrics,
    # Load
    load_clean_orders, load_enriched_orders,
    load_revenue_summary, load_vip_customers,
    load_pipeline_metrics,
    # Checks
    check_no_nulls, check_positive_quantity,
    check_no_missing_customers, check_revenue_positive,
)
from .resources import DatabaseResource
from .schedules import daily_etl_schedule, hourly_schedule
from .sensors import new_orders_sensor, new_file_sensor
from .jobs import etl_job

load_dotenv(override=False)

defs = Definitions(
    assets=[
        # Ingestion
        raw_orders, customers, products,
        # Transform
        clean_orders, enriched_orders,
        revenue_summary, vip_customers, pipeline_metrics,
        # Load
        load_clean_orders, load_enriched_orders,
        load_revenue_summary, load_vip_customers,
        load_pipeline_metrics,
    ],
    asset_checks=[
        check_no_nulls,
        check_positive_quantity,
        check_no_missing_customers,
        check_revenue_positive,
    ],
    resources={
        "source_db": DatabaseResource(
            connection_string=config["source_db"],
            db_schema=config["schema"],
            batch_size=config["batch_size"],
        ),
        "target_db": DatabaseResource(
            connection_string=config["target_db"],
            db_schema=config["schema"],
            batch_size=config["batch_size"],
        ),
    },
    schedules=[daily_etl_schedule, hourly_schedule],
    sensors=[new_orders_sensor, new_file_sensor],
    jobs=[etl_job],
)