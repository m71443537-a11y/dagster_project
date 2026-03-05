# etl_pipeline/schedules.py
from dagster import (
    ScheduleDefinition,
    DefaultScheduleStatus,
)
from .jobs import etl_job


daily_etl_schedule = ScheduleDefinition(
    name="daily_etl_schedule",
    job=etl_job,
    cron_schedule="0 8 * * *",
    default_status=DefaultScheduleStatus.STOPPED,
)

hourly_schedule = ScheduleDefinition(
    name="hourly_ingestion_schedule",
    job=etl_job,
    cron_schedule="0 * * * *",
    default_status=DefaultScheduleStatus.STOPPED,
)