# etl_pipeline/jobs.py
from dagster import define_asset_job, AssetSelection

etl_job = define_asset_job(
    name="etl_job",
    selection=AssetSelection.all(),
)