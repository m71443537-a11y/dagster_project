# etl_pipeline/config.py
import os
from dotenv import load_dotenv

load_dotenv(override=False)

NEON_CONN = os.getenv("NEON_CONN")
DAGSTER_ENV = os.getenv("DAGSTER_ENV", "dev")
ALERT_EMAIL = os.getenv("ALERT_EMAIL")

if not NEON_CONN:
    raise ValueError(
        "NEON_CONN not set! "
        "Local: add to .env. "
        "Cloud: add to Dagster Cloud env vars."
    )

if DAGSTER_ENV not in ["dev", "staging", "prod"]:
    raise ValueError(
        f"Invalid DAGSTER_ENV: '{DAGSTER_ENV}'. "
        "Must be: dev, staging, or prod"
    )


def build_conn_with_schema(schema: str) -> str:
    """
    Add schema to unpooled Neon connection string.
    Works by setting options parameter correctly.
    """
    # ✅ Remove any existing options/sslmode params
    base = NEON_CONN
    if "?" in base:
        base = base.split("?")[0]   # strip everything after ?

    # ✅ Build clean connection with schema + ssl
    return (
        f"{base}"
        f"?options=-c%20search_path%3D{schema}"  # sets schema
        f"&sslmode=require"                       # keeps SSL
    )


CONFIGS = {
    "dev": {
        "source_db":        build_conn_with_schema("dev"),
        "target_db":        build_conn_with_schema("dev"),
        "schema":           "dev",
        "batch_size":       100,
        "log_level":        "DEBUG",
        "alert_email":      None,
        "alert_on_failure": False,
    },
    "staging": {
        "source_db":        build_conn_with_schema("staging"),
        "target_db":        build_conn_with_schema("staging"),
        "schema":           "staging",
        "batch_size":       1000,
        "log_level":        "INFO",
        "alert_email":      ALERT_EMAIL,
        "alert_on_failure": True,
    },
    "prod": {
        "source_db":        build_conn_with_schema("prod"),
        "target_db":        build_conn_with_schema("prod"),
        "schema":           "prod",
        "batch_size":       10000,
        "log_level":        "WARNING",
        "alert_email":      ALERT_EMAIL,
        "alert_on_failure": True,
    },
}

config = CONFIGS[DAGSTER_ENV]

print(f"[CONFIG] Environment : {DAGSTER_ENV}")
print(f"[CONFIG] Schema      : {config['schema']}")
print(f"[CONFIG] Batch size  : {config['batch_size']}")
print(f"[CONFIG] Log level   : {config['log_level']}")
print(f"[CONFIG] Alerts      : {config['alert_email'] or 'disabled'}")