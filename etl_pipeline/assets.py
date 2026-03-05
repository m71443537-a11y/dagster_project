# etl_pipeline/assets.py
from dagster import (
    asset,
    asset_check,
    AssetCheckResult,
    AssetExecutionContext,
    MaterializeResult,
    MetadataValue,
)
from .resources import DatabaseResource
import pandas as pd


# ──────────────────────────────────────────
# INGESTION
# ──────────────────────────────────────────

@asset(
    group_name="ingestion",
    compute_kind="sql",
    description="Extracts raw orders FROM Neon source database",
)
def raw_orders(
    context: AssetExecutionContext,
    source_db: DatabaseResource,        # reads FROM Neon
) -> pd.DataFrame:

    df = source_db.read_table("raw_orders")
    context.log.info(f"Extracted {len(df)} rows from source database")
    context.log.info(f"Columns: {list(df.columns)}")
    return df


# ──────────────────────────────────────────
# TRANSFORM
# ──────────────────────────────────────────

@asset(
    group_name="transform",
    compute_kind="pandas",
    description="Cleans raw orders - removes nulls, filters completed only",
)
def clean_orders(
    context: AssetExecutionContext,
    raw_orders: pd.DataFrame,
) -> MaterializeResult:

    rows_before = len(raw_orders)

    df = raw_orders.dropna(subset=["quantity", "amount"])
    df = df[df["status"] == "completed"]
    df["date"] = pd.to_datetime(df["date"])
    df["quantity"] = df["quantity"].astype(int)
    df["amount"] = df["amount"].astype(float)

    rows_after = len(df)
    context.log.info(f"Cleaned: {rows_before} to {rows_after} rows")

    return MaterializeResult(
        value=df,
        metadata={
            "rows_before":  MetadataValue.int(rows_before),
            "rows_after":   MetadataValue.int(rows_after),
            "rows_dropped": MetadataValue.int(rows_before - rows_after),
            "columns":      MetadataValue.text(str(list(df.columns))),
        }
    )


# ──────────────────────────────────────────
# LOAD
# ──────────────────────────────────────────

@asset(
    group_name="load",
    compute_kind="sql",
    description="Loads clean orders INTO Neon target database",
)
def load_orders(
    context: AssetExecutionContext,
    clean_orders: pd.DataFrame,
    target_db: DatabaseResource,        # writes TO Neon
) -> MaterializeResult:

    rows = target_db.load_dataframe(clean_orders, "orders")
    context.log.info(f"Loaded {rows} rows into orders table")

    return MaterializeResult(
        metadata={
            "rows_loaded": MetadataValue.int(rows),
            "table":       MetadataValue.text("orders"),
        }
    )


@asset(
    group_name="load",
    compute_kind="sql",
    description="Loads orders summary INTO Neon target database",
)
def orders_summary(
    context: AssetExecutionContext,
    clean_orders: pd.DataFrame,
    target_db: DatabaseResource,        # writes TO Neon
) -> MaterializeResult:

    df = (
        clean_orders
        .groupby("product_id")["quantity"]
        .sum()
        .reset_index()
        .rename(columns={"quantity": "total_quantity"})
        .sort_values("total_quantity", ascending=False)
    )

    rows = target_db.load_dataframe(df, "orders_summary")
    context.log.info(f"Summary loaded - {len(df)} products")

    return MaterializeResult(
        metadata={
            "rows_loaded": MetadataValue.int(rows),
            "table":       MetadataValue.text("orders_summary"),
        }
    )


# ──────────────────────────────────────────
# ASSET CHECKS (data quality)
# ──────────────────────────────────────────

@asset_check(asset=clean_orders, description="No null values allowed")
def check_no_nulls(clean_orders: pd.DataFrame) -> AssetCheckResult:
    has_nulls = clean_orders.isnull().any().any()
    return AssetCheckResult(
        passed=not has_nulls,
        metadata={
            "null_count": MetadataValue.int(
                int(clean_orders.isnull().sum().sum())
            )
        }
    )


@asset_check(asset=clean_orders, description="Quantity must always be positive")
def check_positive_quantity(clean_orders: pd.DataFrame) -> AssetCheckResult:
    invalid = clean_orders[clean_orders["quantity"] <= 0]
    return AssetCheckResult(
        passed=len(invalid) == 0,
        metadata={
            "invalid_rows": MetadataValue.int(len(invalid))
        }
    )