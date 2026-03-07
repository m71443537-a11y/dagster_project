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


# ══════════════════════════════════════════
# GROUP 1 — INGESTION
# ══════════════════════════════════════════

@asset(
    group_name="ingestion",
    compute_kind="sql",
    description="Extract raw orders from source database",
)
def raw_orders(
    context: AssetExecutionContext,
    source_db: DatabaseResource,
) -> pd.DataFrame:
    df = source_db.read_table("raw_orders")
    context.log.info(f"Extracted {len(df)} raw orders")
    context.log.info(f"Columns: {list(df.columns)}")
    return df


@asset(
    group_name="ingestion",
    compute_kind="sql",
    description="Extract customers from source database",
)
def customers(
    context: AssetExecutionContext,
    source_db: DatabaseResource,
) -> pd.DataFrame:
    df = source_db.read_table("customers")
    context.log.info(f"Extracted {len(df)} customers")
    context.log.info(f"Columns: {list(df.columns)}")
    return df


@asset(
    group_name="ingestion",
    compute_kind="sql",
    description="Extract products from source database",
)
def products(
    context: AssetExecutionContext,
    source_db: DatabaseResource,
) -> pd.DataFrame:
    df = source_db.read_table("products")
    context.log.info(f"Extracted {len(df)} products")
    context.log.info(f"Columns: {list(df.columns)}")
    return df


# ══════════════════════════════════════════
# GROUP 2 — TRANSFORM
# ══════════════════════════════════════════

@asset(
    group_name="transform",
    compute_kind="pandas",
    description="Clean and validate raw orders",
)
def clean_orders(
    context: AssetExecutionContext,
    raw_orders: pd.DataFrame,
) -> MaterializeResult:

    rows_before = len(raw_orders)

    df = raw_orders.dropna(subset=["quantity", "amount"])
    df = df[df["status"] == "completed"].copy()
    df["date"]     = pd.to_datetime(df["date"])
    df["quantity"] = df["quantity"].astype(int)
    df["amount"]   = df["amount"].astype(float)

    rows_after = len(df)
    dropped = rows_before - rows_after

    context.log.info(f"Cleaned orders: {rows_before} to {rows_after} rows")
    context.log.info(f"Dropped {dropped} invalid rows")

    return MaterializeResult(
        value=df,
        metadata={
            "rows_before":  MetadataValue.int(rows_before),
            "rows_after":   MetadataValue.int(rows_after),
            "rows_dropped": MetadataValue.int(dropped),
            "preview":      MetadataValue.md(df.head().to_markdown()),
        }
    )


@asset(
    group_name="transform",
    compute_kind="pandas",
    description="Join orders with customers and products",
)
def enriched_orders(
    context: AssetExecutionContext,
    clean_orders: pd.DataFrame,
    customers: pd.DataFrame,
    products: pd.DataFrame,
) -> MaterializeResult:

    # ── Customers merge — defensive ──────────────────
    context.log.info(f"Customers columns: {list(customers.columns)}")
    customer_cols = ["customer_id", "name", "city"]
    if "segment" in customers.columns:
        customer_cols.append("segment")
    else:
        context.log.warning("'segment' column missing — skipping")

    df = clean_orders.merge(
        customers[customer_cols],
        on="customer_id",
        how="left",
    )

    # ── Products merge — defensive ───────────────────
    context.log.info(f"Products columns: {list(products.columns)}")

    # Make a safe copy to avoid modifying original
    products_safe = products.copy()

    # Add missing columns with defaults
    if "cost" not in products_safe.columns:
        context.log.warning("'cost' column missing — defaulting to 0.0")
        products_safe["cost"] = 0.0

    if "stock" not in products_safe.columns:
        context.log.warning("'stock' column missing — defaulting to 0")
        products_safe["stock"] = 0

    product_cols = ["product_id", "name", "category", "price", "cost"]

    df = df.merge(
        products_safe[product_cols],
        on="product_id",
        how="left",
        suffixes=("", "_product"),
    )

    # ── Calculate profit ─────────────────────────────
    df["profit"] = df["amount"] - (df["cost"] * df["quantity"])

    context.log.info(f"Enriched {len(df)} orders")
    context.log.info(f"Final columns: {list(df.columns)}")

    return MaterializeResult(
        value=df,
        metadata={
            "rows":          MetadataValue.int(len(df)),
            "columns":       MetadataValue.int(len(df.columns)),
            "total_revenue": MetadataValue.float(float(df["amount"].sum())),
            "total_profit":  MetadataValue.float(float(df["profit"].sum())),
            "preview":       MetadataValue.md(df.head().to_markdown()),
        }
    )


@asset(
    group_name="transform",
    compute_kind="pandas",
    description="Calculate daily revenue summary by product",
)
def revenue_summary(
    context: AssetExecutionContext,
    enriched_orders: pd.DataFrame,
) -> MaterializeResult:

    # Use name_product if exists else name
    name_col = "name_product" if "name_product" in enriched_orders.columns else "name"

    df = (
        enriched_orders
        .groupby(["date", "product_id", name_col, "category"])
        .agg(
            total_orders  =("order_id",  "count"),
            total_quantity=("quantity",  "sum"),
            total_revenue =("amount",    "sum"),
            total_profit  =("profit",    "sum"),
        )
        .reset_index()
        .sort_values("total_revenue", ascending=False)
    )

    context.log.info(f"Revenue summary: {len(df)} product-date combinations")
    context.log.info(f"Total revenue: ${df['total_revenue'].sum():.2f}")

    return MaterializeResult(
        value=df,
        metadata={
            "rows":          MetadataValue.int(len(df)),
            "total_revenue": MetadataValue.float(
                float(df["total_revenue"].sum())
            ),
            "total_profit":  MetadataValue.float(
                float(df["total_profit"].sum())
            ),
            "preview":       MetadataValue.md(df.to_markdown()),
        }
    )


@asset(
    group_name="transform",
    compute_kind="pandas",
    description="Identify VIP customers who spent more than $50",
)
def vip_customers(
    context: AssetExecutionContext,
    enriched_orders: pd.DataFrame,
) -> MaterializeResult:

    group_cols = ["customer_id", "name", "city"]
    if "segment" in enriched_orders.columns:
        group_cols.append("segment")

    customer_spend = (
        enriched_orders
        .groupby(group_cols)
        .agg(
            total_orders=("order_id", "count"),
            total_spent =("amount",   "sum"),
            total_profit=("profit",   "sum"),
            first_order =("date",     "min"),
            last_order  =("date",     "max"),
        )
        .reset_index()
        .sort_values("total_spent", ascending=False)
    )

    vip_df = customer_spend[
        customer_spend["total_spent"] > 50
    ].copy()

    vip_df["vip_tier"] = vip_df["total_spent"].apply(
        lambda x: "Gold" if x > 100 else "Silver"
    )

    context.log.info(f"Found {len(vip_df)} VIP customers")
    context.log.info(
        f"Gold={len(vip_df[vip_df['vip_tier']=='Gold'])}, "
        f"Silver={len(vip_df[vip_df['vip_tier']=='Silver'])}"
    )

    return MaterializeResult(
        value=vip_df,
        metadata={
            "total_vips":  MetadataValue.int(len(vip_df)),
            "gold_vips":   MetadataValue.int(
                len(vip_df[vip_df["vip_tier"] == "Gold"])
            ),
            "silver_vips": MetadataValue.int(
                len(vip_df[vip_df["vip_tier"] == "Silver"])
            ),
            "preview":     MetadataValue.md(vip_df.to_markdown()),
        }
    )


@asset(
    group_name="transform",
    compute_kind="pandas",
    description="Calculate pipeline health metrics",
)
def pipeline_metrics(
    context: AssetExecutionContext,
    raw_orders: pd.DataFrame,
    clean_orders: pd.DataFrame,
    enriched_orders: pd.DataFrame,
    vip_customers: pd.DataFrame,
) -> MaterializeResult:

    total_raw      = len(raw_orders)
    total_clean    = len(clean_orders)
    total_enriched = len(enriched_orders)
    dropped        = total_raw - total_clean
    quality_score  = round((total_clean / total_raw) * 100, 2)

    df = pd.DataFrame([{
        "run_date":          pd.Timestamp.now(),
        "raw_rows":          total_raw,
        "clean_rows":        total_clean,
        "enriched_rows":     total_enriched,
        "dropped_rows":      dropped,
        "quality_score_pct": quality_score,
        "vip_customers":     len(vip_customers),
        "total_revenue":     float(enriched_orders["amount"].sum()),
        "total_profit":      float(enriched_orders["profit"].sum()),
    }])

    context.log.info(f"Pipeline quality score: {quality_score}%")
    context.log.info(f"Data quality: {total_clean}/{total_raw} rows passed")

    return MaterializeResult(
        value=df,
        metadata={
            "quality_score": MetadataValue.float(quality_score),
            "rows_dropped":  MetadataValue.int(dropped),
            "total_revenue": MetadataValue.float(
                float(enriched_orders["amount"].sum())
            ),
            "vip_customers": MetadataValue.int(len(vip_customers)),
        }
    )


# ══════════════════════════════════════════
# GROUP 3 — LOAD
# ══════════════════════════════════════════

@asset(
    group_name="load",
    compute_kind="sql",
    description="Load clean orders to target database",
)
def load_clean_orders(
    context: AssetExecutionContext,
    clean_orders: pd.DataFrame,
    target_db: DatabaseResource,
) -> MaterializeResult:
    rows = target_db.load_dataframe(clean_orders, "orders_clean")
    context.log.info(f"Loaded {rows} rows to orders_clean")
    return MaterializeResult(
        metadata={
            "rows_loaded": MetadataValue.int(rows),
            "table":       MetadataValue.text("orders_clean"),
        }
    )


@asset(
    group_name="load",
    compute_kind="sql",
    description="Load enriched orders to target database",
)
def load_enriched_orders(
    context: AssetExecutionContext,
    enriched_orders: pd.DataFrame,
    target_db: DatabaseResource,
) -> MaterializeResult:
    rows = target_db.load_dataframe(enriched_orders, "orders_enriched")
    context.log.info(f"Loaded {rows} rows to orders_enriched")
    return MaterializeResult(
        metadata={
            "rows_loaded": MetadataValue.int(rows),
            "table":       MetadataValue.text("orders_enriched"),
        }
    )


@asset(
    group_name="load",
    compute_kind="sql",
    description="Load revenue summary to target database",
)
def load_revenue_summary(
    context: AssetExecutionContext,
    revenue_summary: pd.DataFrame,
    target_db: DatabaseResource,
) -> MaterializeResult:
    rows = target_db.load_dataframe(revenue_summary, "revenue_summary")
    context.log.info(f"Loaded {rows} rows to revenue_summary")
    return MaterializeResult(
        metadata={
            "rows_loaded": MetadataValue.int(rows),
            "table":       MetadataValue.text("revenue_summary"),
        }
    )


@asset(
    group_name="load",
    compute_kind="sql",
    description="Load VIP customers to target database",
)
def load_vip_customers(
    context: AssetExecutionContext,
    vip_customers: pd.DataFrame,
    target_db: DatabaseResource,
) -> MaterializeResult:
    rows = target_db.load_dataframe(vip_customers, "vip_customers")
    context.log.info(f"Loaded {rows} rows to vip_customers")
    return MaterializeResult(
        metadata={
            "rows_loaded": MetadataValue.int(rows),
            "table":       MetadataValue.text("vip_customers"),
        }
    )


@asset(
    group_name="load",
    compute_kind="sql",
    description="Load pipeline metrics to target database",
)
def load_pipeline_metrics(
    context: AssetExecutionContext,
    pipeline_metrics: pd.DataFrame,
    target_db: DatabaseResource,
) -> MaterializeResult:
    rows = target_db.load_dataframe(pipeline_metrics, "pipeline_metrics")
    context.log.info(
        f"Loaded pipeline metrics — "
        f"quality score: {pipeline_metrics['quality_score_pct'].values[0]}%"
    )
    return MaterializeResult(
        metadata={
            "rows_loaded":   MetadataValue.int(rows),
            "quality_score": MetadataValue.float(
                float(pipeline_metrics["quality_score_pct"].values[0])
            ),
        }
    )


# ══════════════════════════════════════════
# ASSET CHECKS — Data Quality
# ══════════════════════════════════════════

@asset_check(
    asset=clean_orders,
    description="No null values in critical columns",
)
def check_no_nulls(clean_orders: pd.DataFrame) -> AssetCheckResult:
    null_count = int(clean_orders.isnull().sum().sum())
    return AssetCheckResult(
        passed=null_count == 0,
        metadata={"null_count": MetadataValue.int(null_count)}
    )


@asset_check(
    asset=clean_orders,
    description="All quantities must be positive",
)
def check_positive_quantity(clean_orders: pd.DataFrame) -> AssetCheckResult:
    invalid = len(clean_orders[clean_orders["quantity"] <= 0])
    return AssetCheckResult(
        passed=invalid == 0,
        metadata={"invalid_rows": MetadataValue.int(invalid)}
    )


@asset_check(
    asset=enriched_orders,
    description="No unmatched customers after join",
)
def check_no_missing_customers(
    enriched_orders: pd.DataFrame,
) -> AssetCheckResult:
    missing = int(enriched_orders["name"].isnull().sum())
    return AssetCheckResult(
        passed=missing == 0,
        metadata={"missing_customers": MetadataValue.int(missing)}
    )


@asset_check(
    asset=revenue_summary,
    description="Total revenue must be greater than zero",
)
def check_revenue_positive(
    revenue_summary: pd.DataFrame,
) -> AssetCheckResult:
    total = float(revenue_summary["total_revenue"].sum())
    return AssetCheckResult(
        passed=total > 0,
        metadata={"total_revenue": MetadataValue.float(total)}
    )