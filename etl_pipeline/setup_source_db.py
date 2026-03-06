# etl_pipeline/setup_source_db.py
import os
import pandas as pd
import sqlalchemy
from dotenv import load_dotenv

load_dotenv(override=False)

ENV = os.getenv("DAGSTER_ENV", "dev")
SCHEMA = ENV

print(f"[INFO] Seeding ShopFast data into '{SCHEMA}' schema...")

engine = sqlalchemy.create_engine(
    os.getenv("NEON_CONN"),
    connect_args={"sslmode": "require"},
    pool_pre_ping=True,
)

# ─────────────────────────────────────────
# Raw Orders — realistic e-commerce data
# ─────────────────────────────────────────
orders_data = pd.DataFrame({
    "order_id":    [1,2,3,4,5,6,7,8,9,10,11,12],
    "product_id":  [101,102,103,101,102,103,101,102,103,101,102,103],
    "customer_id": ["C001","C002","C003","C001","C004","C002",
                    "C005","C003","C001","C004","C005","C002"],
    "quantity":    [2, 1, 3, None, 2, 1, 4, 2, None, 1, 3, 2],
    "amount":      [20.0,15.0,45.0,None,30.0,15.0,
                    40.0,30.0,None,10.0,45.0,30.0],
    "date":        ["2024-01-01","2024-01-01","2024-01-01",
                    "2024-01-02","2024-01-02","2024-01-02",
                    "2024-01-03","2024-01-03","2024-01-03",
                    "2024-01-04","2024-01-04","2024-01-04"],
    "status":      ["completed","completed","completed",
                    "pending","completed","cancelled",
                    "completed","completed","pending",
                    "completed","completed","completed"],
})

# ─────────────────────────────────────────
# Customers — with city and total info
# ─────────────────────────────────────────
customers_data = pd.DataFrame({
    "customer_id": ["C001","C002","C003","C004","C005"],
    "name":        ["Alice Smith","Bob Jones","Carol White",
                    "Dave Brown","Eve Davis"],
    "email":       ["alice@email.com","bob@email.com",
                    "carol@email.com","dave@email.com",
                    "eve@email.com"],
    "city":        ["New York","Los Angeles","Chicago",
                    "New York","Los Angeles"],
    "joined_date": ["2023-01-15","2023-03-22","2023-06-10",
                    "2023-08-05","2023-11-30"],
    "segment":     ["premium","standard","standard",
                    "premium","standard"],
})

# ─────────────────────────────────────────
# Products — with category and price
# ─────────────────────────────────────────
products_data = pd.DataFrame({
    "product_id":  [101, 102, 103],
    "name":        ["Laptop Stand", "USB Hub", "Monitor Light"],
    "category":    ["accessories", "accessories", "accessories"],
    "price":       [10.0, 15.0, 15.0],
    "cost":        [4.0, 6.0, 5.0],     # cost price
    "stock":       [150, 200, 175],
})

# Push to Neon
with engine.connect() as conn:
    orders_data.to_sql(
        "raw_orders", conn,
        schema=SCHEMA, if_exists="replace", index=False
    )
    conn.commit()
    print(f"[OK] raw_orders   — {len(orders_data)} rows")

    customers_data.to_sql(
        "customers", conn,
        schema=SCHEMA, if_exists="replace", index=False
    )
    conn.commit()
    print(f"[OK] customers    — {len(customers_data)} rows")

    products_data.to_sql(
        "products", conn,
        schema=SCHEMA, if_exists="replace", index=False
    )
    conn.commit()
    print(f"[OK] products     — {len(products_data)} rows")

print(f"\n[DONE] ShopFast '{SCHEMA}' schema seeded!")