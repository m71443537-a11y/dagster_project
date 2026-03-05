# etl_pipeline/setup_source_db.py
import os
import pandas as pd
import sqlalchemy
from dotenv import load_dotenv

load_dotenv()

conn_string = os.getenv("SOURCE_DB_CONN")

print(f"Connecting to: {conn_string[:40]}...")  # only print partial — hide password!

engine = sqlalchemy.create_engine(
    conn_string,
    connect_args={"sslmode": "require"},
    pool_pre_ping=True,
)

# ✅ Raw orders with realistic data
orders_data = pd.DataFrame({
    "order_id":    [1, 2, 3, 4, 5, 6, 7, 8],
    "product_id":  [101, 102, 101, 103, 102, 101, 103, 102],
    "quantity":    [5, 3, None, 8, 2, 4, 6, None],
    "customer_id": ["C001","C002","C003","C004","C005","C006","C007","C008"],
    "amount":      [50.0, 30.0, None, 80.0, 20.0, 40.0, 60.0, None],
    "date":        ["2024-01-01","2024-01-01","2024-01-02",
                    "2024-01-02","2024-01-03","2024-01-03",
                    "2024-01-04","2024-01-04"],
    "status":      ["completed","completed","pending","completed",
                    "completed","cancelled","completed","pending"]
})

# ✅ Customers table
customers_data = pd.DataFrame({
    "customer_id": ["C001","C002","C003","C004","C005","C006","C007","C008"],
    "name":        ["Alice","Bob","Carol","Dave","Eve","Frank","Grace","Henry"],
    "city":        ["NYC","LA","Chicago","NYC","LA","Chicago","NYC","LA"],
    "email":       ["alice@email.com","bob@email.com","carol@email.com",
                    "dave@email.com","eve@email.com","frank@email.com",
                    "grace@email.com","henry@email.com"]
})

# ✅ Products table
products_data = pd.DataFrame({
    "product_id": [101, 102, 103],
    "name":       ["Widget A", "Widget B", "Widget C"],
    "price":      [10.0, 10.0, 10.0],
    "category":   ["electronics", "electronics", "furniture"]
})

# Push all tables to Neon
with engine.connect() as conn:
    orders_data.to_sql("raw_orders", conn, if_exists="replace", index=False)
    conn.commit()
    print(f"✅ raw_orders table created — {len(orders_data)} rows")

    customers_data.to_sql("customers", conn, if_exists="replace", index=False)
    conn.commit()
    print(f"✅ customers table created — {len(customers_data)} rows")

    products_data.to_sql("products", conn, if_exists="replace", index=False)
    conn.commit()
    print(f"✅ products table created — {len(products_data)} rows")

print("\n🎉 Neon database ready!")
print("Tables created: raw_orders, customers, products")