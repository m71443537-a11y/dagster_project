# etl_pipeline/setup_schemas.py
import os
import sqlalchemy
from dotenv import load_dotenv

load_dotenv(override=False)

engine = sqlalchemy.create_engine(
    os.getenv("NEON_CONN"),
    connect_args={"sslmode": "require"},
    pool_pre_ping=True,
)

schemas = ["dev", "staging", "prod"]

with engine.connect() as conn:
    for schema in schemas:
        conn.execute(sqlalchemy.text(f"CREATE SCHEMA IF NOT EXISTS {schema}"))
        conn.commit()
        print(f"[OK] Schema '{schema}' created")

print("\n[DONE] All schemas ready in Neon!")
print("Schemas: dev, staging, prod")