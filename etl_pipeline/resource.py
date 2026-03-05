# etl_pipeline/resources.py
from dagster import ConfigurableResource
import pandas as pd
import sqlalchemy

class DatabaseResource(ConfigurableResource):
    """Resource for connecting to any database — SQLite or PostgreSQL."""
    connection_string: str

    def get_engine(self):
        # ✅ PostgreSQL needs connection pooling config
        if "postgresql" in self.connection_string:
            return sqlalchemy.create_engine(
                self.connection_string,
                connect_args={"sslmode": "require"},   # Neon requires SSL
                pool_pre_ping=True,                    # test connection before use
                pool_size=2,                           # small pool for serverless
                max_overflow=2,
            )
        # SQLite (fallback for local dev without Neon)
        return sqlalchemy.create_engine(self.connection_string)

    def read_table(self, table_name: str) -> pd.DataFrame:
        engine = self.get_engine()
        with engine.connect() as conn:
            return pd.read_sql_table(table_name, conn)

    def load_dataframe(self, df: pd.DataFrame, table_name: str) -> int:
        engine = self.get_engine()
        with engine.connect() as conn:
            df.to_sql(
                table_name,
                conn,
                if_exists="replace",
                index=False
            )
            conn.commit()           # ✅ PostgreSQL needs explicit commit
        return len(df)

    def run_query(self, query: str) -> pd.DataFrame:
        """Run any custom SQL query."""
        engine = self.get_engine()
        with engine.connect() as conn:
            return pd.read_sql(query, conn)