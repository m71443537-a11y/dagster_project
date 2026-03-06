# etl_pipeline/resources.py
from dagster import ConfigurableResource
import pandas as pd
import sqlalchemy
from sqlalchemy import event


class DatabaseResource(ConfigurableResource):
    """Resource for connecting to PostgreSQL with schema support."""
    connection_string: str
    schema: str = "dev"
    batch_size: int = 100

    def get_engine(self):
        engine = sqlalchemy.create_engine(
            self.connection_string,
            connect_args={"sslmode": "require"},
            pool_pre_ping=True,
            pool_size=2,
            max_overflow=2,
        )

        # ✅ Set schema on every new connection — most reliable way!
        schema = self.schema
        @event.listens_for(engine, "connect")
        def set_search_path(dbapi_conn, conn_record):
            cursor = dbapi_conn.cursor()
            cursor.execute(f"SET search_path TO {schema}, public")
            cursor.close()

        return engine

    def read_table(self, table_name: str) -> pd.DataFrame:
        engine = self.get_engine()
        with engine.connect() as conn:
            return pd.read_sql(
                f"SELECT * FROM {table_name}",
                conn
            )

    def load_dataframe(
        self,
        df: pd.DataFrame,
        table_name: str,
    ) -> int:
        engine = self.get_engine()
        with engine.connect() as conn:
            df.to_sql(
                table_name,
                conn,
                schema=self.schema,
                if_exists="replace",
                index=False,
            )
            conn.commit()
        return len(df)