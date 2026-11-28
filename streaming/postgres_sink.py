"""
PostgreSQL sink used by consumer_spark.py.

Each upsert has two steps:
  1. The DataFrame is written with the Spark JDBC data source into an UNLOGGED staging
     table (stg_<table>, created by sql/schema.sql), truncating it first.
  2. One INSERT ... SELECT ... ON CONFLICT ... DO UPDATE merges the staging rows into the
     target table, and the micro-batch is recorded in batch_log, in the same transaction.

Because the merge is keyed by the table's primary key, writing the same micro-batch
twice (e.g. after a restart from the checkpoint) leaves the table in the same state.

Credentials are never hard-coded: they come from environment variables, which can be
loaded from the project's .env file (see .env.example).
"""
import os
from pathlib import Path

import psycopg2

REQUIRED_SETTINGS = ["POSTGRES_HOST", "POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD"]

BATCH_LOG_SQL = """
    INSERT INTO batch_log (query_name, batch_id, rows_upserted)
    VALUES (%s, %s, %s)
    ON CONFLICT (query_name, batch_id) DO UPDATE
    SET rows_upserted = EXCLUDED.rows_upserted, processed_at = now()
"""


def load_env_file(path):
    """Load KEY=VALUE lines from a .env file into os.environ (variables already set win)."""
    path = Path(path)
    if not path.is_file():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip("\"'"))


class PostgresSink:

    def __init__(self, host, port, database, user, password):
        self.host = host
        self.port = port
        self.database = database
        self.user = user
        self._password = password
        # reWriteBatchedInserts turns the JDBC batch into multi-row INSERTs
        self.jdbc_url = f"jdbc:postgresql://{host}:{port}/{database}?reWriteBatchedInserts=true"

    @classmethod
    def from_env(cls):
        missing = [name for name in REQUIRED_SETTINGS if not os.environ.get(name)]
        if missing:
            raise SystemExit(f"Missing PostgreSQL settings {missing}: copy .env.example to .env and fill it in.")
        return cls(os.environ["POSTGRES_HOST"], os.environ.get("POSTGRES_PORT", "5432"),
                   os.environ["POSTGRES_DB"], os.environ["POSTGRES_USER"], os.environ["POSTGRES_PASSWORD"])

    def connect(self):
        return psycopg2.connect(host=self.host, port=self.port, dbname=self.database,
                                user=self.user, password=self._password)

    def execute(self, sql):
        conn = self.connect()
        try:
            with conn, conn.cursor() as cur:
                cur.execute(sql)
        finally:
            conn.close()

    @staticmethod
    def upsert_sql(table, columns, keys, overrides=None):
        """INSERT ... ON CONFLICT statement that merges stg_<table> into <table>.

        Non-key columns take the incoming value (EXCLUDED.col) unless `overrides` gives
        another expression; inside it, `t` is the row already stored in the table.
        """
        overrides = overrides or {}
        column_list = ", ".join(columns)
        updates = [f"{col} = {overrides.get(col, f'EXCLUDED.{col}')}" for col in columns if col not in keys]
        updates.append("updated_at = now()")
        return (f"INSERT INTO {table} AS t ({column_list})\n"
                f"SELECT {column_list} FROM stg_{table}\n"
                f"ON CONFLICT ({', '.join(keys)}) DO UPDATE SET\n    " + ",\n    ".join(updates))

    def upsert(self, df, table, keys, overrides=None, query_name=None, batch_id=None):
        """Upsert a (static) DataFrame into `table`; returns the number of rows inserted or updated."""
        # One row per key: ON CONFLICT cannot touch the same row twice in one statement
        df = df.dropDuplicates(keys).coalesce(1)

        (df.write
            .format("jdbc")
            .option("url", self.jdbc_url)
            .option("dbtable", f"stg_{table}")
            .option("user", self.user)
            .option("password", self._password)
            .option("driver", "org.postgresql.Driver")
            .option("truncate", "true")      # keep the staging table and its column types
            .mode("overwrite")
            .save())

        conn = self.connect()
        try:
            with conn, conn.cursor() as cur:
                cur.execute(self.upsert_sql(table, df.columns, keys, overrides))
                rows = cur.rowcount
                if query_name is not None:
                    cur.execute(BATCH_LOG_SQL, (query_name, batch_id, rows))
        finally:
            conn.close()
        return rows
