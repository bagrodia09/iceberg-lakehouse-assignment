#!/usr/bin/env python3
"""
Iceberg Lakehouse Assignment: lakehouse.shop.orders
Runs table creation and the 6 required Iceberg operations in sequence.
"""

import glob
import os
import textwrap
from pathlib import Path

from pyspark.sql import SparkSession

SPARK_MINOR = "4.1"
SCALA = "2.13"
ICEBERG_VERSION = "1.12.0"

CATALOG = "lakehouse"
NAMESPACE = "shop"
TABLE_NAME = "orders"
TABLE = f"{CATALOG}.{NAMESPACE}.{TABLE_NAME}"


def warehouse_location() -> str:
    configured = os.environ.get("LAKEHOUSE_WAREHOUSE", "").strip()
    if configured:
        return configured.rstrip("/")
    return (Path.home() / "iceberg-demo" / "warehouse").as_uri()


def cached_iceberg_jar():
    """Reuse the cached Iceberg runtime jar if already downloaded."""
    name = f"org.apache.iceberg_iceberg-spark-runtime-{SPARK_MINOR}_{SCALA}-{ICEBERG_VERSION}.jar"
    matches = glob.glob(str(Path.home() / ".ivy2*" / "jars" / name))
    return matches[0] if matches else None


def build_spark(warehouse: str) -> SparkSession:
    builder = SparkSession.builder.appName("orders-lakehouse").master("local[2]")
    local_jar = cached_iceberg_jar()
    if local_jar:
        builder = builder.config("spark.jars", local_jar)
    else:
        package = f"org.apache.iceberg:iceberg-spark-runtime-{SPARK_MINOR}_{SCALA}:{ICEBERG_VERSION}"
        builder = builder.config("spark.jars.packages", package)

    spark = (
        builder
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", warehouse)
        .config("spark.sql.session.timeZone", "Asia/Kolkata")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def banner(title: str) -> None:
    line = "=" * 80
    print(f"\n{line}\n{title}\n{line}")


def sql(spark: SparkSession, statement: str, show: bool = True):
    statement = textwrap.dedent(statement).strip()
    print(textwrap.indent(statement, "sql> ", lambda _: True))
    df = spark.sql(statement)
    if show and df.columns:
        df.show(truncate=False)
    return df


def snapshot_ids(spark: SparkSession):
    rows = spark.sql(
        f"SELECT snapshot_id, CAST(committed_at AS STRING) AS committed_at "
        f"FROM {TABLE}.snapshots ORDER BY committed_at"
    ).collect()
    return [r["snapshot_id"] for r in rows]


def main() -> None:
    warehouse = warehouse_location()
    spark = build_spark(warehouse)

    try:
        # ------------------------------------------------------------------ 0
        banner("CREATE TABLE lakehouse.shop.orders")
        sql(spark, f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{NAMESPACE}", show=False)
        sql(spark, f"DROP TABLE IF EXISTS {TABLE} PURGE", show=False)
        sql(spark, f"""
            CREATE TABLE {TABLE} (
              order_id     BIGINT,
              customer_id  STRING,
              status       STRING,
              amount       DECIMAL(12,2),
              order_ts     TIMESTAMP
            )
            USING iceberg
            PARTITIONED BY (days(order_ts))
            TBLPROPERTIES ('format-version' = '2')
        """, show=False)

        # ------------------------------------------------------------------ 1
        banner("1. INSERT (6 orders across 2 different days)")
        sql(spark, f"""
            INSERT INTO {TABLE} VALUES
              (1, 'CUST-01', 'PENDING',   120.00, TIMESTAMP '2026-12-01 09:00:00'),
              (2, 'CUST-02', 'COMPLETED', 250.50, TIMESTAMP '2026-12-01 11:30:00'),
              (3, 'CUST-03', 'PENDING',    75.00, TIMESTAMP '2026-12-01 15:45:00'),
              (4, 'CUST-01', 'COMPLETED', 300.00, TIMESTAMP '2026-12-02 10:15:00'),
              (5, 'CUST-04', 'SHIPPED',   450.25, TIMESTAMP '2026-12-02 13:20:00'),
              (6, 'CUST-02', 'PENDING',    90.00, TIMESTAMP '2026-12-02 16:00:00')
        """, show=False)
        sql(spark, f"SELECT * FROM {TABLE} ORDER BY order_id")
        first_snapshot = snapshot_ids(spark)[0]

        # ------------------------------------------------------------------ 2
        banner("2. INGEST WITH MERGE (update 2 existing, insert 2 new — run twice)")
        sql(spark, """
            CREATE OR REPLACE TEMP VIEW incoming_orders AS
            SELECT * FROM VALUES
              (1L, 'CUST-01', 'COMPLETED', 120.00, TIMESTAMP '2026-12-01 09:00:00'),
              (3L, 'CUST-03', 'SHIPPED',    80.00, TIMESTAMP '2026-12-01 15:45:00'),
              (7L, 'CUST-05', 'PENDING',   150.00, TIMESTAMP '2026-12-03 09:30:00'),
              (8L, 'CUST-06', 'COMPLETED', 210.00, TIMESTAMP '2026-12-03 14:10:00')
            AS batch(order_id, customer_id, status, amount, order_ts)
        """, show=False)

        merge_sql = f"""
            MERGE INTO {TABLE} AS target
            USING incoming_orders AS source
            ON target.order_id = source.order_id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """

        print("\n-- First MERGE run --")
        sql(spark, merge_sql, show=False)
        sql(spark, f"SELECT count(*) AS row_count_after_merge_1 FROM {TABLE}")

        print("\n-- Second MERGE run (same batch, should remain idempotent) --")
        sql(spark, merge_sql, show=False)
        sql(spark, f"SELECT count(*) AS row_count_after_merge_2 FROM {TABLE}")

        # ------------------------------------------------------------------ 3
        banner("3. TIME TRAVEL (first snapshot vs current row count)")
        sql(spark, f"SELECT count(*) AS first_snapshot_row_count FROM {TABLE} VERSION AS OF {first_snapshot}")
        sql(spark, f"SELECT count(*) AS current_row_count FROM {TABLE}")

        # ------------------------------------------------------------------ 4
        banner("4. EVOLVE THE SCHEMA (add payment_method column)")
        sql(spark, f"ALTER TABLE {TABLE} ADD COLUMN payment_method STRING", show=False)
        sql(spark, f"""
            INSERT INTO {TABLE} VALUES
              (9, 'CUST-03', 'COMPLETED', 199.99, TIMESTAMP '2026-12-04 10:00:00', 'CARD')
        """, show=False)
        sql(spark, f"SELECT * FROM {TABLE} ORDER BY order_id")

        # ------------------------------------------------------------------ 5
        banner("5. EVOLVE THE PARTITIONING (add bucket(4, customer_id))")
        sql(spark, f"ALTER TABLE {TABLE} ADD PARTITION FIELD bucket(4, customer_id)", show=False)
        sql(spark, f"""
            INSERT INTO {TABLE} VALUES
              (10, 'CUST-04', 'COMPLETED', 340.00, TIMESTAMP '2026-12-05 12:00:00', 'UPI')
        """, show=False)
        sql(spark, f"SELECT spec_id, partition FROM {TABLE}.files ORDER BY spec_id, partition")

        # ------------------------------------------------------------------ 6
        banner("6. ROLL BACK (insert bad order and roll back to previous snapshot)")
        good_snapshot = snapshot_ids(spark)[-1]
        sql(spark, f"""
            INSERT INTO {TABLE} VALUES
              (999, 'CUST-BAD', 'PENDING', -5000.00, TIMESTAMP '2026-12-05 23:59:00', NULL)
        """, show=False)
        sql(spark, f"SELECT count(*) AS row_count_before_rollback FROM {TABLE}")
        sql(spark, f"CALL {CATALOG}.system.rollback_to_snapshot('{NAMESPACE}.{TABLE_NAME}', {good_snapshot})")
        sql(spark, f"SELECT count(*) AS row_count_after_rollback FROM {TABLE}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()