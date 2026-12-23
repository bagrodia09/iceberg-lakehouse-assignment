#!/usr/bin/env python3
"""
Transactional lakehouse POC: Apache Spark + Apache Iceberg on Azure Data Lake Storage Gen2.

Walks one Iceberg table through its whole life: create, insert, update/delete,
MERGE-based ingestion, time travel, schema evolution, partition evolution,
rollback and maintenance. It pauses between steps so you can talk.

Where the table is stored is decided by the LAKEHOUSE_WAREHOUSE environment variable:

  (not set)                                                  -> local folder ~/iceberg-demo/warehouse
  abfss://<container>@<account>.dfs.core.windows.net/<path>  -> Azure Data Lake Storage Gen2

For ADLS, supply ONE of these through the environment (never hard-code them):
  AZURE_STORAGE_KEY         storage account access key
  AZURE_STORAGE_SAS_TOKEN   SAS token for the container

Usage:
  python iceberg_lakehouse_poc.py            # interactive, press Enter between steps
  python iceberg_lakehouse_poc.py --auto     # no pauses (rehearsal / capture output)
"""

import argparse
import glob
import os
import re
import sys
import textwrap
from pathlib import Path

import pyspark
from pyspark.sql import SparkSession

SPARK_MINOR = "4.1"
SCALA = "2.13"
ICEBERG_VERSION = "1.12.0"

CATALOG = "lakehouse"
NAMESPACE = "bank"
TABLE_NAME = "transactions"
TABLE = f"{CATALOG}.{NAMESPACE}.{TABLE_NAME}"

BOLD, DIM, CYAN, GREEN, YELLOW, RESET = (
    "\033[1m", "\033[2m", "\033[36m", "\033[32m", "\033[33m", "\033[0m",
)

INTERACTIVE = True


# ----------------------------------------------------------------------------
# Spark session
# ----------------------------------------------------------------------------
def bundled_hadoop_version() -> str:
    """hadoop-azure must match the Hadoop version that ships inside PySpark."""
    jars = glob.glob(os.path.join(pyspark.__path__[0], "jars", "hadoop-client-api-*.jar"))
    if not jars:
        raise RuntimeError("Could not detect the Hadoop version bundled with PySpark")
    return re.search(r"hadoop-client-api-(.+)\.jar", os.path.basename(jars[0])).group(1)


def warehouse_location() -> str:
    configured = os.environ.get("LAKEHOUSE_WAREHOUSE", "").strip()
    if configured:
        return configured.rstrip("/")
    return (Path.home() / "iceberg-demo" / "warehouse").as_uri()


def cached_iceberg_jar():
    """The Iceberg runtime jar from an earlier run, so the demo also starts with no network."""
    name = f"org.apache.iceberg_iceberg-spark-runtime-{SPARK_MINOR}_{SCALA}-{ICEBERG_VERSION}.jar"
    matches = glob.glob(str(Path.home() / ".ivy2*" / "jars" / name))
    return matches[0] if matches else None


def build_spark(warehouse: str) -> SparkSession:
    packages = [f"org.apache.iceberg:iceberg-spark-runtime-{SPARK_MINOR}_{SCALA}:{ICEBERG_VERSION}"]
    on_adls = warehouse.startswith("abfs")
    if on_adls:
        packages.append(f"org.apache.hadoop:hadoop-azure:{bundled_hadoop_version()}")

    builder = SparkSession.builder.appName("iceberg-lakehouse-poc").master("local[2]")
    local_jar = None if on_adls else cached_iceberg_jar()
    if local_jar:
        builder = builder.config("spark.jars", local_jar)
    else:
        builder = builder.config("spark.jars.packages", ",".join(packages))

    builder = (
        builder
        # 1. Teach Spark SQL the Iceberg statements (MERGE, CALL procedures, ALTER ... PARTITION FIELD)
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        # 2. Register a catalog called "lakehouse" that is backed by Iceberg
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
        # 3. Tell that catalog where its tables live (local folder or abfss:// on ADLS)
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", warehouse)
        .config("spark.sql.session.timeZone", "Asia/Kolkata")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
    )

    if on_adls:
        account_host = re.search(r"@([^/]+)", warehouse).group(1)
        key = os.environ.get("AZURE_STORAGE_KEY", "").strip()
        sas = os.environ.get("AZURE_STORAGE_SAS_TOKEN", "").strip().lstrip("?")
        if key:
            builder = builder.config(f"spark.hadoop.fs.azure.account.key.{account_host}", key)
        elif sas:
            builder = (
                builder.config(f"spark.hadoop.fs.azure.account.auth.type.{account_host}", "SAS")
                .config(f"spark.hadoop.fs.azure.sas.fixed.token.{account_host}", sas)
            )
        else:
            sys.exit("ADLS warehouse configured but neither AZURE_STORAGE_KEY nor "
                     "AZURE_STORAGE_SAS_TOKEN is set.")

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


# ----------------------------------------------------------------------------
# Presentation helpers
# ----------------------------------------------------------------------------
def step(number: int, title: str, talking_point: str) -> None:
    """Print the step banner. talking_point is the presenter's cue and is not shown on screen."""
    line = "=" * 92
    print(f"\n{BOLD}{GREEN}{line}\n STEP {number}  |  {title}\n{line}{RESET}\n")


def sql(spark: SparkSession, statement: str, show: bool = True, rows: int = 50, columns=None):
    """Print a SQL statement, run it, and show the result (optionally only some columns)."""
    statement = textwrap.dedent(statement).strip()
    print(f"{CYAN}{textwrap.indent(statement, '  sql> ', lambda _: True)}{RESET}")
    df = spark.sql(statement)
    if show and df.columns:
        if columns:
            df = df.select(*columns)
        df.show(rows, truncate=False)
    else:
        print()
    return df


def note(message: str) -> None:
    print(f"{DIM}  -- {message}{RESET}")


def pause() -> None:
    if INTERACTIVE:
        try:
            input(f"{DIM}  [Enter] for the next step...{RESET}")
        except EOFError:
            print()


def file_role(name: str) -> str:
    if name.endswith(".metadata.json"):
        return "table metadata: schema, partition spec, snapshot list"
    if name.startswith("metadata/snap-"):
        return "manifest list: one per snapshot"
    if name.endswith(".avro"):
        return "manifest: inventory of data files + column stats"
    if name.endswith("version-hint.text"):
        return "pointer to the current metadata version"
    if name.endswith(".parquet"):
        return "data"
    return ""


def show_storage(spark: SparkSession, warehouse: str, caption: str,
                 collapse_metadata: bool = False) -> None:
    """List every file of the table straight from storage (works for local and abfss://)."""
    jvm = spark._jvm
    root = jvm.org.apache.hadoop.fs.Path(f"{warehouse}/{NAMESPACE}/{TABLE_NAME}")
    fs = root.getFileSystem(spark._jsc.hadoopConfiguration())
    files = []
    iterator = fs.listFiles(root, True)
    while iterator.hasNext():
        status = iterator.next()
        relative = status.getPath().toString().split(f"/{TABLE_NAME}/", 1)[-1]
        files.append((relative, status.getLen()))
    files.sort()

    def shorten(name: str) -> str:
        # keep long generated file names readable on a projector
        return re.sub(r"([0-9a-f]{8})[0-9a-f-]{20,}", r"\1...", name)

    print(f"{BOLD}  Files in storage: {caption}{RESET}")
    print(f"{DIM}  {root.toString()}{RESET}")
    for folder in ("metadata", "data"):
        members = [(n, s) for n, s in files if n.startswith(folder + "/")]
        print(f"    {BOLD}{folder}/{RESET}  ({len(members)} files)")
        if folder == "metadata" and collapse_metadata:
            continue
        width = 62 if folder == "data" else 26
        for name, size in members:
            print(f"      {shorten(name[len(folder) + 1:]):<{width}} {size:>7,} B"
                  f"   {DIM}<- {file_role(name)}{RESET}")
    print()


def snapshot_ids(spark: SparkSession):
    # CAST to STRING inside Spark so the text is in the session time zone, not Python's
    rows = spark.sql(
        f"SELECT snapshot_id, CAST(committed_at AS STRING) AS committed_at "
        f"FROM {TABLE}.snapshots ORDER BY committed_at"
    ).collect()
    return [(r["snapshot_id"], r["committed_at"]) for r in rows]


# ----------------------------------------------------------------------------
# The demo
# ----------------------------------------------------------------------------
def run(spark: SparkSession, warehouse: str) -> None:
    target = "Azure Data Lake Storage Gen2" if warehouse.startswith("abfs") else "local disk"
    print(f"\n{BOLD} Spark {spark.version}  +  Apache Iceberg {ICEBERG_VERSION}{RESET}")
    print(f"{BOLD} Warehouse ({target}): {warehouse}{RESET}")
    pause()

    # ------------------------------------------------------------------ 1
    step(1, "CREATE an Iceberg table",
         "One CREATE TABLE. 'USING iceberg' picks the format; days(txn_ts) is a hidden partition.")
    sql(spark, f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{NAMESPACE}", show=False)
    sql(spark, f"DROP TABLE IF EXISTS {TABLE} PURGE", show=False)
    sql(spark, f"""
        CREATE TABLE {TABLE} (
          txn_id      BIGINT,
          account_id  STRING,
          txn_type    STRING,
          amount      DECIMAL(12,2),
          txn_ts      TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (days(txn_ts))
        TBLPROPERTIES ('format-version' = '2')
        """, show=False)
    show_storage(spark, warehouse, "after CREATE (metadata only, no data yet)")
    pause()

    # ------------------------------------------------------------------ 2
    step(2, "INSERT the first batch  ->  snapshot #1",
         "Every successful write is one atomic commit, and every commit is a snapshot.")
    sql(spark, f"""
        INSERT INTO {TABLE} VALUES
          (1001, 'ACC-01', 'DEPOSIT',    5000.00, TIMESTAMP '2026-12-01 09:15:00'),
          (1002, 'ACC-02', 'DEPOSIT',    1200.00, TIMESTAMP '2026-12-01 10:30:00'),
          (1003, 'ACC-01', 'WITHDRAWAL',  300.00, TIMESTAMP '2026-12-02 11:00:00'),
          (1004, 'ACC-03', 'DEPOSIT',     750.00, TIMESTAMP '2026-12-02 14:45:00')
        """, show=False)
    sql(spark, f"SELECT * FROM {TABLE} ORDER BY txn_id")
    show_storage(spark, warehouse, "after first INSERT (Parquet data + metadata tree)")
    first_snapshot, _ = snapshot_ids(spark)[-1]
    pause()

    # ------------------------------------------------------------------ 3
    step(3, "ACID row-level changes: UPDATE and DELETE",
         "On plain Parquet files you cannot do this. Iceberg makes each one an atomic commit.")
    sql(spark, f"UPDATE {TABLE} SET amount = 350.00 WHERE txn_id = 1003", show=False)
    sql(spark, f"DELETE FROM {TABLE} WHERE txn_id = 1002", show=False)
    sql(spark, f"SELECT * FROM {TABLE} ORDER BY txn_id")
    pause()

    # ------------------------------------------------------------------ 4
    step(4, "Transactional ingestion with MERGE INTO (upsert)",
         "A new batch arrives: one correction plus two new rows. MERGE applies it all-or-nothing.")
    sql(spark, """
        CREATE OR REPLACE TEMP VIEW incoming_batch AS
        SELECT * FROM VALUES
          (1004L, 'ACC-03', 'DEPOSIT',     800.00, TIMESTAMP '2026-12-02 14:45:00'),
          (1005L, 'ACC-02', 'WITHDRAWAL',  200.00, TIMESTAMP '2026-12-03 09:05:00'),
          (1006L, 'ACC-04', 'DEPOSIT',    9900.00, TIMESTAMP '2026-12-03 16:20:00')
        AS batch(txn_id, account_id, txn_type, amount, txn_ts)
        """, show=False)
    merge = f"""
        MERGE INTO {TABLE} AS target
        USING incoming_batch AS source
        ON target.txn_id = source.txn_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    sql(spark, merge, show=False)
    sql(spark, f"SELECT * FROM {TABLE} ORDER BY txn_id")
    note("Re-run the SAME batch (a retry after a failure). MERGE on the key means no duplicates:")
    sql(spark, merge, show=False)
    sql(spark, f"SELECT count(*) AS row_count, count(DISTINCT txn_id) AS distinct_txn_ids FROM {TABLE}")
    pause()

    # ------------------------------------------------------------------ 5
    step(5, "Snapshots and TIME TRAVEL",
         "Nothing was overwritten. Every commit is still queryable by snapshot id or timestamp.")
    sql(spark, f"""
        SELECT snapshot_id, committed_at, operation,
               summary['added-records']   AS added_rows,
               summary['deleted-records'] AS deleted_rows,
               summary['total-records']   AS total_rows
        FROM {TABLE}.snapshots
        ORDER BY committed_at
        """)
    note("The table exactly as it was after the very first insert:")
    sql(spark, f"SELECT * FROM {TABLE} VERSION AS OF {first_snapshot} ORDER BY txn_id")
    _, second_commit_time = snapshot_ids(spark)[1]
    note("Or ask by wall-clock time instead of snapshot id:")
    sql(spark, f"""
        SELECT count(*) AS rows_at_that_time
        FROM {TABLE} TIMESTAMP AS OF '{second_commit_time}'
        """)
    pause()

    # ------------------------------------------------------------------ 6
    step(6, "SCHEMA EVOLUTION: add and rename columns",
         "Metadata-only changes. No data file is rewritten; old rows simply read NULL.")
    sql(spark, f"ALTER TABLE {TABLE} ADD COLUMN channel STRING", show=False)
    sql(spark, f"ALTER TABLE {TABLE} RENAME COLUMN txn_type TO transaction_type", show=False)
    sql(spark, f"""
        INSERT INTO {TABLE} VALUES
          (1007, 'ACC-01', 'DEPOSIT', 450.00, TIMESTAMP '2026-12-04 08:00:00', 'MOBILE')
        """, show=False)
    sql(spark, f"SELECT * FROM {TABLE} ORDER BY txn_id")
    pause()

    # ------------------------------------------------------------------ 7
    step(7, "PARTITION management: hidden partitioning and partition evolution",
         "Users filter on txn_ts; Iceberg prunes by day. The layout can change without a rewrite.")
    sql(spark, f"""
        SELECT partition, spec_id, record_count, file_count
        FROM {TABLE}.partitions
        ORDER BY partition
        """)
    note("Change the layout for FUTURE data: also bucket by account. Existing files stay as they are.")
    sql(spark, f"ALTER TABLE {TABLE} ADD PARTITION FIELD bucket(4, account_id)", show=False)
    sql(spark, f"""
        INSERT INTO {TABLE} VALUES
          (1008, 'ACC-02', 'DEPOSIT',    620.00, TIMESTAMP '2026-12-05 10:10:00', 'WEB'),
          (1009, 'ACC-05', 'WITHDRAWAL',  75.00, TIMESTAMP '2026-12-05 12:40:00', 'ATM')
        """, show=False)
    sql(spark, f"""
        SELECT spec_id, partition, record_count
        FROM {TABLE}.files
        ORDER BY spec_id, partition
        """)
    pause()

    # ------------------------------------------------------------------ 8
    step(8, "ROLLBACK a bad load",
         "A bad batch lands in production. One call moves the table back to the last good snapshot.")
    good_snapshot, _ = snapshot_ids(spark)[-1]
    sql(spark, f"""
        INSERT INTO {TABLE} VALUES
          (9999, 'ACC-??', 'DEPOSIT', -1000000.00, TIMESTAMP '2026-12-05 23:59:00', NULL)
        """, show=False)
    sql(spark, f"SELECT count(*) AS row_count, min(amount) AS smallest_amount FROM {TABLE}")
    sql(spark, f"CALL {CATALOG}.system.rollback_to_snapshot('{NAMESPACE}.{TABLE_NAME}', {good_snapshot})")
    sql(spark, f"SELECT count(*) AS row_count, min(amount) AS smallest_amount FROM {TABLE}")
    pause()

    # ------------------------------------------------------------------ 9
    step(9, "MAINTENANCE: compact small files, expire old snapshots",
         "Many small commits create many small files. These two procedures keep the table healthy.")
    note("Simulate a trickle of tiny commits: three single-row inserts into the same day.")
    for txn_id, account, amount, minute in ((1010, "ACC-02", "40.00", "01"),
                                            (1011, "ACC-05", "55.00", "02"),
                                            (1012, "ACC-02", "60.00", "03")):
        sql(spark, f"INSERT INTO {TABLE} VALUES ({txn_id}, '{account}', 'DEPOSIT', {amount}, "
                   f"TIMESTAMP '2026-12-05 15:{minute}:00', 'WEB')", show=False)
    partition_health = f"""
        SELECT partition, spec_id, count(*) AS data_files, sum(record_count) AS row_count
        FROM {TABLE}.files
        GROUP BY partition, spec_id
        ORDER BY partition
        """
    sql(spark, partition_health)
    note("Compaction: the 4 small files of 5 Dec become 1. Older files move to the new day+bucket layout.")
    sql(spark, f"""
        CALL {CATALOG}.system.rewrite_data_files(
          table   => '{NAMESPACE}.{TABLE_NAME}',
          options => map('min-input-files', '2')
        )
        """, columns=["rewritten_data_files_count", "added_data_files_count"])
    sql(spark, partition_health)
    note("Expire history we no longer need (this is what bounds time travel and storage cost):")
    sql(spark, f"""
        CALL {CATALOG}.system.expire_snapshots(
          table       => '{NAMESPACE}.{TABLE_NAME}',
          older_than  => TIMESTAMP '2099-01-01 00:00:00',
          retain_last => 1
        )
        """, columns=["deleted_data_files_count", "deleted_manifest_files_count",
                      "deleted_manifest_lists_count"])
    sql(spark, f"SELECT snapshot_id, committed_at, operation FROM {TABLE}.snapshots")
    show_storage(spark, warehouse, "final state", collapse_metadata=True)
    sql(spark, f"SELECT * FROM {TABLE} ORDER BY txn_id")

    print(f"{BOLD}{GREEN} Done. One table: ACID writes, MERGE ingestion, time travel, schema and "
          f"partition evolution, rollback, maintenance.{RESET}\n")


def main() -> None:
    global INTERACTIVE
    parser = argparse.ArgumentParser(description="Spark + Iceberg lakehouse POC")
    parser.add_argument("--auto", action="store_true", help="run without pausing between steps")
    args = parser.parse_args()
    INTERACTIVE = not args.auto

    warehouse = warehouse_location()
    spark = build_spark(warehouse)
    try:
        run(spark, warehouse)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
