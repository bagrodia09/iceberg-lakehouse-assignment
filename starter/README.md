# Iceberg lakehouse demo: Apache Spark + Apache Iceberg

This is the demo from the session "Building a Transactional Lakehouse on Azure Data Lake with Apache Iceberg and Spark".

One script takes a single Iceberg table through its whole life in nine steps. It prints every SQL statement, the result, and the files that appear in storage.

If you only want to read the results, open `expected_output.txt`. You do not need to install anything for that.

## What is in this folder

| File | What it is |
|---|---|
| `iceberg_lakehouse_poc.py` | The demo. All the SQL is in this file. |
| `setup_wsl.sh` | One-time setup: a Python virtual environment with PySpark. |
| `run_demo.sh` | Runs the demo on Linux or inside WSL. |
| `run_demo.cmd` | Runs the demo from Windows by calling WSL. |
| `expected_output.txt` | The output of a real run. |

## What you need

- Linux, or Windows with WSL. The demo was built and tested on WSL Ubuntu. Use WSL on Windows, because Spark cannot write local files on plain Windows without extra setup.
- Java 17
- Python 3.10 or newer, with the `venv` module
- Internet access on the first run. Spark downloads the Iceberg jar from Maven Central once and then reuses it.

## Setup (once)

Open a Linux or WSL terminal in this folder and run:

```bash
sudo apt-get install -y openjdk-17-jre-headless python3-venv
bash setup_wsl.sh
```

The setup creates `~/iceberg-demo/.venv` and installs PySpark 4.1.4 into it.

## Run

From a Linux or WSL terminal:

```bash
bash run_demo.sh          # press Enter to move from step to step
bash run_demo.sh --auto   # no pauses
```

From Windows (Command Prompt or PowerShell), in this folder:

```
.\run_demo.cmd
.\run_demo.cmd --auto
```

A full run takes about 15 seconds without pauses. The first run takes longer because of the jar download.

If a run fails, the Spark log is in `~/iceberg-demo/last_run.log`.

## The nine steps

| Step | What it shows |
|---|---|
| 1 | `CREATE TABLE ... USING iceberg`, partitioned by `days(txn_ts)` (hidden partitioning) |
| 2 | `INSERT`: every write is one atomic commit and one snapshot |
| 3 | Row-level `UPDATE` and `DELETE` with ACID guarantees |
| 4 | `MERGE INTO` for ingestion, then the same batch again to show that a retry adds no duplicates |
| 5 | Snapshots and time travel with `VERSION AS OF` and `TIMESTAMP AS OF` |
| 6 | Schema evolution: `ADD COLUMN` and `RENAME COLUMN` without rewriting data |
| 7 | Partition evolution: `ADD PARTITION FIELD bucket(4, account_id)` on a live table |
| 8 | A bad load, then `rollback_to_snapshot` to undo it |
| 9 | Maintenance: `rewrite_data_files` to compact small files, `expire_snapshots` to clean up |

## Where the table is stored

By default the table is stored on your own machine, in `~/iceberg-demo/warehouse/bank/transactions`. Open that folder after a run to see the `metadata/` and `data/` folders that the session described.

Every run drops the table and creates it again, so you can run the demo as often as you like.

## Using Azure Data Lake Storage Gen2 instead

The script switches to ADLS when you set a warehouse location that starts with `abfss://`. Give it one credential through an environment variable. Do not put keys in the script.

```bash
export LAKEHOUSE_WAREHOUSE="abfss://<container>@<account>.dfs.core.windows.net/warehouse"
export AZURE_STORAGE_KEY="<storage account access key>"      # or AZURE_STORAGE_SAS_TOKEN
bash run_demo.sh
```

Two things to know before you rely on this:

- The ADLS path has not been run end to end against a real storage account. Only the local run was tested. Spark does resolve the extra `hadoop-azure` dependency.
- The demo uses Iceberg's Hadoop catalog, which is fine for learning. For production, use a real catalog such as a REST catalog, and Microsoft Entra ID authentication instead of an account key.

## Versions

- PySpark 4.1.4
- Apache Iceberg 1.12.0 (`iceberg-spark-runtime-4.1_2.13`)
- Java 17
- Iceberg table format version 2
