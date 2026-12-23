# Iceberg lakehouse assignment

This is the GitHub activity that follows the session "Building a Transactional Lakehouse on Azure Data Lake with Apache Iceberg and Spark". You build an Iceberg orders table with Spark and publish your work in your own fork of this repository.

| | |
|---|---|
| **Activity** | Build an orders table and publish it, about 90 minutes |
| **You need** | A GitHub account, and the demo in the [`starter/`](starter/) folder |
| **Hand in** | The link to your fork |

## What is in this repository

| Path | What it is |
|---|---|
| [`starter/`](starter/) | The demo from the session. Its README has the setup and run steps. |
| [`SUBMISSION.md`](SUBMISSION.md) | Template for your run command and written answers |

## Before you start

1. Fork this repository to your own GitHub account with the **Fork** button at the top right.
2. Clone your fork:

   ```
   git clone https://github.com/<your-username>/iceberg-lakehouse-assignment.git
   ```

3. Follow [`starter/README.md`](starter/README.md) to set up Spark, then run the demo once.

---

## The activity: build an orders table and publish it in your fork

The demo used a bank transactions table. Build the same kind of table for online orders, take it through the main Iceberg features, and push the code and the results to your fork.

You can start from [`starter/iceberg_lakehouse_poc.py`](starter/iceberg_lakehouse_poc.py).

### 1. Create the table

Write a PySpark script named `orders_lakehouse.py` in the root of your fork. It creates this Iceberg table:

```sql
CREATE TABLE lakehouse.shop.orders (
  order_id     BIGINT,
  customer_id  STRING,
  status       STRING,
  amount       DECIMAL(12,2),
  order_ts     TIMESTAMP
)
USING iceberg
PARTITIONED BY (days(order_ts))
```

### 2. Take the table through six operations

The script runs these in order and prints the result of each one.

1. **Insert.** Add at least 6 orders, spread over at least 2 different days.
2. **Ingest with MERGE.** Merge a batch that changes 2 existing orders and adds 2 new ones, matched on `order_id`. Run the same MERGE twice. Print the row count after each run.
3. **Time travel.** Print the row count of the first snapshot and the current row count.
4. **Evolve the schema.** Add a column `payment_method`. Insert one order that fills it. Print the table so that the older rows show `NULL` in the new column.
5. **Evolve the partitioning.** Add the partition field `bucket(4, customer_id)`. Insert one more order. Print `spec_id` and `partition` from the `orders.files` metadata table.
6. **Roll back.** Insert one order that is clearly wrong, such as a negative amount. Roll back to the snapshot before it. Print the row count before and after the rollback.

### 3. Save the output

Run the script from start to finish and save what it prints as `output.txt` in the root of your fork.

### 4. Fill in the submission file

Open [`SUBMISSION.md`](SUBMISSION.md). Give the one command that runs your script, and answer the two questions in it.

### 5. Commit as you go

Make at least three commits. Each commit message says what changed. Push them to your fork.

Keep the virtual environment, the warehouse folder and any credentials out of your fork. The `.gitignore` already excludes the usual ones.

### Optional

Add a seventh operation. Make three single-row inserts into the same day, then run `rewrite_data_files`. Print the number of data files before and after.

---

## What to hand in

Your fork, holding these three files in its root:

| File | What it holds |
|---|---|
| `orders_lakehouse.py` | Your script |
| `output.txt` | The output of one full run |
| `SUBMISSION.md` | The run command and your two written answers |

Send the link to your fork to the session presenter.

## How it is checked

- The fork opens and holds the three files.
- The script runs from start to finish with the command in your `SUBMISSION.md`.
- The row count is the same after the second MERGE as after the first.
- The first snapshot shows a different row count from the current table.
- The `orders.files` output shows two different `spec_id` values.
- The wrong order is gone after the rollback.
- Your written answers agree with your `output.txt`.
- The fork holds no credentials, no virtual environment and no warehouse files.
