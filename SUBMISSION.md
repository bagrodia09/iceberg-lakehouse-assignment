# Submission

## How to run

 Command that used to execute the order_lakehouse script `~/iceberg-demo/.venv/bin/python orders_lakehouse.py`.

## Question 1: snapshots and operations

Which snapshots does your table have at the end, and which operation created each one? Use the `orders.snapshots` metadata table.

The table created 6 snapshots during the run, starting with the initial INSERT (7732487585523163280, append), followed by the two MERGE INTO runs (overwrite), the INSERT after adding payment_method (append), the INSERT after adding bucket(4, customer_id) (2299422471822406990, append), and the bad-order INSERT (7113135760101157115, append). Calling rollback_to_snapshot moved the table's current snapshot pointer from 7113135760101157115 back to 2299422471822406990, reducing the row count from 11 back to 10 while leaving the snapshot history intact until expired.

## Question 2: partition spec IDs

After the partition change, which `spec_id` do the old files have and which do the new files have? Why were the old files not rewritten?

After adding bucket(4, customer_id), the four existing data files for 2026-12-01 through 2026-12-04 keep spec_id = 0 (with NULL for the new bucket field), while the newly inserted file for 2026-12-05 has spec_id = 1 ({2026-12-05, 1}). Iceberg did not rewrite the old files because partition evolution is a metadata-only change—each data file records the partition spec it was written with, so Iceberg queries both layouts seamlessly without the cost of rewriting historical data.
