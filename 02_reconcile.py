# Databricks notebook source
# MAGIC %md
# MAGIC # Data Gap Monitor - Reconcile
# MAGIC Compares row counts per month between source and target and updates the status table.
# MAGIC
# MAGIC **Parameters** (job parameters with the same names fill these widgets):
# MAGIC - `table_name`: one `table_name` from the control table, or empty = all active tables
# MAGIC - `load_month`: one month `YYYY-MM`, or empty = all months
# MAGIC
# MAGIC Used three ways (the app never starts this job; it only reads the status table):
# MAGIC - After a load (task 2 of the load job) -> both set (just that month, very fast)
# MAGIC - Source table updated (table update trigger) -> both empty, or `table_name` set (whole table)
# MAGIC - Daily schedule, safety net -> both empty (everything)
# MAGIC
# MAGIC | status | meaning | UI colour |
# MAGIC |---|---|---|
# MAGIC | OK | counts match | green |
# MAGIC | MISMATCH | data loaded but counts differ | yellow |
# MAGIC | MISSING | source has data, target has none | red |
# MAGIC | NO_SOURCE | neither side has data | grey |

# COMMAND ----------
import re

from pyspark.sql import functions as F

CONTROL_TABLE = "dev_bronze.gapfinder.control"
STATUS_TABLE = "dev_bronze.gapfinder.load_status"

dbutils.widgets.text("table_name", "")
dbutils.widgets.text("load_month", "")

table_filter = dbutils.widgets.get("table_name").strip()
month_filter = dbutils.widgets.get("load_month").strip()

# Validate parameters (they can come from the app)
if table_filter and not re.fullmatch(r"[A-Za-z0-9_]+", table_filter):
    raise ValueError(f"Invalid table_name: '{table_filter}'")
if month_filter and not re.fullmatch(r"(19|20)\d{2}-(0[1-9]|1[0-2])", month_filter):
    raise ValueError(f"load_month must look like YYYY-MM, got: '{month_filter}'")

controls_df = spark.table(CONTROL_TABLE).filter(F.col("active"))
if table_filter:
    controls_df = controls_df.filter(F.col("table_name") == table_filter)
controls = controls_df.collect()

if table_filter and not controls:
    raise ValueError(f"'{table_filter}' is not an active table in {CONTROL_TABLE}")

print(f"Reconciling {len(controls)} table(s), month = {month_filter or 'all'}")

controls_df.show()



# COMMAND ----------

def reconcile(table_name: str, source_table: str, target_table: str, date_column: str, load_month: str = ""):
    month_of_row = F.date_format(F.to_date(F.col(date_column)), "yyyy-MM")

    src_rows = spark.table(source_table)
    tgt_rows = spark.table(target_table)
    if load_month:
        # Only one month: filter before grouping so Spark reads as little as possible
        src_rows = src_rows.filter(month_of_row == F.lit(load_month))
        tgt_rows = tgt_rows.filter(F.col("load_month") == F.lit(load_month))

    src = (
        src_rows.groupBy(month_of_row.alias("load_month"))
        .agg(F.count("*").alias("source_count"))
        .filter(F.col("load_month").isNotNull())
    )
    tgt = (
        tgt_rows.groupBy("load_month")
        .agg(F.count("*").alias("target_count"))
        .filter(F.col("load_month").isNotNull())
    )

    if load_month:
        calendar = spark.createDataFrame([(load_month,)], "load_month STRING")
        delete_clause = ""  # never delete other months when checking just one
    else:
        bad_dates = spark.table(source_table).filter(month_of_row.isNull()).count()
        if bad_dates:
            print(f"WARNING {table_name}: {bad_dates} source rows have a missing/invalid {date_column}")

        lo, hi = src.agg(F.min("load_month"), F.max("load_month")).first()
        if lo is None:
            print(f"{table_name}: source is empty, skipping")
            return
        calendar = spark.sql(f"""
            SELECT date_format(m, 'yyyy-MM') AS load_month
            FROM (SELECT explode(sequence(to_date('{lo}-01'), to_date('{hi}-01'), interval 1 month)) AS m)
        """)
        delete_clause = f"WHEN NOT MATCHED BY SOURCE AND t.table_name = '{table_name}' THEN DELETE"

    status_df = (
        calendar.join(src, "load_month", "left")
        .join(tgt, "load_month", "full")
        .fillna(0, ["source_count", "target_count"])
        .withColumn(
            "status",
            F.when((F.col("source_count") == 0) & (F.col("target_count") == 0), "NO_SOURCE")
            .when(F.col("target_count") == 0, "MISSING")
            .when(F.col("source_count") != F.col("target_count"), "MISMATCH")
            .otherwise("OK"),
        )
        .withColumn("table_name", F.lit(table_name))
        .withColumn("checked_at", F.current_timestamp())
        .select("table_name", "load_month", "source_count", "target_count", "status", "checked_at")
    )
    status_df.createOrReplaceTempView("new_status")

    spark.sql(f"""
        MERGE INTO {STATUS_TABLE} AS t
        USING new_status AS s
        ON t.table_name = s.table_name AND t.load_month = s.load_month
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        {delete_clause}
    """)

    summary = status_df.groupBy("status").count().collect()
    print(f"{table_name}: " + ", ".join(f"{r['status']}={r['count']}" for r in summary))


for c in controls:
    reconcile(c.table_name, c.source_table, c.target_table, c.date_column, month_filter)


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT table_name, status, count(*) AS months
# MAGIC FROM dev_bronze.gapfinder.load_status
# MAGIC GROUP BY ALL
# MAGIC ORDER BY table_name, status