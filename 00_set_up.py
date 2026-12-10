# Databricks notebook source
# MAGIC %sql
# MAGIC -- =====================================================================
# MAGIC -- Data Gap Monitor - Step 1: one-time setup (everything in dev_bronze)
# MAGIC -- Run this once in the SQL editor or in a %sql notebook cell (Serverless).
# MAGIC --
# MAGIC --   dev_bronze.asia.orders           source table   (loaded from samples.tpch.orders)
# MAGIC --   dev_bronze.asia.orders_monthly   target table   (filled month by month by the job)
# MAGIC --   dev_bronze.gapfinder.control     which tables the app monitors
# MAGIC --   dev_bronze.gapfinder.load_status one row per table per month (green/yellow/red)
# MAGIC --
# MAGIC -- Serverless workspace: no MANAGED LOCATION needed, default storage is used.
# MAGIC -- =====================================================================
# MAGIC
# MAGIC CREATE CATALOG IF NOT EXISTS dev_bronze;
# MAGIC CREATE SCHEMA  IF NOT EXISTS dev_bronze.asia;        -- source + target data
# MAGIC CREATE SCHEMA  IF NOT EXISTS dev_bronze.gapfinder;   -- control + status tables
# MAGIC
# MAGIC
# MAGIC CREATE SCHEMA  IF NOT EXISTS dev_bronze.common;  
# MAGIC CREATE SCHEMA  IF NOT EXISTS dev_bronze.africa; 
# MAGIC CREATE SCHEMA  IF NOT EXISTS dev_bronze.america; 
# MAGIC CREATE SCHEMA  IF NOT EXISTS dev_bronze.europe; 
# MAGIC CREATE SCHEMA  IF NOT EXISTS dev_bronze.middle_east; 

# COMMAND ----------

env     = "dev"
regions = ["africa", "america", "asia", "europe", "middle_east"]
BR, SV, GD = f"{env}_bronze", f"{env}_silver", f"{env}_gold"
AUDIT = """,
  _ingested_at TIMESTAMP COMMENT 'When the row was loaded',
  _source      STRING    COMMENT 'Source table the row came from'"""
def create_table(fq_name, columns, comment, audit=False):
    cols = columns + (AUDIT if audit else "")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {fq_name} ({cols}) COMMENT '{comment}'")
    print("✔", fq_name)


# COMMAND ----------

bronze_common = {
  "region":   ("r_regionkey BIGINT, r_name STRING, r_comment STRING", "Raw TPC-H region"),
  "nation":   ("n_nationkey BIGINT, n_name STRING, n_regionkey BIGINT, n_comment STRING", "Raw TPC-H nation"),
  "part":     ("""p_partkey BIGINT, p_name STRING, p_mfgr STRING, p_brand STRING, p_type STRING,
                 p_size INT, p_container STRING, p_retailprice DECIMAL(18,2), p_comment STRING""", "Raw TPC-H part"),
  "supplier": ("""s_suppkey BIGINT, s_name STRING, s_address STRING, s_nationkey BIGINT,
                 s_phone STRING, s_acctbal DECIMAL(18,2), s_comment STRING""", "Raw TPC-H supplier"),
  "partsupp": ("""ps_partkey BIGINT, ps_suppkey BIGINT, ps_availqty INT,
                 ps_supplycost DECIMAL(18,2), ps_comment STRING""", "Raw TPC-H partsupp"),
}
bronze_regional = {
  "customer": ("""c_custkey BIGINT, c_name STRING, c_address STRING, c_nationkey BIGINT, c_phone STRING,
                 c_acctbal DECIMAL(18,2), c_mktsegment STRING, c_comment STRING""", "Raw TPC-H customer"),
  "orders":   ("""o_orderkey BIGINT, o_custkey BIGINT, o_orderstatus STRING, o_totalprice DECIMAL(18,2),
                 o_orderdate DATE, o_orderpriority STRING, o_clerk STRING, o_shippriority INT, o_comment STRING""",
               "Raw TPC-H orders"),
  "lineitem": ("""l_orderkey BIGINT, l_partkey BIGINT, l_suppkey BIGINT, l_linenumber INT,
                 l_quantity DECIMAL(18,2), l_extendedprice DECIMAL(18,2), l_discount DECIMAL(18,2),
                 l_tax DECIMAL(18,2), l_returnflag STRING, l_linestatus STRING, l_shipdate DATE,
                 l_commitdate DATE, l_receiptdate DATE, l_shipinstruct STRING, l_shipmode STRING,
                 l_comment STRING""", "Raw TPC-H lineitem"),
}
for t, (cols, cmt) in bronze_common.items():
    create_table(f"{BR}.common.{t}", cols, cmt, audit=True)
for r in regions:
    for t, (cols, cmt) in bronze_regional.items():
        create_table(f"{BR}.{r}.{t}", cols, f"{cmt} - {r} sales region", audit=True)


# COMMAND ----------

dbutils.widgets.text("env", "dev")
env     = dbutils.widgets.get("env")
BR      = f"{env}_bronze"
SRC     = "samples.tpch"
regions = ["africa", "america", "asia", "europe", "middle_east"]
def load(target, select_sql, source):
    spark.sql(f"""
        INSERT OVERWRITE {target}
        SELECT q.*, current_timestamp(), '{source}' FROM ({select_sql}) q
    """)
    print(f"✔ {target}: {spark.table(target).count():,} rows")


# COMMAND ----------

for t in ["region", "nation", "part", "supplier", "partsupp"]:
    load(f"{BR}.common.{t}", f"SELECT * FROM {SRC}.{t}", f"{SRC}.{t}")


# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW customer_region AS
SELECT c.c_custkey,
       lower(replace(trim(r.r_name), ' ', '_')) AS region_schema   -- e.g. 'middle_east'
FROM {SRC}.customer c
JOIN {SRC}.nation n ON c.c_nationkey = n.n_nationkey
JOIN {SRC}.region r ON n.n_regionkey = r.r_regionkey
""")
display(spark.sql("SELECT region_schema, COUNT(*) AS customers FROM customer_region GROUP BY 1 ORDER BY 1"))


# COMMAND ----------

for r in regions:
    load(f"{BR}.{r}.orders", f"""
        SELECT o.* FROM {SRC}.orders o
        JOIN customer_region cr ON o.o_custkey = cr.c_custkey
        WHERE cr.region_schema = '{r}'""", f"{SRC}.orders")


# COMMAND ----------

# MAGIC %sql
# MAGIC -- Optional, for the demo: remove one month from the source so the matrix
# MAGIC -- also shows a grey "no source" cell.
# MAGIC -- DELETE FROM dev_bronze.asia.orders WHERE date_format(o_orderdate, 'yyyy-MM') = '1995-07';
# MAGIC
# MAGIC -- ---------------------------------------------------------------------
# MAGIC -- 2. Target table: same columns as the source, plus load_month + loaded_at.
# MAGIC --    WHERE 1 = 0 copies the structure only (no rows).
# MAGIC -- ---------------------------------------------------------------------
# MAGIC CREATE TABLE IF NOT EXISTS dev_bronze.asia.orders_monthly
# MAGIC CLUSTER BY (load_month)
# MAGIC AS
# MAGIC SELECT
# MAGIC   *,
# MAGIC   CAST(NULL AS STRING)    AS load_month,   -- 'YYYY-MM'
# MAGIC   CAST(NULL AS TIMESTAMP) AS loaded_at
# MAGIC FROM dev_bronze.asia.orders
# MAGIC WHERE 1 = 0;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ---------------------------------------------------------------------
# MAGIC -- 3. Control table: one row per table the app should monitor.
# MAGIC -- ---------------------------------------------------------------------
# MAGIC CREATE TABLE IF NOT EXISTS dev_bronze.gapfinder.control (
# MAGIC   table_name    STRING  COMMENT 'Short name shown in the UI',
# MAGIC   source_table  STRING  COMMENT 'Full name of the source table',
# MAGIC   target_table  STRING  COMMENT 'Full name of the target table',
# MAGIC   date_column   STRING  COMMENT 'Date column in the source used to split by month',
# MAGIC   active        BOOLEAN
# MAGIC );
# MAGIC
# MAGIC MERGE INTO dev_bronze.gapfinder.control AS t
# MAGIC USING (
# MAGIC   SELECT 'asia_orders'                    AS table_name,
# MAGIC          'dev_bronze.asia.orders'         AS source_table,
# MAGIC          'dev_bronze.asia.orders_monthly' AS target_table,
# MAGIC          'o_orderdate'                    AS date_column,
# MAGIC          true                             AS active
# MAGIC ) AS s
# MAGIC ON t.table_name = s.table_name
# MAGIC WHEN MATCHED THEN UPDATE SET *
# MAGIC WHEN NOT MATCHED THEN INSERT *;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ---------------------------------------------------------------------
# MAGIC -- 4. Status table: one row per table per month. The app reads only this.
# MAGIC --    status: OK (green), MISMATCH (yellow), MISSING (red),
# MAGIC --            NO_SOURCE (grey - source has no data either)
# MAGIC -- ---------------------------------------------------------------------
# MAGIC CREATE TABLE IF NOT EXISTS dev_bronze.gapfinder.load_status (
# MAGIC   table_name    STRING,
# MAGIC   load_month    STRING,
# MAGIC   source_count  BIGINT,
# MAGIC   target_count  BIGINT,
# MAGIC   status        STRING,
# MAGIC   checked_at    TIMESTAMP
# MAGIC );
# MAGIC
# MAGIC -- ---------------------------------------------------------------------
# MAGIC -- Checks
# MAGIC -- ---------------------------------------------------------------------
# MAGIC SELECT * FROM dev_bronze.gapfinder.control;
# MAGIC
# MAGIC SELECT date_format(o_orderdate, 'yyyy-MM') AS month, count(*) AS rows_in_source
# MAGIC FROM dev_bronze.asia.orders
# MAGIC GROUP BY 1
# MAGIC ORDER BY 1;