# Databricks notebook source
# MAGIC %md
# MAGIC # Data Gap Monitor - give the app read access to the status tables
# MAGIC Run once after creating the app (and again if the app is recreated).
# MAGIC
# MAGIC The app's service principal ID is read from `config/gapfinder.properties`, which is
# MAGIC in `.gitignore` and never pushed. Template: `config/gapfinder.properties.example`.
# MAGIC
# MAGIC The app only needs the gapfinder schema, not the orders data itself.

# COMMAND ----------

import os
import re


def read_properties(path: str) -> dict:
    """Reads simple key=value lines; ignores blank lines and lines starting with #."""
    props = {}
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            props[key.strip()] = value.strip()
    return props


# The notebook runs with its own folder as the working directory
config_path = os.path.join(os.getcwd(), "config", "gapfinder.properties")
if not os.path.exists(config_path):
    raise FileNotFoundError(
        f"{config_path} not found. Copy config/gapfinder.properties.example to "
        "config/gapfinder.properties and fill in your values."
    )

props = read_properties(config_path)
sp_id = props.get("app_sp_client_id", "")
catalog = props.get("catalog", "dev_bronze")
schema = props.get("gapfinder_schema", "dev_bronze.gapfinder")

# Validate before using the values in SQL
if not re.fullmatch(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}", sp_id):
    raise ValueError("app_sp_client_id in gapfinder.properties is missing or not a valid ID")
if not re.fullmatch(r"[A-Za-z0-9_]+", catalog) or not re.fullmatch(r"[A-Za-z0-9_]+\.[A-Za-z0-9_]+", schema):
    raise ValueError("catalog or gapfinder_schema in gapfinder.properties is not a valid name")

print(f"Granting read access on {schema} to the app's service principal {sp_id[:8]}…")

# COMMAND ----------

for statement in [
    f"GRANT USE CATALOG ON CATALOG {catalog} TO `{sp_id}`",
    f"GRANT USE SCHEMA ON SCHEMA {schema} TO `{sp_id}`",
    f"GRANT SELECT ON SCHEMA {schema} TO `{sp_id}`",
]:
    spark.sql(statement)
    print("✔", statement.replace(sp_id, sp_id[:8] + "…"))

# COMMAND ----------

# Check: every grant on the schema (the app should be listed with USE SCHEMA and SELECT)
display(spark.sql(f"SHOW GRANTS ON SCHEMA {schema}"))
