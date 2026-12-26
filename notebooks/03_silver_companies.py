# Databricks notebook source
import json
import re

from pyspark.sql import functions as F


dbutils.widgets.text("batch_id", "")
batch_id = dbutils.widgets.get("batch_id")
assert re.fullmatch(r"[0-9]{8}_[0-9]{6}_[0-9]{6}", batch_id)

landing = "/Volumes/capital_lake/landing/ingestion_batches"
manifest = json.loads(dbutils.fs.head(f"{landing}/{batch_id}/manifest.json", 1_000_000))
assert manifest["batch_id"] == batch_id and manifest["test_run"] is False

reference = manifest.get("reference")
if reference is None and any(file.name == "state.json" for file in dbutils.fs.ls(landing)):
    state = json.loads(dbutils.fs.head(f"{landing}/state.json", 1_000_000))
    reference = state.get("reference")

if reference is None:
    # Existing workspaces may have a manually staged reference snapshot.
    reference_path = "/Volumes/capital_lake/landing/company_reference/company_reference.parquet"
else:
    assert re.fullmatch(r"[0-9]{8}_[0-9]{6}_[0-9]{6}", reference["batch_id"])
    assert reference["file"] == "company_reference.parquet"
    reference_path = f"{landing}/{reference['batch_id']}/{reference['file']}"

# COMMAND ----------

reference_df = spark.read.parquet(reference_path)
assert set(reference_df.columns) == {"cik", "company_name", "ticker", "exchange"}

if reference is not None:
    assert reference_df.count() == reference["rows"], "Reference row count differs from manifest"

assert not reference_df.filter(
    F.col("cik").isNull() | ~F.col("cik").rlike(r"^[0-9]{10}$")
).take(1), "Invalid reference CIK"

reference_grouped = (
    reference_df
    .groupBy("cik")
    .agg(F.sort_array(F.collect_set(F.struct("ticker", "exchange"))).alias("listings"))
)

silver_df = spark.table("capital_lake.silver.financial_facts")
companies_df = (
    silver_df
    .groupBy("cik")
    .agg(F.max(F.struct("filed", "company_name")).getField("company_name").alias("company_name"))
)

company_dimension = companies_df.join(reference_grouped, on="cik", how="left")

# COMMAND ----------

(
    company_dimension.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("capital_lake.silver.companies")
)
