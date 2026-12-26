# Databricks notebook source

import json
import re
from pyspark.sql import functions as F

dbutils.widgets.text("batch_id", "")
batch_id = dbutils.widgets.get("batch_id")

assert re.fullmatch(r"\d{8}_\d{6}_\d{6}", batch_id)

landing_path = "/Volumes/capital_lake/landing/ingestion_batches"
batch_path = f"{landing_path}/{batch_id}"

target_table = "capital_lake.bronze.financial_facts"

# COMMAND ----------

manifest = json.loads(
    dbutils.fs.head(f"{batch_path}/manifest.json", 1000000)
)

pending = json.loads(
    dbutils.fs.head(f"{landing_path}/pending.json", 1000000)
)

root_files = [file.name for file in dbutils.fs.ls(landing_path)]

if "state.json" in root_files:
    state = json.loads(
        dbutils.fs.head(f"{landing_path}/state.json", 1000000)
    )
else:
    state = {"last_batch_id": None, "hashes": {}}

assert manifest["batch_id"] == batch_id
assert manifest["test_run"] is False
assert pending["batch_id"] == batch_id
assert manifest["base_batch_id"] == state["last_batch_id"]

companies = manifest["companies"]

if not companies:
    assert manifest.get("reference"), "Empty batch must contain a reference snapshot"
    dbutils.notebook.exit(f"{batch_id}: reference-only batch")

ciks = [company["cik"] for company in companies]

assert len(ciks) == len(set(ciks))
assert all(len(cik) == 10 and cik.isdigit() for cik in ciks)

assert all(
    company["file"] == f"CIK{company['cik']}.parquet"
    for company in companies
)

files = [
    f"{batch_path}/{company['file']}"
    for company in companies
]

# COMMAND ----------

bronze_df = (
    spark.read.options(ignoreMissingFiles="false", ignoreCorruptFiles="false").parquet(*files)
    .withColumn("source_file", F.col("_metadata.file_name"))
    .withColumn(
        "ingested_at",
        F.lit(manifest["created_at"]).cast("timestamp")
    )
)

expected_counts = {
    (company["file"], company["cik"]): company["rows"]
    for company in companies
}

actual_counts = {
    (row["source_file"], row["cik"]): row["count"]
    for row in bronze_df.groupBy("source_file", "cik").count().collect()
}

assert all(count > 0 for count in expected_counts.values())
assert actual_counts == expected_counts

original_df = spark.table(target_table)

assert dict(bronze_df.dtypes) == dict(original_df.dtypes)

original_counts = {
    row["cik"]: row["count"]
    for row in original_df.groupBy("cik").count().collect()
}

expected_final_counts = {
    **original_counts,
    **{cik: count for (_, cik), count in expected_counts.items()}
}

print("Incoming companies:", len(ciks))
print("Incoming rows:", sum(actual_counts.values()))

# COMMAND ----------

cik_list = ", ".join(f"'{cik}'" for cik in ciks)

predicate = f"cik IN ({cik_list})"

(
    bronze_df.select(*original_df.columns)
    .write
    .format("delta")
    .mode("overwrite")
    .option("replaceWhere", predicate)
    .saveAsTable(target_table)
)

# COMMAND ----------

updated_df = spark.table(target_table)

final_counts = {
    row["cik"]: row["count"]
    for row in updated_df.groupBy("cik").count().collect()
}

assert final_counts == expected_final_counts

print("Batch:", batch_id)
print("Companies refreshed:", len(ciks))
print("Total companies:", len(final_counts))
print("Total observations:", sum(final_counts.values()))
print("Bronze ingestion: PASS")
