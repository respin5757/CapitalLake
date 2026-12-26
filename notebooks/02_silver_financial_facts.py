# Databricks notebook source
# MAGIC %sql
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS capital_lake.silver;

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

bronze_df = spark.table(
    "capital_lake.bronze.financial_facts"
)

# COMMAND ----------

silver_df = bronze_df.withColumns({

    "end": F.to_date("end", "yyyy-MM-dd"), # Convert end
    "start": F.to_date("start", "yyyy-MM-dd"), # Convert start
    "filed": F.to_date("filed", "yyyy-MM-dd") # Convert filed

})

silver_df.printSchema()

# COMMAND ----------

silver_df.agg(
    F.count("*").alias("total_observations"),
    F.sum(F.when(F.col("cik").isNull(), 1).otherwise(0)).alias("null_ciks"),
    F.sum(F.when(F.col("concept").isNull(), 1).otherwise(0)).alias("null_concepts"),
    F.sum(F.when(F.col("val").isNull(), 1).otherwise(0)).alias("null_values"),
    F.sum(F.when(F.col("end").isNull(), 1).otherwise(0)).alias("null_end_date"),
    F.sum(F.when(F.col("filed").isNull(), 1).otherwise(0)).alias("null_filing_date"),
    F.sum(F.when(F.col("start").isNull(), 1).otherwise(0)).alias("null_start_date"),
    F.sum(F.when(F.col("start") > F.col("end"), 1).otherwise(0)).alias("invalid_dates")
).show()



# COMMAND ----------

observation_key = [
    "cik",
    "taxonomy",
    "concept",
    "unit",
    "start",
    "end",
    "accn"
]

# COMMAND ----------

duplicate_groups = (
    silver_df
    .groupBy(*observation_key)
    .count()
    .filter(F.col("count") > 1)
)

if duplicate_groups.take(1):
    raise ValueError("Duplicate observation keys in Bronze financial facts")


# COMMAND ----------

business_key = [
    col for col in observation_key if col != "accn"
]

business_key_df = (
    silver_df
    .groupBy(*business_key)
    .agg(
    F.count("*").alias("observation_count"),
    F.countDistinct("val").alias("distinct_value_count"),
    F.min("val").alias("min_value"),
    F.max("val").alias("max_value"),
    F.min("filed").alias("min_filed"),
    F.max("filed").alias("max_filed")
    )
)

business_key_df.show()

# COMMAND ----------

# category 1 : one reported observation
# category 2 : multiple reported observations with the same value
# category 3 : multiple reported observations with different values

classified_facts = (
    business_key_df
    .withColumn(
        "category",
        F.when(F.col("observation_count") == 1, 1)
        .when((F.col("observation_count") > 1) & (F.col("distinct_value_count") == 1), 2)
        .when((F.col("observation_count") > 1) & (F.col("distinct_value_count") > 1), 3)
        .otherwise(None)
    )
)

classified_facts.orderBy(F.col("distinct_value_count").desc()).show()


# COMMAND ----------

(
    classified_facts
    .filter(F.col("taxonomy") == "us-gaap")
    .filter(F.col("category") == 3)
    .orderBy(F.col("distinct_value_count").desc())
    .show(20, truncate=False)
)

# COMMAND ----------

(
    classified_facts
    .groupBy("taxonomy", "category")
    .count()
    .orderBy("taxonomy", "category")
    .show(100, truncate=False)
)

# COMMAND ----------

taxonomy_summary = (
    silver_df
    .groupBy("taxonomy")
    .agg(
        F.count("*").alias("observations"),
        F.countDistinct("cik").alias("companies"),
        F.countDistinct("concept").alias("concepts")
    )
    .withColumn(
        "percentage",
        F.round(F.col("observations") / F.sum("observations").over(Window.partitionBy()) * 100, 2)
    )
    .orderBy(F.col("observations").desc())
)

taxonomy_summary.show(truncate=False)

# COMMAND ----------

accounting_df = silver_df.filter(
    F.col("taxonomy").isin("us-gaap", "ifrs-full")
)

window_spec = (
    Window
    .partitionBy(*business_key)
    .orderBy(F.col("filed").desc())
)

latest_candidates = (
    accounting_df
    .withColumn("rank", F.dense_rank().over(window_spec))
    .filter(F.col("rank") == 1)
    .drop("rank")
)

latest_candidates.show()

all_records = F.count("*").alias("observation_count")
distinct_records = F.countDistinct("val").alias("distinct_value_count")

business_key_df = (
    latest_candidates
    .groupBy(*business_key)
    .agg(all_records, distinct_records)
    .filter(F.col("distinct_value_count") > 1)

)

business_key_df.show()

# COMMAND ----------

ambiguous_facts = business_key_df

join_condition = F.lit(True)

for col in business_key:
    join_condition = (
        join_condition
        & F.col(f"l.{col}").eqNullSafe(F.col(f"r.{col}"))
    )

unambiguous_candidates = (
    latest_candidates.alias("l")
    .join(
        ambiguous_facts.alias("r"),
        on=join_condition,
        how="left_anti"
    )
)


# COMMAND ----------

selection_window = (
    Window
    .partitionBy(*business_key)
    .orderBy(F.col("accn").desc())
)

latest_financial_facts = (
    unambiguous_candidates
    .withColumn("rank", F.row_number().over(selection_window))
    .filter(F.col("rank") == 1)
    .drop("rank")
)

print("Accounting observations:", accounting_df.count())
print("Latest candidates:", latest_candidates.count())
print("Ambiguous business keys:", ambiguous_facts.count())
print("Unambiguous candidates:", unambiguous_candidates.count())
print("Final financial facts:", latest_financial_facts.count())

# COMMAND ----------

latest_duplicates = (
    latest_financial_facts
    .groupBy(*business_key)
    .count()
    .filter(F.col("count") > 1)
)

latest_duplicates.count()

if latest_duplicates.count() > 0:
    raise ValueError("Duplicate business keys in latest financial facts")

# COMMAND ----------

(
    silver_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("capital_lake.silver.financial_facts")
)

(
    latest_financial_facts.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("capital_lake.silver.latest_financial_facts")
)

(
    ambiguous_facts.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("capital_lake.silver.ambiguous_financial_facts")
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT 'financial_facts' AS table_name, COUNT(*) AS records
# MAGIC FROM capital_lake.silver.financial_facts
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'latest_financial_facts', COUNT(*)
# MAGIC FROM capital_lake.silver.latest_financial_facts
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'ambiguous_financial_facts', COUNT(*)
# MAGIC FROM capital_lake.silver.ambiguous_financial_facts;

# COMMAND ----------

period_df = (
    latest_financial_facts
    .withColumn(
        "period_days",
        F.datediff(F.col("end"), F.col("start")) + 1
    )
    .withColumn(
        "period_type",
        F.when(F.col("start").isNull(), "instant")
        .when(F.col("period_days").between(80, 120), "quarterly")
        .when(F.col("period_days").between(165, 195), "half_year")
        .when(F.col("period_days").between(250, 285), "nine_month")
        .when(F.col("period_days").between(350, 380), "annual")
        .otherwise("other")
    )
)

# COMMAND ----------

period_summary = (
    period_df
    .groupBy("period_type")
    .agg(
        F.count("*").alias("observations"),
        F.countDistinct("cik").alias("companies"),
        F.min("period_days").alias("min_days"),
        F.max("period_days").alias("max_days")
    )
    .orderBy(F.col("observations").desc())
)

period_summary.show(truncate=False)

# COMMAND ----------

(
    period_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(
        "capital_lake.silver.period_financial_facts"
    )
)
