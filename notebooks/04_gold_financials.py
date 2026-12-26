# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS capital_lake.gold;

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

facts_df = spark.table(
    "capital_lake.silver.period_financial_facts"
)

companies_df = spark.table(
    "capital_lake.silver.companies"
)

history_df = spark.table(
    "capital_lake.silver.financial_facts"
)

# COMMAND ----------

metric_mapping = [
    ("us-gaap", "Revenues",
     "revenue", "duration", 1),

    ("us-gaap", "SalesRevenueNet",
     "revenue", "duration", 2),

    ("us-gaap", "RevenueFromContractWithCustomerExcludingAssessedTax",
     "revenue", "duration", 3),

    ("us-gaap", "OperatingIncomeLoss",
     "operating_income", "duration", 1),

    ("us-gaap", "NetIncomeLoss",
     "net_income", "duration", 1),

    ("us-gaap", "Assets",
     "total_assets", "instant", 1),

    ("us-gaap", "Liabilities",
     "total_liabilities", "instant", 1),

    ("us-gaap", "StockholdersEquity",
     "equity", "instant", 1),

    ("us-gaap", "NetCashProvidedByUsedInOperatingActivities",
     "operating_cash_flow", "duration", 1)
]

mapping_columns = [
    "taxonomy",
    "concept",
    "metric_name",
    "period_kind",
    "priority"
]

mapping_df = spark.createDataFrame(
    metric_mapping,
    mapping_columns
)

mapping_df.show(truncate=False)

# COMMAND ----------

mapped_df = (
    facts_df
    .join(
        F.broadcast(mapping_df),
        on=["taxonomy", "concept"],
        how="inner"
    )
    .filter(F.col("unit") == "USD")
    .filter(
        (
            (F.col("period_kind") == "instant")
            & (F.col("period_type") == "instant")
        )
        |
        (
            (F.col("period_kind") == "duration")
            & F.col("period_type").isin(
                "quarterly",
                "half_year",
                "nine_month",
                "annual"
            )
        )
    )
)

# COMMAND ----------


entity_key = ["cik", "taxonomy", "unit"]

anchor_concepts = [
    "Revenues",
    "SalesRevenueNet",
    "RevenueFromContractWithCustomerExcludingAssessedTax",
    "NetIncomeLoss",
    "OperatingIncomeLoss",
    "NetCashProvidedByUsedInOperatingActivities"
]

anchor_df = (
    history_df
    .filter(F.col("taxonomy") == "us-gaap")
    .filter(F.col("unit") == "USD")
    .filter(F.col("concept").isin(anchor_concepts))
    .filter(F.col("start").isNotNull())
    .filter(F.col("fy").isNotNull())
    .withColumn(
        "period_days",
        F.datediff("end", "start") + 1
    )
    .withColumn(
        "filing_delay",
        F.datediff("filed", "end")
    )
    .withColumn(
        "fiscal_quarter",
        F.when(
            F.col("form").isin("10-K", "10-K/A")
            & (F.col("fp") == "FY")
            & F.col("period_days").between(350, 380)
            & F.col("filing_delay").between(0, 180),
            4
        )
        .when(
            F.col("form").isin("10-Q", "10-Q/A")
            & (F.col("fp") == "Q1")
            & F.col("period_days").between(80, 120)
            & F.col("filing_delay").between(0, 120),
            1
        )
        .when(
            F.col("form").isin("10-Q", "10-Q/A")
            & (F.col("fp") == "Q2")
            & F.col("period_days").between(165, 195)
            & F.col("filing_delay").between(0, 120),
            2
        )
        .when(
            F.col("form").isin("10-Q", "10-Q/A")
            & (F.col("fp") == "Q3")
            & F.col("period_days").between(250, 285)
            & F.col("filing_delay").between(0, 120),
            3
        )
    )
    .filter(F.col("fiscal_quarter").isNotNull())
    .select(
        *entity_key,
        F.col("fy").cast("int").alias("fiscal_year"),
        "fiscal_quarter",
        F.col("start").alias("fiscal_year_start"),
        F.col("end").alias("period_end")
    )
    .distinct()
)


# COMMAND ----------

anchor_key = entity_key + [
    "fiscal_year",
    "fiscal_quarter"
]

anchor_groups = (
    anchor_df
    .groupBy(*anchor_key)
    .agg(
        F.collect_set(
            F.struct(
                "fiscal_year_start",
                "period_end"
            )
        ).alias("boundaries")
    )
)

fiscal_anchors = (
    anchor_groups
    .filter(F.size("boundaries") == 1)
    .withColumn("boundary", F.col("boundaries")[0])
    .select(
        *anchor_key,
        F.col("boundary.fiscal_year_start").alias(
            "fiscal_year_start"
        ),
        F.col("boundary.period_end").alias("period_end")
    )
)

# Exclude fiscal years with inconsistent start dates.
year_key = entity_key + ["fiscal_year"]

consistent_years = (
    fiscal_anchors
    .groupBy(*year_key)
    .agg(
        F.countDistinct("fiscal_year_start")
        .alias("distinct_starts")
    )
    .filter(F.col("distinct_starts") == 1)
    .select(*year_key)
)

fiscal_anchors = fiscal_anchors.join(
    consistent_years,
    on=year_key,
    how="inner"
)

# COMMAND ----------

fiscal_anchors.groupBy("fiscal_quarter").agg(
    F.count("*").alias("periods"),
    F.countDistinct("cik").alias("companies")
).orderBy("fiscal_quarter").show()

# COMMAND ----------

calendar_window = (
    Window
    .partitionBy(
        *entity_key,
        "fiscal_year",
        "fiscal_year_start"
    )
    .orderBy("fiscal_quarter")
)

quarterly_periods = (
    fiscal_anchors
    .withColumn(
        "previous_end",
        F.lag("period_end").over(calendar_window)
    )
    .withColumn(
        "previous_quarter",
        F.lag("fiscal_quarter").over(calendar_window)
    )
    .withColumn(
        "period_start",
        F.when(
            F.col("fiscal_quarter") == 1,
            F.col("fiscal_year_start")
        )
        .when(
            F.col("previous_quarter")
            == F.col("fiscal_quarter") - 1,
            F.date_add("previous_end", 1)
        )
    )
    .filter(F.col("period_start").isNotNull())
    .withColumn(
        "quarter_days",
        F.datediff("period_end", "period_start") + 1
    )
    .filter(F.col("quarter_days").between(80, 120))
    .drop(
        "previous_end",
        "previous_quarter",
        "quarter_days"
    )
)

annual_periods = (
    fiscal_anchors
    .filter(F.col("fiscal_quarter") == 4)
    .withColumn(
        "period_start",
        F.col("fiscal_year_start")
    )
    .withColumn("fiscal_quarter", F.lit(0))
)

reporting_periods = annual_periods.unionByName(
    quarterly_periods
)

reporting_periods.groupBy("fiscal_quarter").count().orderBy(
    "fiscal_quarter"
).show()

# COMMAND ----------

period_key = entity_key + [
    "fiscal_year",
    "fiscal_year_start",
    "fiscal_quarter",
    "period_start",
    "period_end"
]

p = reporting_periods.alias("p")
m = mapped_df.alias("m")

direct_condition = (
    (F.col("p.cik") == F.col("m.cik"))
    & (F.col("p.taxonomy") == F.col("m.taxonomy"))
    & (F.col("p.unit") == F.col("m.unit"))
    & (F.col("p.period_end") == F.col("m.end"))
    & (
        (F.col("m.period_kind") == "instant")
        |
        (
            (F.col("m.period_kind") == "duration")
            & (F.col("p.period_start") == F.col("m.start"))
        )
    )
)

direct_metrics = (
    p.join(m, direct_condition, "inner")
    .select(
        *[F.col(f"p.{c}").alias(c) for c in period_key],
        F.col("m.metric_name"),
        F.col("m.concept"),
        F.col("m.priority"),
        F.col("m.val"),
        F.col("m.accn").alias("source_accession"),
        F.col("m.filed").alias("source_filed"),
        F.lit(None).cast("string").alias("prior_accession"),
        F.lit(None).cast("date").alias("prior_filed"),
        F.lit("reported").alias("value_method")
    )
)

# COMMAND ----------

duration_metrics = mapped_df.filter(
    F.col("period_kind") == "duration"
)

p = quarterly_periods.filter(
    F.col("fiscal_quarter").between(2, 4)
).alias("p")

current = duration_metrics.alias("cur")
previous = duration_metrics.alias("prev")

current_condition = (
    (F.col("p.cik") == F.col("cur.cik"))
    & (F.col("p.taxonomy") == F.col("cur.taxonomy"))
    & (F.col("p.unit") == F.col("cur.unit"))
    & (
        F.col("p.fiscal_year_start")
        == F.col("cur.start")
    )
    & (F.col("p.period_end") == F.col("cur.end"))
)

previous_condition = (
    (F.col("cur.cik") == F.col("prev.cik"))
    & (F.col("cur.taxonomy") == F.col("prev.taxonomy"))
    & (F.col("cur.unit") == F.col("prev.unit"))
    & (F.col("cur.concept") == F.col("prev.concept"))
    & (F.col("cur.start") == F.col("prev.start"))
    & (
        F.date_sub(F.col("p.period_start"), 1)
        == F.col("prev.end")
    )
)

derived_metrics = (
    p.join(current, current_condition, "inner")
    .join(previous, previous_condition, "inner")
    .select(
        *[F.col(f"p.{c}").alias(c) for c in period_key],
        F.col("cur.metric_name"),
        F.col("cur.concept"),
        F.col("cur.priority"),
        (
            F.col("cur.val") - F.col("prev.val")
        ).alias("val"),
        F.col("cur.accn").alias("source_accession"),
        F.col("cur.filed").alias("source_filed"),
        F.col("prev.accn").alias("prior_accession"),
        F.col("prev.filed").alias("prior_filed"),
        F.lit("derived").alias("value_method")
    )
)

# COMMAND ----------

all_candidates = direct_metrics.unionByName(
    derived_metrics
)

selection_window = (
    Window
    .partitionBy(*period_key, "metric_name")
    .orderBy(
        F.col("priority").asc(),
        F.when(
            F.col("value_method") == "reported", 0
        ).otherwise(1).asc(),
        F.col("source_filed").desc(),
        F.col("source_accession").desc()
    )
)

selected_metrics = (
    all_candidates
    .withColumn(
        "selection_rank",
        F.row_number().over(selection_window)
    )
    .filter(F.col("selection_rank") == 1)
    .drop("selection_rank")
)

selected_metrics.groupBy(
    "metric_name",
    "value_method"
).count().orderBy(
    "metric_name",
    "value_method"
).show(30, truncate=False)

# COMMAND ----------

metric_names = [
    "revenue",
    "operating_income",
    "net_income",
    "total_assets",
    "total_liabilities",
    "equity",
    "operating_cash_flow"
]

metric_aggregations = [
    F.max(
        F.when(
            F.col("metric_name") == metric,
            F.col("val")
        )
    ).alias(metric)
    for metric in metric_names
]

source_entry = F.struct(
    F.col("metric_name").alias("key"),
    F.struct(
        F.col("concept"),
        F.col("value_method"),
        F.col("source_accession"),
        F.col("source_filed"),
        F.col("prior_accession"),
        F.col("prior_filed")
    ).alias("value")
)

wide_financials = (
    selected_metrics
    .groupBy(*period_key)
    .agg(
        *metric_aggregations,
        F.map_from_entries(
            F.collect_list(source_entry)
        ).alias("metric_sources")
    )
)

financials_df = (
    reporting_periods
    .join(
        wide_financials,
        on=period_key,
        how="left"
    )
    .join(
        companies_df,
        on="cik",
        how="left"
    )
    .withColumnRenamed("unit", "currency")
)

# COMMAND ----------

def safe_ratio(numerator, denominator):
    return F.when(
        F.col(denominator) > 0,
        F.col(numerator) / F.col(denominator)
    )


growth_window = (
    Window
    .partitionBy(
        "cik",
        "taxonomy",
        "currency",
        "fiscal_quarter"
    )
    .orderBy("fiscal_year")
)

financials_df = (
    financials_df

    # Revenue provenance
    .withColumn(
        "revenue_concept",
        F.col("metric_sources")
        .getItem("revenue")
        .getField("concept")
    )
    .withColumn(
        "revenue_is_contract_proxy",
        F.col("revenue_concept")
        == "RevenueFromContractWithCustomerExcludingAssessedTax"
    )

    # Ratios relative to the selected revenue concept
    .withColumn(
        "net_income_to_selected_revenue",
        safe_ratio("net_income", "revenue")
    )
    .withColumn(
        "operating_income_to_selected_revenue",
        safe_ratio("operating_income", "revenue")
    )

    # Conservative company-wide margins
    .withColumn(
        "net_profit_margin",
        F.when(
            ~F.col("revenue_is_contract_proxy"),
            F.col("net_income_to_selected_revenue")
        )
    )
    .withColumn(
        "operating_margin",
        F.when(
            ~F.col("revenue_is_contract_proxy"),
            F.col("operating_income_to_selected_revenue")
        )
    )

    # Balance sheet ratio
    .withColumn(
        "liabilities_to_assets",
        safe_ratio("total_liabilities", "total_assets")
    )

    # Previous comparable reporting period
    .withColumn(
        "previous_year",
        F.lag("fiscal_year").over(growth_window)
    )
    .withColumn(
        "previous_revenue",
        F.lag("revenue").over(growth_window)
    )
    .withColumn(
        "previous_revenue_concept",
        F.lag("revenue_concept").over(growth_window)
    )

    # Year-over-year growth
    .withColumn(
        "revenue_growth_yoy",
        F.when(
            (F.col("previous_year") == F.col("fiscal_year") - 1)
            & (F.col("previous_revenue") > 0)
            & (
                F.col("previous_revenue_concept")
                == F.col("revenue_concept")
            ),
            (
                F.col("revenue") - F.col("previous_revenue")
            ) / F.col("previous_revenue")
        )
    )

    .drop(
        "previous_year",
        "previous_revenue",
        "previous_revenue_concept"
    )
)

# COMMAND ----------

annual_financials = (
    financials_df
    .filter(F.col("fiscal_quarter") == 0)
    .drop("fiscal_quarter")
)

quarterly_financials = (
    financials_df
    .filter(F.col("fiscal_quarter").between(1, 4))
)

# COMMAND ----------

def validate_gold(df, name):

    grain = [
        "cik",
        "taxonomy",
        "currency",
        "period_end"
    ]

    coverage_checks = [
        F.count(metric).alias(f"{metric}_populated")
        for metric in metric_names
    ]

    summary = df.agg(
        F.count("*").alias("total_rows"),
        F.countDistinct("cik").alias("companies"),
        F.countDistinct(*grain).alias("distinct_keys"),
        F.min("period_end").alias("earliest_period"),
        F.max("period_end").alias("latest_period"),
        F.count(
            F.when(
                F.col("period_start") > F.col("period_end"),
                True
            )
        ).alias("invalid_periods"),
        *coverage_checks
    ).first().asDict()

    print(f"\n{name}")

    for key, value in summary.items():
        print(f"{key}: {value}")

    assert summary["total_rows"] > 0, (
        f"{name}: empty dataset"
    )

    assert (
        summary["total_rows"] == summary["distinct_keys"]
    ), f"{name}: duplicate or null business keys"

    assert summary["invalid_periods"] == 0, (
        f"{name}: invalid reporting periods"
    )

    return summary


annual_validation = validate_gold(
    annual_financials,
    "Annual Financials"
)

quarterly_validation = validate_gold(
    quarterly_financials,
    "Quarterly Financials"
)

# COMMAND ----------

(
    annual_financials
    .filter(F.col("cik") == "0000320193")
    .select(
        "company_name",
        "fiscal_year",
        "period_start",
        "period_end",
        "revenue",
        "net_income",
        "total_assets",
        "operating_cash_flow",
        "revenue_growth_yoy"
    )
    .orderBy(F.desc("fiscal_year"))
    .show(10, truncate=False)
)

# COMMAND ----------

(
    quarterly_financials
    .filter(F.col("cik") == "0000320193")
    .select(
        "fiscal_year",
        "fiscal_quarter",
        "period_start",
        "period_end",
        "revenue",
        "net_income",
        "operating_cash_flow",
        "revenue_growth_yoy"
    )
    .orderBy(
        F.desc("fiscal_year"),
        F.desc("fiscal_quarter")
    )
    .show(12, truncate=False)
)

# COMMAND ----------

additive_metrics = [
    "revenue",
    "operating_income",
    "net_income",
    "operating_cash_flow"
]

reconciliation_key = [
    "cik",
    "taxonomy",
    "currency",
    "fiscal_year",
    "fiscal_year_start"
]


def reconciliation_long(df, quarterly=False):

    metric_structs = [
        F.struct(
            F.lit(metric).alias("metric_name"),
            F.col(metric).alias("value"),
            F.col("metric_sources")
                .getItem(metric)
                .getField("concept")
                .alias("concept"),
            F.col("metric_sources")
                .getItem(metric)
                .getField("value_method")
                .alias("value_method")
        )
        for metric in additive_metrics
    ]

    columns = reconciliation_key + [
        "period_start",
        "period_end"
    ]

    if quarterly:
        columns.append("fiscal_quarter")

    return (
        df
        .select(
            *columns,
            F.explode(F.array(*metric_structs)).alias("metric")
        )
        .select(*columns, "metric.*")
    )


annual_long = reconciliation_long(annual_financials)

quarterly_long = reconciliation_long(
    quarterly_financials,
    quarterly=True
)

# COMMAND ----------

quarterly_totals = (
    quarterly_long
    .groupBy(*reconciliation_key, "metric_name")
    .agg(
        F.count("*").alias("quarter_rows"),
        F.countDistinct("fiscal_quarter").alias("quarter_count"),
        F.count("value").alias("populated_quarters"),
        F.sum("value").alias("quarterly_total"),
        F.countDistinct("concept").alias("distinct_concepts"),
        F.min("concept").alias("quarterly_concept"),
        F.min("period_start").alias("quarterly_start"),
        F.max("period_end").alias("quarterly_end"),
        F.count(
            F.when(F.col("value_method") == "derived", True)
        ).alias("derived_quarters")
    )
)

# COMMAND ----------

reconciliation_df = (
    annual_long
    .withColumnRenamed("value", "annual_value")
    .withColumnRenamed("concept", "annual_concept")
    .join(
        quarterly_totals,
        on=reconciliation_key + ["metric_name"],
        how="left"
    )
    .withColumn(
        "difference",
        F.col("annual_value") - F.col("quarterly_total")
    )
    .withColumn(
        "absolute_difference",
        F.abs("difference")
    )
    .withColumn(
        "relative_difference",
        F.when(
            F.abs(F.col("annual_value")) > 0,
            F.col("absolute_difference")
            / F.abs(F.col("annual_value"))
        )
    )
    .withColumn(
        "tolerance",
        F.greatest(
            F.lit(1_000_000),
            F.abs(F.col("annual_value")) * 0.001
        )
    )
    .withColumn(
        "reconciliation_status",
        F.when(
            F.col("quarter_count").isNull()
            | (F.col("quarter_count") != 4)
            | (F.col("quarter_rows") != 4),
            "incomplete_quarters"
        )
        .when(
            (F.col("period_start") != F.col("quarterly_start"))
            | (F.col("period_end") != F.col("quarterly_end")),
            "period_mismatch"
        )
        .when(
            F.col("annual_value").isNull()
            | (F.col("populated_quarters") != 4),
            "missing_values"
        )
        .when(
            (F.col("distinct_concepts") != 1)
            | F.col("annual_concept").isNull()
            | (F.col("annual_concept") != F.col("quarterly_concept")),
            "concept_mismatch"
        )
        .when(
            F.col("absolute_difference") <= F.col("tolerance"),
            "pass"
        )
        .otherwise("review")
    )
)

# COMMAND ----------

(
    reconciliation_df
    .groupBy("reconciliation_status")
    .agg(
        F.count("*").alias("observations"),
        F.countDistinct("cik").alias("companies")
    )
    .orderBy(F.desc("observations"))
    .show(truncate=False)
)

# COMMAND ----------

(
    reconciliation_df
    .groupBy("metric_name")
    .pivot(
        "reconciliation_status",
        [
            "pass",
            "review",
            "incomplete_quarters",
            "missing_values",
            "concept_mismatch",
            "period_mismatch"
        ]
    )
    .count()
    .fillna(0)
    .show(truncate=False)
)

# COMMAND ----------

(
    reconciliation_df
    .filter(
        F.col("reconciliation_status").isin("pass", "review")
    )
    .withColumn(
        "check_type",
        F.when(
            F.col("derived_quarters") == 0,
            "all_quarters_reported"
        ).otherwise("includes_derived_quarters")
    )
    .groupBy("check_type", "reconciliation_status")
    .count()
    .show(truncate=False)
)

# COMMAND ----------

(
    reconciliation_df
    .filter(F.col("reconciliation_status") == "review")
    .join(
        companies_df.select("cik", "company_name"),
        on="cik",
        how="left"
    )
    .select(
        "company_name",
        "fiscal_year",
        "metric_name",
        "annual_value",
        "quarterly_total",
        "difference",
        "relative_difference",
        "derived_quarters"
    )
    .orderBy(F.desc("absolute_difference"))
    .show(20, truncate=False)
)

# COMMAND ----------

(
    annual_financials.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("capital_lake.gold.annual_financials")
)

(
    quarterly_financials.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("capital_lake.gold.quarterly_financials")
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS capital_lake.ops;

# COMMAND ----------

quality_df = (
    reconciliation_df
    .withColumn("validated_at", F.current_timestamp())
)

(
    quality_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "capital_lake.ops.financial_reconciliation"
    )
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     reconciliation_status,
# MAGIC     COUNT(*) AS observations
# MAGIC FROM capital_lake.ops.financial_reconciliation
# MAGIC GROUP BY reconciliation_status
# MAGIC ORDER BY observations DESC;