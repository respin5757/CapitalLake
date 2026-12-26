"""Build a research archive from a single Databricks publication checkpoint."""

import json
import hashlib
from shutil import copyfile
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

import pandas as pd


SNAPSHOT_NAME = "research_snapshot.zip"
MAX_SNAPSHOT_BYTES = 32 * 1024 * 1024
GOLD_PARTITIONS = 4
METRICS = (
    "revenue", "net_income", "operating_income", "operating_cash_flow", "total_assets",
    "total_liabilities", "equity", "revenue_growth_yoy", "net_profit_margin",
    "operating_margin", "liabilities_to_assets",
)
BASE_COLUMNS = (
    "cik", "company_name", "taxonomy", "currency", "fiscal_year", "period_start",
    "period_end", "revenue_concept", "revenue_is_contract_proxy",
)

COVERAGE_QUERY = """
    WITH observations AS (
        SELECT cik, COUNT(*) AS observations FROM capital_lake.bronze.financial_facts GROUP BY cik
    ), latest AS (
        SELECT cik, COUNT(*) AS latest_facts FROM capital_lake.silver.latest_financial_facts GROUP BY cik
    ), conflicts AS (
        SELECT cik, COUNT(*) AS conflicts FROM capital_lake.silver.ambiguous_financial_facts GROUP BY cik
    )
    SELECT c.cik, c.company_name, TO_JSON(c.listings) AS listings,
           COALESCE(o.observations, 0) AS observations, COALESCE(l.latest_facts, 0) AS latest_facts,
           COALESCE(a.conflicts, 0) AS conflicts
    FROM capital_lake.silver.companies c
    LEFT JOIN observations o ON c.cik = o.cik
    LEFT JOIN latest l ON c.cik = l.cik
    LEFT JOIN conflicts a ON c.cik = a.cik
"""

RECONCILIATION_QUERY = """
    SELECT cik, fiscal_year, period_end, metric_name, annual_value, quarterly_total, difference,
           tolerance, populated_quarters, derived_quarters, annual_concept, quarterly_concept,
           reconciliation_status
    FROM capital_lake.ops.financial_reconciliation
"""


def gold_query(partition=None):
    fields = ", ".join((*BASE_COLUMNS, *METRICS))
    # Keep each inline SQL result under the warehouse API's 25 MiB limit.
    issuer_filter = "" if partition is None else f"WHERE pmod(CAST(cik AS BIGINT), {GOLD_PARTITIONS}) = {partition}"
    return f"""
        SELECT 'Annual' AS frequency, CAST(NULL AS INT) AS fiscal_quarter, {fields},
               TO_JSON(metric_sources) AS metric_sources
        FROM capital_lake.gold.annual_financials
        {issuer_filter}
        UNION ALL
        SELECT 'Quarterly' AS frequency, fiscal_quarter, {fields}, TO_JSON(metric_sources) AS metric_sources
        FROM capital_lake.gold.quarterly_financials
        {issuer_filter}
    """


def write_snapshot(query, state, destination, *, partitioned=False):
    if partitioned:
        frame = pd.concat([query(gold_query(bucket)) for bucket in range(GOLD_PARTITIONS)], ignore_index=True)
    else:
        frame = query(gold_query())
    if frame.empty or set(frame["frequency"]) != {"Annual", "Quarterly"}:
        raise ValueError("Gold snapshot requires both annual and quarterly rows.")
    if frame.duplicated(["frequency", "cik", "taxonomy", "currency", "period_end"]).any():
        raise ValueError("Gold snapshot contains duplicate reporting periods.")
    for column in ("fiscal_year", "fiscal_quarter"):
        frame[column] = pd.to_numeric(frame[column]).astype("Int64")
    for column in METRICS:
        frame[column] = pd.to_numeric(frame[column])
    for column in ("period_start", "period_end"):
        frame[column] = pd.to_datetime(frame[column], format="%Y-%m-%d")
    frame["revenue_is_contract_proxy"] = frame["revenue_is_contract_proxy"].astype("string").str.lower().map(
        {"true": True, "false": False}
    ).astype("boolean")

    coverage = query(COVERAGE_QUERY)
    if coverage.empty or coverage["cik"].duplicated().any():
        raise ValueError("Expected exactly one coverage row per company.")
    for column in ("observations", "latest_facts", "conflicts"):
        coverage[column] = pd.to_numeric(coverage[column])

    checks = query(RECONCILIATION_QUERY)
    checks["period_end"] = pd.to_datetime(checks["period_end"], format="%Y-%m-%d")
    for column in (
        "fiscal_year", "annual_value", "quarterly_total", "difference", "tolerance",
        "populated_quarters", "derived_quarters",
    ):
        checks[column] = pd.to_numeric(checks[column])

    issuers = set(coverage["cik"])
    if issuers != set(state["hashes"]) or not set(frame["cik"]).issubset(issuers):
        raise ValueError("Snapshot issuer coverage disagrees with the publication checkpoint.")

    metadata = {
        "batch_id": state["last_batch_id"],
        "published_at": state["published_at"],
        "exported_at": datetime.now(timezone.utc).isoformat(),
        "tracked_companies": len(state["hashes"]),
    }

    destination = Path(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=destination.parent) as scratch:
        snapshot = Path(scratch) / destination.name
        with ZipFile(snapshot, "w") as archive:
            archive.writestr("metadata.json", json.dumps(metadata))
            archive.writestr("financials.parquet", frame.to_parquet(index=False))
            archive.writestr("coverage.parquet", coverage.to_parquet(index=False))
            archive.writestr("reconciliation.parquet", checks.to_parquet(index=False))
        if snapshot.stat().st_size > MAX_SNAPSHOT_BYTES:
            raise ValueError("Snapshot exceeds the public download size limit.")
        snapshot.replace(destination)
    return frame, metadata


def write_volume_snapshot(spark, state, destination):
    def collect(statement):
        frame = spark.sql(statement).toPandas()
        # Spark Connect attaches plan metrics that pandas cannot serialize to Parquet.
        frame.attrs.clear()
        return frame

    # ZIP and Parquet writers seek. Build on driver storage and copy sequentially to the volume.
    with TemporaryDirectory() as scratch:
        local = Path(scratch) / SNAPSHOT_NAME
        write_snapshot(collect, state, local)
        size = local.stat().st_size
        with local.open("rb") as source:
            digest = hashlib.file_digest(source, "sha256").hexdigest()
        copyfile(local, destination)
        with open(destination, "rb") as staged:
            if hashlib.file_digest(staged, "sha256").hexdigest() != digest:
                raise ValueError("Staged research snapshot checksum differs from the driver copy.")
    return {"file": SNAPSHOT_NAME, "sha256": digest, "bytes": size}
