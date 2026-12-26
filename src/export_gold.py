"""Export a published research snapshot using the local Databricks CLI profile."""

import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

import pandas as pd

from batch_utils import load_published_state
from config import project_dir
from databricks_cli import databricks


SNAPSHOT = project_dir / "data" / "dashboard" / "research_snapshot.zip"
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


def gold_query(partition):
    fields = ", ".join((*BASE_COLUMNS, *METRICS))
    # Keep each inline SQL result under the warehouse API's 25 MiB limit.
    issuer_filter = f"pmod(CAST(cik AS BIGINT), {GOLD_PARTITIONS}) = {partition}"
    return f"""
        SELECT 'Annual' AS frequency, CAST(NULL AS INT) AS fiscal_quarter, {fields},
               TO_JSON(metric_sources) AS metric_sources
        FROM capital_lake.gold.annual_financials
        WHERE {issuer_filter}
        UNION ALL
        SELECT 'Quarterly' AS frequency, fiscal_quarter, {fields}, TO_JSON(metric_sources) AS metric_sources
        FROM capital_lake.gold.quarterly_financials
        WHERE {issuer_filter}
    """


def query_warehouse(warehouse_id, statement):
    endpoint = "/api/2.0/sql/statements"
    payload = json.dumps({"warehouse_id": warehouse_id, "statement": statement, "wait_timeout": "10s"})
    query = json.loads(databricks("api", "post", endpoint, "--json", payload, "-o", "json"))
    result_path = f"{endpoint}/{query['statement_id']}"
    deadline = time.monotonic() + 240
    while query["status"]["state"] in {"PENDING", "RUNNING"}:
        if time.monotonic() >= deadline:
            raise RuntimeError(f"SQL statement {query['statement_id']} timed out.")
        time.sleep(5)
        query = json.loads(databricks("api", "get", result_path, "-o", "json"))

    if query["status"]["state"] != "SUCCEEDED":
        raise RuntimeError(f"SQL statement {query['statement_id']} failed: {query['status']}")
    manifest = query["manifest"]
    if manifest["truncated"]:
        raise RuntimeError("The Gold snapshot exceeded the SQL API inline result limit.")

    result = query.get("result", {})
    records = list(result.get("data_array", []))
    while result.get("next_chunk_index") is not None:
        chunk_path = f"{result_path}/result/chunks/{result['next_chunk_index']}"
        result = json.loads(databricks("api", "get", chunk_path, "-o", "json"))
        records.extend(result["data_array"])
    if len(records) != manifest["total_row_count"]:
        raise RuntimeError("SQL result was incomplete.")

    columns = [column["name"] for column in manifest["schema"]["columns"]]
    return pd.DataFrame(records, columns=columns)


def export_gold(warehouse_id, destination=SNAPSHOT):
    state = load_published_state()
    frame = pd.concat(
        [query_warehouse(warehouse_id, gold_query(partition)) for partition in range(GOLD_PARTITIONS)],
        ignore_index=True,
    )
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
    frame["revenue_is_contract_proxy"] = frame["revenue_is_contract_proxy"].map(
        {"true": True, "false": False}
    ).astype("boolean")

    coverage = query_warehouse(warehouse_id, COVERAGE_QUERY)
    if coverage.empty or coverage["cik"].duplicated().any():
        raise ValueError("Expected exactly one coverage row per company.")
    for column in ("observations", "latest_facts", "conflicts"):
        coverage[column] = pd.to_numeric(coverage[column])

    checks = query_warehouse(warehouse_id, RECONCILIATION_QUERY)
    checks["period_end"] = pd.to_datetime(checks["period_end"], format="%Y-%m-%d")
    for column in (
        "fiscal_year", "annual_value", "quarterly_total", "difference", "tolerance",
        "populated_quarters", "derived_quarters",
    ):
        checks[column] = pd.to_numeric(checks[column])

    if load_published_state() != state:
        raise RuntimeError("Publication changed during the research export. Try again after the job finishes.")

    metadata = {
        "batch_id": state["last_batch_id"],
        "published_at": state["published_at"],
        "exported_at": datetime.now(timezone.utc).isoformat(),
        "tracked_companies": len(state["hashes"]),
    }

    destination.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=destination.parent) as scratch:
        snapshot = Path(scratch) / destination.name
        with ZipFile(snapshot, "w") as archive:
            archive.writestr("metadata.json", json.dumps(metadata))
            archive.writestr("financials.parquet", frame.to_parquet(index=False))
            archive.writestr("coverage.parquet", coverage.to_parquet(index=False))
            archive.writestr("reconciliation.parquet", checks.to_parquet(index=False))
        snapshot.replace(destination)
    return frame, metadata


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warehouse-id", required=True)
    options = parser.parse_args()
    data, metadata = export_gold(options.warehouse_id)
    print(data.groupby("frequency")["cik"].agg(rows="size", companies="nunique").to_string())
    print(f"Saved published batch {metadata['batch_id']} to {SNAPSHOT}")
