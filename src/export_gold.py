"""Export a published research snapshot using the local Databricks CLI profile."""

import argparse
import json
import time
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd

from batch_utils import load_published_state
from config import project_dir
from databricks_cli import databricks
from snapshot_format import SNAPSHOT_NAME, write_snapshot


SNAPSHOT = project_dir / "data" / "dashboard" / SNAPSHOT_NAME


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
    destination = Path(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=destination.parent) as scratch:
        candidate = Path(scratch) / SNAPSHOT_NAME
        frame, metadata = write_snapshot(
            lambda statement: query_warehouse(warehouse_id, statement),
            state, candidate, partitioned=True,
        )
        if load_published_state() != state:
            raise RuntimeError("Publication changed during export. Retry after the job finishes.")
        candidate.replace(destination)
    return frame, metadata


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warehouse-id", required=True)
    options = parser.parse_args()
    data, metadata = export_gold(options.warehouse_id)
    print(data.groupby("frequency")["cik"].agg(rows="size", companies="nunique").to_string())
    print(f"Saved published batch {metadata['batch_id']} to {SNAPSHOT}")
