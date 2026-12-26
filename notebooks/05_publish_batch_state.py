# Databricks notebook source
import json
import re
import sys
from datetime import datetime, timezone

dbutils.widgets.text("batch_id", "")
dbutils.widgets.text("snapshot_module_dir", "")
batch_id = dbutils.widgets.get("batch_id")
module_dir = dbutils.widgets.get("snapshot_module_dir")
if module_dir:
    sys.path.insert(0, module_dir)

assert re.fullmatch(r"\d{8}_\d{6}_\d{6}", batch_id)

landing_path = "/Volumes/capital_lake/landing/ingestion_batches"

state_path = f"{landing_path}/state.json"
pending_path = f"{landing_path}/pending.json"

manifest = json.loads(
    dbutils.fs.head(
        f"{landing_path}/{batch_id}/manifest.json",
        1000000
    )
)

assert manifest["batch_id"] == batch_id
assert manifest["test_run"] is False

root_files = [
    file.name for file in dbutils.fs.ls(landing_path)
]

if "state.json" in root_files:
    state = json.loads(
        dbutils.fs.head(state_path, 1000000)
    )

else:
    state = {
        "last_batch_id": None,
        "hashes": {}
    }

pending = None

if "pending.json" in root_files:
    pending = json.loads(
        dbutils.fs.head(pending_path, 1000000)
    )

    assert pending["batch_id"] == batch_id

# COMMAND ----------

if state["last_batch_id"] != batch_id:

    assert pending is not None
    assert manifest["base_batch_id"] == state["last_batch_id"]

    for company in manifest["companies"]:
        state["hashes"][company["cik"]] = company["hash"]

    if "reference" in manifest:
        assert manifest["reference"]["batch_id"] == batch_id
        state["reference"] = manifest["reference"]

    state["last_batch_id"] = batch_id

    state["published_at"] = datetime.now(timezone.utc).isoformat()

    from snapshot_format import SNAPSHOT_NAME, write_volume_snapshot

    state["snapshot"] = write_volume_snapshot(
        spark, state, f"{landing_path}/{batch_id}/{SNAPSHOT_NAME}"
    )

    assert dbutils.fs.put(
        state_path,
        json.dumps(state, indent=2),
        True
    )

    saved_state = json.loads(
        dbutils.fs.head(state_path, 1000000)
    )

    assert saved_state == state

assert all(state["hashes"].get(company["cik"]) == company["hash"] for company in manifest["companies"])
if "reference" in manifest:
    assert state["reference"] == manifest["reference"]

if pending is not None:
    assert dbutils.fs.rm(pending_path)

print("Published batch:", batch_id)
print("Companies tracked:", len(state["hashes"]))
print("Checkpoint update: PASS")
