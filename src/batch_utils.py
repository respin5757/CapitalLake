"""Stage immutable ingestion files and coordinate through the landing volume."""

import re
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq

from config import landing_volume
from databricks_cli import databricks
from file_utils import load_json, save_json


BATCH_ID = re.compile(r"[0-9]{8}_[0-9]{6}_[0-9]{6}")
CIK = re.compile(r"[0-9]{10}")
SOURCE_HASH = re.compile(r"[a-f0-9]{64}")
REFERENCE_FILE = "company_reference.parquet"


def dbfs(*args):
    return databricks("fs", *args)


def volume_files(directory=landing_volume):
    return set(dbfs("ls", directory).splitlines())


def read_json_file(filename, directory=landing_volume):
    with TemporaryDirectory() as temp_dir:
        destination = Path(temp_dir) / filename
        dbfs("cp", f"{directory}/{filename}", str(destination))
        return load_json(destination)


def matches(pattern, value):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def valid_reference(reference):
    return (
        isinstance(reference, dict)
        and matches(BATCH_ID, reference.get("batch_id"))
        and reference.get("file") == REFERENCE_FILE
        and matches(SOURCE_HASH, reference.get("hash"))
        and type(reference.get("rows")) is int
        and reference["rows"] > 0
    )


def load_published_state(*, allow_bootstrap=False):
    files = volume_files()
    if "pending.json" in files:
        pending = read_json_file("pending.json")
        if not isinstance(pending, dict) or not matches(BATCH_ID, pending.get("batch_id")):
            raise ValueError("Pending marker is invalid. Inspect the landing volume before recovery.")
        raise RuntimeError(f"Unfinished batch {pending['batch_id']}. Complete it before starting another.")

    if "state.json" not in files:
        if allow_bootstrap:
            return {"last_batch_id": None, "hashes": {}}
        raise RuntimeError("Publication state is missing. Restore it or explicitly initialize a new workspace.")

    state = read_json_file("state.json")
    if not isinstance(state, dict) or not matches(BATCH_ID, state.get("last_batch_id")):
        raise ValueError("Publication state has an invalid batch ID.")
    hashes = state.get("hashes")
    if not isinstance(hashes, dict) or not hashes or not all(
        matches(CIK, cik) and matches(SOURCE_HASH, digest) for cik, digest in hashes.items()
    ):
        raise ValueError("Publication state has an invalid company hash map.")
    if "reference" in state and not valid_reference(state["reference"]):
        raise ValueError("Publication state has invalid company reference metadata.")
    return state


def publish_batch(batch_dir, manifest, published_state):
    batch_id = manifest["batch_id"]
    test_run = manifest["test_run"]
    expected_id = batch_id.removeprefix("test_") if test_run else batch_id
    if (
        batch_id != batch_dir.name
        or test_run != batch_id.startswith("test_")
        or not matches(BATCH_ID, expected_id)
    ):
        raise ValueError("Invalid batch directory or batch ID.")
    if manifest["base_batch_id"] != published_state["last_batch_id"]:
        raise ValueError("Manifest base does not match the publication state.")

    files = {}
    for company in manifest["companies"]:
        cik, digest, filename, rows = (company[key] for key in ("cik", "hash", "file", "rows"))
        if not matches(CIK, cik) or not matches(SOURCE_HASH, digest) or filename != f"CIK{cik}.parquet":
            raise ValueError("Invalid company manifest entry.")
        if filename in files or type(rows) is not int or rows <= 0:
            raise ValueError("Duplicate company or invalid row count in manifest.")
        files[filename] = rows

    if "reference" in manifest:
        reference = manifest["reference"]
        if test_run or not valid_reference(reference) or reference["batch_id"] != batch_id:
            raise ValueError("Invalid company reference manifest entry.")
        files[REFERENCE_FILE] = reference["rows"]

    if not files:
        raise ValueError("The manifest has no files to publish.")
    for filename, rows in files.items():
        if pq.read_metadata(batch_dir / filename).num_rows != rows:
            raise ValueError(f"Manifest row count does not match {filename}.")

    remote_dir = f"{landing_volume}/{batch_id}"
    dbfs("mkdir", remote_dir)
    for filename in files:
        dbfs("cp", str(batch_dir / filename), f"{remote_dir}/{filename}")

    manifest_path = batch_dir / "manifest.json"
    save_json(manifest_path, manifest)
    dbfs("cp", str(manifest_path), f"{remote_dir}/manifest.json")

    if volume_files(remote_dir) != set(files) | {"manifest.json"}:
        raise RuntimeError(f"Uploaded files do not match the manifest for {batch_id}.")

    if not test_run:
        current_state = load_published_state(allow_bootstrap=manifest["base_batch_id"] is None)
        if current_state != published_state:
            raise RuntimeError(f"Publication state changed while uploading {batch_id}.")
        pending_path = batch_dir / "pending.json"
        save_json(pending_path, {"batch_id": batch_id})
        # The CLI defaults to overwrite=false. A competing marker must win or fail explicitly.
        dbfs("cp", str(pending_path), f"{landing_volume}/pending.json")

    return remote_dir
