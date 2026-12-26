"""Run ingestion, then verify the Databricks job published the staged batch."""

import argparse
import json
import os
import time
from pathlib import Path

from batch_utils import BATCH_ID, landing_volume, load_published_state, matches, read_json_file, volume_files
from databricks_cli import databricks
from main import main


JOB_WAIT_MINUTES = 90


def run_databricks_job(job_id, batch_id):
    payload = {
        "job_id": job_id,
        "job_parameters": {"batch_id": batch_id},
        "idempotency_token": f"capitallake-{batch_id}",
    }
    result = json.loads(databricks("jobs", "run-now", "--no-wait", "--json", json.dumps(payload), "-o", "json"))
    run_id = str(result["run_id"])
    print(f"Databricks run {run_id} submitted for batch {batch_id}.", flush=True)

    deadline = time.monotonic() + JOB_WAIT_MINUTES * 60
    while time.monotonic() < deadline:
        run = json.loads(databricks("jobs", "get-run", run_id, "-o", "json"))
        state = run["state"]
        lifecycle = state["life_cycle_state"]
        if lifecycle in {"TERMINATED", "SKIPPED", "INTERNAL_ERROR"}:
            if lifecycle == "TERMINATED" and state.get("result_state") == "SUCCESS":
                return run_id
            raise RuntimeError(f"Databricks run {run_id} ended with {lifecycle}/{state.get('result_state')}.")
        time.sleep(15)

    raise RuntimeError(f"Timed out waiting for Databricks run {run_id}. Inspect its status before retrying.")


def run_pipeline(job_id):
    started = time.monotonic()
    base = load_published_state()
    report = main()
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with Path(summary).open("a", encoding="utf-8") as log:
            log.write("### SEC ingestion\n\n")
            for result, count in report["Status"].value_counts().items():
                log.write(f"- {result} · {count:,} issuers\n")
            log.write(f"- {report['Rows'].sum():,} validated observations in {time.monotonic() - started:.0f}s\n")
    failed = int((~report["Status"].isin(["PASS", "UNCHANGED"])).sum())
    if failed == len(report):
        raise RuntimeError(f"All {failed} company ingestions failed.")

    if "pending.json" not in volume_files():
        if report["Status"].eq("PASS").any() or load_published_state() != base:
            raise RuntimeError("Expected a pending batch or stable publication state.")
        print("No validated company or reference changes to publish.")
    else:
        pending = read_json_file("pending.json")
        batch_id = pending.get("batch_id")
        if not matches(BATCH_ID, batch_id):
            raise RuntimeError("Pending batch ID is invalid.")
        manifest = read_json_file("manifest.json", f"{landing_volume}/{batch_id}")
        published_ciks = set(report.loc[report["Status"].eq("PASS"), "CIK"])
        companies = manifest["companies"]
        if (
            manifest["batch_id"] != batch_id
            or manifest["test_run"] is not False
            or manifest["base_batch_id"] != base["last_batch_id"]
            or {company["cik"] for company in companies} != published_ciks
            or len(companies) != len(published_ciks)
            or not (companies or manifest.get("reference"))
        ):
            raise RuntimeError(f"Pending manifest does not match this ingestion run for {batch_id}.")

        expected_hashes = {
            **base["hashes"],
            **{company["cik"]: company["hash"] for company in companies},
        }
        expected_reference = manifest.get("reference", base.get("reference"))

        run_id = run_databricks_job(job_id, batch_id)
        published = load_published_state()
        if (
            published["last_batch_id"] != batch_id
            or published["hashes"] != expected_hashes
            or published.get("reference") != expected_reference
        ):
            raise RuntimeError(f"Run {run_id} succeeded, but publication state differs from batch {batch_id}.")
        print(f"Verified publication of batch {batch_id} in Databricks run {run_id}.")
        if summary:
            with Path(summary).open("a", encoding="utf-8") as log:
                log.write(f"- Published batch `{batch_id}` in Databricks run `{run_id}`.\n")

    if failed:
        raise RuntimeError(f"{failed} of {len(report)} company ingestions failed. See the execution summary.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--job-id", type=int, required=True)
    run_pipeline(parser.parse_args().job_id)
