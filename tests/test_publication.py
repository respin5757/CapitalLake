import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import pandas as pd

import batch_utils
import databricks_cli
import run_pipeline
from file_utils import save_parquet
from test_ingestion import BATCH, CIK, OTHER_CIK


NEW_BATCH = "20261226_121200_000000"
BASE = {"last_batch_id": BATCH, "hashes": {CIK: "0" * 64, OTHER_CIK: "1" * 64}}
CHANGED = {"cik": CIK, "hash": "2" * 64, "rows": 1, "file": f"CIK{CIK}.parquet"}
REFERENCE = {"batch_id": NEW_BATCH, "hash": "3" * 64, "rows": 1, "file": "company_reference.parquet"}


class BatchTests(unittest.TestCase):
    def setUp(self):
        self.dir = Path(self.enterContext(tempfile.TemporaryDirectory())) / NEW_BATCH
        self.dir.mkdir()
        save_parquet(pd.DataFrame({"cik": [CIK]}), self.dir / CHANGED["file"])
        self.manifest = {
            "batch_id": NEW_BATCH, "base_batch_id": BATCH, "test_run": False,
            "companies": [CHANGED],
        }

    @patch("batch_utils.read_json_file")
    @patch("batch_utils.volume_files", return_value=set())
    def test_missing_corrupt_and_pending_state_are_rejected(self, files, read):
        with self.assertRaisesRegex(RuntimeError, "state is missing"):
            batch_utils.load_published_state()
        self.assertEqual(
            batch_utils.load_published_state(allow_bootstrap=True),
            {"last_batch_id": None, "hashes": {}},
        )
        files.return_value = {"state.json"}
        read.return_value = {"last_batch_id": BATCH, "hashes": {CIK: "invalid"}}
        with self.assertRaisesRegex(ValueError, "invalid company hash map"):
            batch_utils.load_published_state()
        files.return_value.add("pending.json")
        read.return_value = {"batch_id": NEW_BATCH}
        with self.assertRaisesRegex(RuntimeError, f"Unfinished batch {NEW_BATCH}"):
            batch_utils.load_published_state()

    @patch("batch_utils.load_published_state", return_value=BASE)
    @patch("batch_utils.volume_files", return_value={CHANGED["file"], "manifest.json"})
    @patch("batch_utils.dbfs")
    def test_publish_orders_uploads_and_creates_marker_last(self, fs, files, state):
        batch_utils.publish_batch(self.dir, self.manifest, BASE)
        self.assertEqual(
            [Path(call.args[-1]).name for call in fs.call_args_list],
            [NEW_BATCH, CHANGED["file"], "manifest.json", "pending.json"],
        )
        self.assertEqual(fs.call_args.args, (
            "cp", str(self.dir / "pending.json"), f"{batch_utils.landing_volume}/pending.json",
        ))
        self.assertEqual(json.loads((self.dir / "pending.json").read_text()), {"batch_id": NEW_BATCH})

    @patch("batch_utils.dbfs", side_effect=["", RuntimeError("upload aborted")])
    def test_partial_upload_never_creates_pending(self, fs):
        with self.assertRaisesRegex(RuntimeError, "upload aborted"):
            batch_utils.publish_batch(self.dir, self.manifest, BASE)
        self.assertFalse((self.dir / "pending.json").exists())

    @patch("batch_utils.volume_files", return_value={"manifest.json"})
    @patch("batch_utils.dbfs")
    def test_incomplete_remote_batch_never_creates_pending(self, fs, files):
        with self.assertRaisesRegex(RuntimeError, "Uploaded files do not match"):
            batch_utils.publish_batch(self.dir, self.manifest, BASE)
        self.assertFalse((self.dir / "pending.json").exists())

    @patch("batch_utils.load_published_state", return_value={"last_batch_id": NEW_BATCH, "hashes": BASE["hashes"]})
    @patch("batch_utils.volume_files", return_value={CHANGED["file"], "manifest.json"})
    @patch("batch_utils.dbfs")
    def test_stale_batch_never_creates_pending(self, fs, files, state):
        with self.assertRaisesRegex(RuntimeError, "state changed"):
            batch_utils.publish_batch(self.dir, self.manifest, BASE)
        self.assertFalse((self.dir / "pending.json").exists())

    @patch("batch_utils.dbfs")
    def test_manifest_row_count_checked_before_remote_stage(self, fs):
        self.manifest["companies"] = [{**CHANGED, "rows": 2}]
        with self.assertRaisesRegex(ValueError, "Manifest row count"):
            batch_utils.publish_batch(self.dir, self.manifest, BASE)
        fs.assert_not_called()


class WorkflowTests(unittest.TestCase):
    def setUp(self):
        temporary = self.enterContext(tempfile.TemporaryDirectory())
        self.summary = Path(temporary) / "summary.md"
        self.enterContext(patch.dict("os.environ", {"GITHUB_STEP_SUMMARY": str(self.summary)}))
        self.state = self.enterContext(patch.object(run_pipeline, "load_published_state", return_value=BASE))
        self.main = self.enterContext(patch.object(run_pipeline, "main"))
        self.read = self.enterContext(patch.object(run_pipeline, "read_json_file"))
        self.files = self.enterContext(patch.object(run_pipeline, "volume_files", return_value=set()))
        self.jobs = self.enterContext(patch.object(run_pipeline, "run_databricks_job", return_value="42"))

    def test_no_change_skips_databricks(self):
        self.main.return_value = pd.DataFrame({"CIK": [CIK], "Status": ["UNCHANGED"], "Rows": [0]})
        run_pipeline.run_pipeline(17)
        self.jobs.assert_not_called()
        self.assertIn("0 validated observations", self.summary.read_text())

    def test_all_failed_errors_without_a_job(self):
        self.main.return_value = pd.DataFrame({"CIK": [CIK], "Status": ["INGESTION_ERROR"], "Rows": [0]})
        with self.assertRaisesRegex(RuntimeError, "All 1 company"):
            run_pipeline.run_pipeline(17)
        self.jobs.assert_not_called()

    def stage(self, companies, statuses, reference=None):
        rows = {company["cik"]: company["rows"] for company in companies}
        self.main.return_value = pd.DataFrame({
            "CIK": [CIK, OTHER_CIK], "Status": statuses, "Rows": [rows.get(CIK, 0), rows.get(OTHER_CIK, 0)],
        })
        self.files.return_value = {"pending.json"}
        manifest = {"batch_id": NEW_BATCH, "test_run": False, "companies": companies, "base_batch_id": BATCH}
        next_state = {
            "last_batch_id": NEW_BATCH,
            "hashes": {**BASE["hashes"], **{company["cik"]: company["hash"] for company in companies}},
        }
        if reference:
            manifest["reference"] = reference
            next_state["reference"] = reference
        self.read.side_effect = [{"batch_id": NEW_BATCH}, manifest]
        self.state.side_effect = [BASE, next_state]

    def test_changed_batch_is_published_and_partial_failure_is_reported(self):
        self.stage([CHANGED], ["PASS", "VALIDATION_FAILED"])
        with self.assertRaisesRegex(RuntimeError, "1 of 2"):
            run_pipeline.run_pipeline(17)
        self.jobs.assert_called_once_with(17, NEW_BATCH)
        self.assertEqual(self.state.call_count, 2)
        self.assertIn("1 validated observations", self.summary.read_text())

    def test_reference_only_batch_runs_and_verifies_publication(self):
        self.stage([], ["UNCHANGED", "UNCHANGED"], REFERENCE)
        run_pipeline.run_pipeline(17)
        self.jobs.assert_called_once_with(17, NEW_BATCH)

    def test_successful_job_with_wrong_publication_state_fails(self):
        self.stage([CHANGED], ["PASS", "UNCHANGED"])
        self.state.side_effect = [BASE, {**BASE, "last_batch_id": NEW_BATCH}]
        with self.assertRaisesRegex(RuntimeError, "publication state differs"):
            run_pipeline.run_pipeline(17)

    def test_job_failure_leaves_publication_unverified(self):
        self.stage([CHANGED], ["PASS", "UNCHANGED"])
        self.jobs.side_effect = RuntimeError("Silver failed")
        with self.assertRaisesRegex(RuntimeError, "Silver failed"):
            run_pipeline.run_pipeline(17)
        self.assertEqual(self.state.call_count, 1)


class DatabricksTests(unittest.TestCase):
    @patch("run_pipeline.time.sleep")
    @patch("run_pipeline.databricks")
    def test_run_now_sends_job_parameter_and_waits_for_success(self, cli, sleep):
        cli.side_effect = [
            '{"run_id": 42}',
            '{"state": {"life_cycle_state": "RUNNING"}}',
            '{"state": {"life_cycle_state": "TERMINATED", "result_state": "SUCCESS"}}',
        ]
        self.assertEqual(run_pipeline.run_databricks_job(17, NEW_BATCH), "42")
        self.assertEqual(json.loads(cli.call_args_list[0].args[4]), {
            "job_id": 17, "job_parameters": {"batch_id": NEW_BATCH},
            "idempotency_token": f"capitallake-{NEW_BATCH}",
        })
        sleep.assert_called_once_with(15)

    @patch.dict("os.environ", {
        "DATABRICKS_HOST": "https://test.cloud.databricks.com", "DATABRICKS_CLIENT_ID": "fake-client",
        "DATABRICKS_CLIENT_SECRET": "fake-secret", "GITHUB_ACTIONS": "true",
    }, clear=True)
    @patch.object(databricks_cli, "_access_token", None)
    @patch.object(databricks_cli, "_refresh_at", 0)
    @patch("databricks_cli.time.monotonic", side_effect=[10, 20, 80, 80])
    @patch("databricks_cli.requests.post")
    @patch("databricks_cli.subprocess.run")
    @patch("builtins.print")
    def test_scoped_oauth_masks_credentials_and_renews_before_expiry(self, print_out, cli, post, clock):
        post.side_effect = [
            Mock(status_code=200, **{"json.return_value": {"access_token": token, "expires_in": 120}})
            for token in ("first-fake-token", "second-fake-token")
        ]
        cli.return_value = Mock(returncode=0, stdout="")
        for _ in range(3):
            databricks_cli.databricks("fs", "ls")
        self.assertEqual(post.call_count, 2)
        self.assertEqual(post.call_args.kwargs["data"], {
            "grant_type": "client_credentials", "scope": "files jobs",
        })
        self.assertEqual([call.kwargs["env"]["DATABRICKS_TOKEN"] for call in cli.call_args_list],
                         ["first-fake-token", "first-fake-token", "second-fake-token"])
        self.assertEqual(cli.call_args.kwargs["env"]["DATABRICKS_AUTH_TYPE"], "pat")
        self.assertNotIn("DATABRICKS_CLIENT_SECRET", cli.call_args.kwargs["env"])
        self.assertEqual([call.args[0] for call in print_out.call_args_list], [
            "::add-mask::first-fake-token", "::add-mask::second-fake-token",
        ])
