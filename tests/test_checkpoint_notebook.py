import json
import runpy
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from test_publication import BASE, CHANGED, NEW_BATCH, REFERENCE


class CheckpointNotebookTests(unittest.TestCase):
    def setUp(self):
        self.files = {
            "state.json": json.dumps(BASE),
            "pending.json": json.dumps({"batch_id": NEW_BATCH}),
            "manifest.json": json.dumps({
                "batch_id": NEW_BATCH, "base_batch_id": BASE["last_batch_id"], "test_run": False,
                "companies": [], "reference": REFERENCE,
            }),
        }
        self.fs = SimpleNamespace(
            head=lambda path, limit: self.files[Path(path).name],
            ls=lambda path: [SimpleNamespace(name=name) for name in self.files],
            put=Mock(side_effect=self.put),
            rm=lambda path: bool(self.files.pop(Path(path).name)),
        )
        self.widgets = SimpleNamespace(text=Mock(), get=lambda name: NEW_BATCH if name == "batch_id" else "")
        self.snapshot = self.enterContext(patch("snapshot_format.write_volume_snapshot", return_value={
            "file": "research_snapshot.zip", "bytes": 120, "sha256": "4" * 64,
        }))

    def put(self, path, contents, overwrite):
        self.files[Path(path).name] = contents
        return True

    def publish(self):
        path = Path(__file__).resolve().parents[1] / "notebooks" / "05_publish_batch_state.py"
        with patch("builtins.print"):
            runpy.run_path(str(path), init_globals={
                "dbutils": SimpleNamespace(widgets=self.widgets, fs=self.fs), "spark": Mock(),
            })

    def test_snapshot_failure_keeps_the_pending_batch_and_old_checkpoint(self):
        self.snapshot.side_effect = ValueError("Archive verification failed")
        with self.assertRaisesRegex(ValueError, "Archive verification failed"):
            self.publish()
        self.assertEqual(json.loads(self.files["state.json"]), BASE)
        self.assertIn("pending.json", self.files)
        self.fs.put.assert_not_called()

    def test_reference_only_publication_preserves_all_company_hashes(self):
        self.publish()
        published = json.loads(self.files["state.json"])
        self.assertEqual(published["last_batch_id"], NEW_BATCH)
        self.assertEqual(published["hashes"], BASE["hashes"])
        self.assertEqual(published["reference"], REFERENCE)
        self.assertEqual(published["snapshot"]["sha256"], "4" * 64)
        self.assertNotIn("pending.json", self.files)

    def test_retries_pending_cleanup_without_rewriting_verified_state(self):
        manifest = json.loads(self.files["manifest.json"])
        manifest["companies"] = [CHANGED]
        self.files["manifest.json"] = json.dumps(manifest)
        self.publish()
        published = self.files["state.json"]
        self.files["pending.json"] = json.dumps({"batch_id": NEW_BATCH})
        self.publish()
        self.assertEqual(self.files["state.json"], published)
        self.assertEqual(json.loads(published)["hashes"][CHANGED["cik"]], CHANGED["hash"])
        self.assertEqual(self.fs.put.call_count, 1)
        self.snapshot.assert_called_once()
        self.assertNotIn("pending.json", self.files)
