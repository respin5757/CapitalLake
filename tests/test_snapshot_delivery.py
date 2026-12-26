import hashlib
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

import pandas as pd
import requests

import publish_snapshot as publisher
import snapshot_format as snapshot
from dashboard import snapshot_feed as feed
from dashboard.research import read_research


BATCH = "20261226_020331_350930"
TAG = f"snapshot-{BATCH}"
DETAILS = {"file": feed.ASSET, "bytes": 6, "sha256": "a" * 64}


def release(tag=TAG, *, draft=False, digest="a" * 64):
    return {
        "tag_name": tag, "draft": draft, "prerelease": True,
        "assets": [{
            "name": feed.ASSET, "state": "uploaded", "size": 6, "digest": f"sha256:{digest}",
            "browser_download_url": f"https://github.com/{feed.REPOSITORY}/releases/download/{tag}/{feed.ASSET}",
        }],
    }


class SnapshotFormatTests(unittest.TestCase):
    def test_spark_plan_metadata_does_not_prevent_parquet_export(self):
        cik = "0000320193"
        periods = pd.DataFrame({
            "cik": [cik, cik], "frequency": ["Annual", "Quarterly"],
            "taxonomy": "us-gaap", "currency": "USD", "fiscal_year": 2025,
            "fiscal_quarter": [None, 4], "period_start": "2025-01-01",
            "period_end": "2025-12-31", "revenue_is_contract_proxy": False,
            **dict.fromkeys(snapshot.METRICS, 1),
        })
        coverage = pd.DataFrame({"cik": [cik], "observations": [2], "latest_facts": [2], "conflicts": [0]})
        checks = pd.DataFrame({
            "period_end": ["2025-12-31"], "fiscal_year": [2025], "populated_quarters": [4],
            "annual_value": [4], "quarterly_total": [4], "difference": [0],
            "tolerance": [1], "derived_quarters": [0],
        })
        for frame in (periods, coverage, checks):
            frame.attrs["plan_metrics"] = object()
        spark = Mock()
        spark.sql.return_value.toPandas.side_effect = [periods, coverage, checks]
        state = {"last_batch_id": BATCH, "published_at": "2026-12-26T02:30:00Z", "hashes": {cik: "a" * 64}}
        with TemporaryDirectory() as directory:
            destination = Path(directory) / snapshot.SNAPSHOT_NAME
            snapshot.write_volume_snapshot(spark, state, destination)
            metadata, financials, issuers, reconciliation = read_research(destination)
        self.assertEqual(metadata["batch_id"], BATCH)
        self.assertEqual((len(financials), len(issuers), len(reconciliation)), (2, 1, 1))


class FeedTests(unittest.TestCase):
    @patch("dashboard.snapshot_feed.requests.get")
    @patch("dashboard.snapshot_feed.download")
    def test_warm_cache_skips_download_and_survives_outage(self, download, request):
        request.return_value.json.return_value = [release()]
        download.return_value = ("verified",)
        cache = feed.SnapshotFeed(Mock())

        self.assertEqual(cache.get(), (("verified",), False))
        self.assertEqual(cache.get(), (("verified",), False))
        self.assertEqual(request.call_count, 1)
        cache.next_check = 0
        self.assertEqual(cache.get(), (("verified",), False))
        download.assert_called_once()
        cache.next_check = 0
        request.side_effect = requests.Timeout()
        self.assertEqual(cache.get(), (("verified",), True))

    @patch("dashboard.snapshot_feed.requests.get")
    @patch("dashboard.snapshot_feed.download")
    def test_bad_new_version_falls_back_to_previous_public_version(self, download, request):
        previous = release("snapshot-20261225_222334_552089")
        request.return_value.json.return_value = [previous, release(), release(draft=True)]
        download.side_effect = [ValueError("bad checksum"), ("previous",)]
        self.assertEqual(feed.SnapshotFeed(Mock()).get(), (("previous",), True))
        self.assertEqual(download.call_count, 2)

    @patch("dashboard.snapshot_feed.requests.get")
    def test_rejects_corrupt_asset_before_loading_parquet(self, request):
        response = request.return_value.__enter__.return_value
        response.iter_content.return_value = [b"broken"]
        reader = Mock()
        with self.assertRaisesRegex(ValueError, "checksum"):
            feed.download(release(), reader)
        reader.assert_not_called()
        response.iter_content.return_value = [b"actual"]
        reader.return_value = ({"batch_id": BATCH},)
        self.assertEqual(feed.download(release(digest=hashlib.sha256(b"actual").hexdigest()), reader),
                         ({"batch_id": BATCH},))


class PublisherTests(unittest.TestCase):
    def setUp(self):
        self.state = self.enterContext(patch("publish_snapshot.load_published_state", return_value={
            "last_batch_id": BATCH, "snapshot": DETAILS,
        }))
        self.releases = self.enterContext(patch("publish_snapshot.releases"))
        self.gh = self.enterContext(patch("publish_snapshot.github"))

    def test_existing_verified_release_skips_upload(self):
        self.releases.return_value = {TAG: release()}
        publisher.publish("owner/repo")
        self.gh.assert_not_called()

    @patch("publish_snapshot.archive_details", return_value=DETAILS)
    def test_bad_draft_checksum_prevents_publication(self, archive_details):
        self.releases.side_effect = [{}, {TAG: release(draft=True, digest="b" * 64)}]
        with TemporaryDirectory() as directory:
            archive = Path(directory) / "candidate.zip"
            archive.write_bytes(b"sample")
            with self.assertRaisesRegex(RuntimeError, "checksum"):
                publisher.publish("owner/repo", archive)
        self.assertEqual([call.args[1] for call in self.gh.call_args_list], ["create", "upload"])

    @patch("publish_snapshot.archive_details", return_value=DETAILS)
    def test_verified_draft_becomes_public_without_reupload(self, archive_details):
        draft = {TAG: release(draft=True)}
        self.releases.side_effect = [draft, draft, {TAG: release()}]
        with TemporaryDirectory() as directory:
            archive = Path(directory) / "candidate.zip"
            archive.write_bytes(b"sample")
            publisher.publish("owner/repo", archive)
        self.gh.assert_called_once_with(
            "release", "edit", TAG, "--repo", "owner/repo", "--draft=false", "--prerelease=true", "--latest=false",
        )

    def test_retention_deletes_only_excess_published_snapshots(self):
        tags = [f"snapshot-202612{day}_000000_000000" for day in range(22, 26)]
        entries = {tag: release(tag) for tag in tags}
        entries[TAG] = release(draft=True)
        publisher.prune("owner/repo", entries)
        self.gh.assert_called_once_with("release", "delete", tags[0], "--repo", "owner/repo", "--cleanup-tag", "--yes")
