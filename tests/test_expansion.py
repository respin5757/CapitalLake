import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from zipfile import ZipFile

import pandas as pd

import export_gold
from snapshot_format import GOLD_PARTITIONS, METRICS
from expand_universe import select_ciks


class ExpansionTests(unittest.TestCase):
    def setUp(self):
        self.reference = pd.DataFrame({
            "cik": ["0000000004", "0000000003", "0000000002", "0000000003"],
            "exchange": ["Nasdaq", "NYSE", "OTC", "Nasdaq"],
        })

    def test_retains_original_order_and_appends_unique_eligible_ciks(self):
        current = ["0000000005", "0000000001"]
        self.assertEqual(
            select_ciks(current, self.reference, 4),
            [*current, "0000000003", "0000000004"],
        )
        self.assertEqual(select_ciks(current, self.reference, 3), [*current, "0000000003"])

    def test_rejects_unavailable_target_or_removing_existing_ciks(self):
        current = ["0000000001", "0000000002"]
        with self.assertRaisesRegex(ValueError, "cannot remove"):
            select_ciks(current, self.reference, 1)
        with self.assertRaisesRegex(ValueError, "Only 2"):
            select_ciks(current, self.reference, 5)

    def test_skips_known_unavailable_ciks_without_removing_pinned_issuers(self):
        current = ["0000000001"]
        self.assertEqual(
            select_ciks(current, self.reference, 2, excluded=["0000000003"]),
            ["0000000001", "0000000004"],
        )
        with self.assertRaisesRegex(ValueError, "overlaps"):
            select_ciks(current, self.reference, 2, excluded=current)


class SnapshotExportTests(unittest.TestCase):
    def test_exports_disjoint_partitions_and_publishes_one_local_archive(self):
        rows = []
        for issuer in range(GOLD_PARTITIONS):
            for frequency, quarter in (("Annual", None), ("Quarterly", "4")):
                rows.append({
                    "frequency": frequency, "fiscal_quarter": quarter,
                    "cik": f"{issuer + 4:010d}", "company_name": "Example", "taxonomy": "us-gaap",
                    "currency": "USD", "fiscal_year": "2025", "period_start": "2025-01-01",
                    "period_end": "2025-12-31", "revenue_is_contract_proxy": "false",
                    **dict.fromkeys(METRICS, "100"),
                })
        gold = pd.DataFrame(rows)
        coverage = pd.DataFrame({
            "cik": gold["cik"].unique(), "observations": "10", "latest_facts": "5", "conflicts": "0",
        })
        checks = pd.DataFrame({
            "period_end": ["2025-12-31"], **dict.fromkeys((
                "fiscal_year", "annual_value", "quarterly_total", "difference", "tolerance",
                "populated_quarters", "derived_quarters",
            ), ["1"]),
        })
        partitions = []
        for bucket in range(GOLD_PARTITIONS):
            partitions.append(gold[gold["cik"].astype(int).mod(GOLD_PARTITIONS).eq(bucket)])

        state = {"last_batch_id": "20261225_222334_552089", "published_at": "2026-12-25T22:46:32Z", "hashes": dict.fromkeys(coverage["cik"], "0" * 64)}
        with (
            TemporaryDirectory() as directory,
            patch("export_gold.load_published_state", return_value=state),
            patch("export_gold.query_warehouse", side_effect=[*partitions, coverage, checks]) as query,
        ):
            destination = Path(directory) / "snapshot.zip"
            frame, metadata = export_gold.export_gold("warehouse", destination)
            self.assertEqual(len(frame), len(gold))
            for bucket, call in enumerate(query.call_args_list[:GOLD_PARTITIONS]):
                self.assertEqual(call.args[1].count(f"pmod(CAST(cik AS BIGINT), 4) = {bucket}"), 2)
            with ZipFile(destination) as archive:
                self.assertEqual(set(archive.namelist()), {
                    "metadata.json", "financials.parquet", "coverage.parquet", "reconciliation.parquet",
                })
                self.assertEqual(json.loads(archive.read("metadata.json")), metadata)
