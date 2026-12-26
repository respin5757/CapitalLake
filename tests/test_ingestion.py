import copy
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import pandas as pd
import pyarrow.parquet as pq
import requests

import main
from extract import create_dataframe, extract_financial_facts
from ingest import compute_hash
from reference_data import get_company_reference
from validation import validation


CIK = "0000000001"
OTHER_CIK = "0000000002"
BATCH = "20261225_222334_552089"


def company(cik=CIK):
    return {
        "cik": int(cik),
        "entityName": "Example Manufacturing",
        "facts": {
            "us-gaap": {"Assets": {"units": {"USD": [{
                "end": "2025-12-31", "filed": "2026-02-04", "val": 1250,
                "accn": "0000000001-26-000001", "form": "10-K",
            }]}}},
            "dei": {"Shares": {"units": {"shares": [{
                "start": "2025-01-01", "end": "2025-12-31", "filed": "2026-02-04",
                "val": 100, "accn": "0000000001-26-000001", "form": "10-K", "fy": 2025,
            }]}}},
        },
    }


class ExtractionTests(unittest.TestCase):
    def test_extract_standard_schema_and_validate_nullable_start(self):
        source = company()
        frame = create_dataframe(extract_financial_facts(source))
        self.assertEqual(len(frame.columns), 14)
        self.assertEqual(frame["cik"].tolist(), [CIK, CIK])
        self.assertEqual(set(frame["taxonomy"]), {"us-gaap", "dei"})
        self.assertTrue(pd.isna(frame.loc[0, "start"]))
        self.assertEqual(str(frame["fy"].dtype), "Int64")
        self.assertEqual(str(frame["val"].dtype), "float64")
        self.assertTrue(validation(source, frame, CIK)["passed"])

    def test_checks_invalid_financial_data(self):
        source = company()
        frame = create_dataframe(extract_financial_facts(source))
        for field, value, check in (
            ("end", "2025-2-30", "date_validation"),
            ("filed", "2026-2-4", "date_validation"),
            ("start", "2026-01-01", "date_validation"),
            ("val", float("inf"), "finite_values"),
            ("cik", OTHER_CIK, "cik_check"),
            ("accn", None, "null_check"),
        ):
            with self.subTest(field=field, value=value):
                bad = frame.copy()
                bad.loc[0, field] = value
                self.assertFalse(validation(source, bad, CIK)["checks"][check])
        duplicates = pd.concat([frame, frame], ignore_index=True)
        self.assertFalse(validation(source, duplicates, CIK)["checks"]["duplicate_check"])
        self.assertFalse(validation(source, create_dataframe([]), CIK)["checks"]["row_count"])

    def test_hash_is_stable_under_key_order_but_sensitive_to_source_values(self):
        source = company()
        shuffled = dict(reversed(list(source.items())))
        self.assertEqual(compute_hash(source), compute_hash(shuffled))
        changed = copy.deepcopy(source)
        changed["entityName"] = "Renamed Manufacturing"
        self.assertNotEqual(compute_hash(source), compute_hash(changed))

    @patch("reference_data.sec_headers")
    @patch("reference_data.requests.get")
    def test_reference_snapshot_is_stable_under_record_reordering(self, get, headers):
        data = [[2, "Other", "TWO", None], [1, "Example", "ONE", "NYSE"]]
        def response(rows):
            return Mock(**{"json.return_value": {
                "fields": ["cik", "name", "ticker", "exchange"], "data": rows,
            }})
        get.side_effect = [response(data + data[:1]), response(list(reversed(data)))]
        first, second = get_company_reference(), get_company_reference()
        pd.testing.assert_frame_equal(first, second)
        self.assertEqual(first["cik"].tolist(), [CIK, OTHER_CIK])


class MainTests(unittest.TestCase):
    def setUp(self):
        temp_dir = self.enterContext(tempfile.TemporaryDirectory())
        output = Path(temp_dir)
        self.enterContext(patch.object(main, "batches_dir", output))
        self.enterContext(patch.object(main, "reports_dir", output))
        self.enterContext(patch.object(main.time, "sleep"))
        self.state = self.enterContext(patch.object(main, "load_published_state"))
        self.state.return_value = {"last_batch_id": BATCH, "hashes": {CIK: "0" * 64, OTHER_CIK: "1" * 64}}
        self.fetch = self.enterContext(patch.object(main, "fetch_company_data"))
        self.reference = self.enterContext(patch.object(main, "get_company_reference"))
        self.publish = self.enterContext(patch.object(main, "publish_batch"))
        self.enterContext(patch.object(main, "load_ciks", return_value=[CIK, OTHER_CIK]))
        self.reference.return_value = pd.DataFrame(
            [(CIK, "Example", "ONE", "NYSE")], columns=["cik", "company_name", "ticker", "exchange"]
        ).astype("string")

    def test_unchanged_company_skips_extraction_and_upload_in_subset_run(self):
        self.fetch.return_value = company()
        self.state.return_value["hashes"][CIK] = compute_hash(company())
        with patch.object(main, "extract_financial_facts") as extract:
            report = main.main([CIK])
        self.assertEqual(report["Status"].tolist(), ["UNCHANGED"])
        extract.assert_not_called()
        self.reference.assert_not_called()
        self.publish.assert_not_called()

    def test_partial_failure_only_stages_valid_companies(self):
        self.fetch.side_effect = [company(), requests.Timeout("SEC unavailable")]
        report = main.main()
        self.assertEqual(report["Status"].tolist(), ["PASS", "INGESTION_ERROR"])
        batch_path, manifest, base = self.publish.call_args.args
        self.assertEqual(manifest["base_batch_id"], BATCH)
        self.assertEqual(manifest["companies"], [{
            "cik": CIK, "hash": compute_hash(company()), "rows": 2, "file": f"CIK{CIK}.parquet"
        }])
        self.assertEqual(pq.read_metadata(batch_path / manifest["companies"][0]["file"]).num_rows, 2)
        self.assertEqual(base["hashes"][OTHER_CIK], "1" * 64)

    def test_all_failed_and_invalid_facts_never_stage(self):
        self.fetch.side_effect = [company(OTHER_CIK), requests.Timeout("SEC unavailable")]
        report = main.main()
        self.assertEqual(report["Status"].tolist(), ["VALIDATION_FAILED", "INGESTION_ERROR"])
        self.publish.assert_not_called()
        self.reference.assert_not_called()

    def test_reference_only_batch_then_unchanged_reference(self):
        self.state.return_value["hashes"] = {
            cik: compute_hash(company(cik)) for cik in (CIK, OTHER_CIK)
        }
        self.fetch.side_effect = company
        first = main.main()
        self.assertEqual(first["Status"].tolist(), ["UNCHANGED", "UNCHANGED"])
        _, manifest, _ = self.publish.call_args.args
        self.assertEqual(manifest["companies"], [])
        self.assertEqual(manifest["reference"]["rows"], 1)
        self.state.return_value["reference"] = manifest["reference"]
        self.publish.reset_mock()
        main.main()
        self.publish.assert_not_called()
