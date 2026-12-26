import unittest

import pandas as pd

from dashboard.research import common_index, filing_url


class ResearchTests(unittest.TestCase):
    def test_index_uses_first_shared_positive_fiscal_period(self):
        frame = pd.DataFrame({
            "cik": ["A", "A", "A", "B", "B", "B"],
            "period_key": [2023, 2024, 2025, 2023, 2024, 2025],
            "net_income": [10, 20, 25, -10, 50, 40],
        })
        indexed, base = common_index(frame, ["A", "B"], "net_income")
        self.assertEqual(base, 2024)
        self.assertEqual(indexed["indexed"].tolist(), [100.0, 125.0, 100.0, 80.0])

    def test_index_without_shared_period_is_empty(self):
        frame = pd.DataFrame({"cik": ["A", "B"], "period_key": [2023, 2024], "net_income": [10, 100]})
        indexed, base = common_index(frame, ["A", "B"], "net_income")
        self.assertIsNone(base)
        self.assertTrue(indexed.empty)

    def test_indexed_revenue_excludes_values_from_a_different_concept(self):
        frame = pd.DataFrame({
            "cik": ["A", "A", "B", "B"], "period_key": [2024, 2025, 2024, 2025],
            "revenue": [100, 125, 200, 240],
            "revenue_concept": ["Revenues", "SalesRevenueNet", "Revenues", "Revenues"],
        })
        indexed, base = common_index(frame, ["A", "B"], "revenue")
        self.assertEqual(base, 2024)
        self.assertTrue(pd.isna(indexed["indexed"].iloc[1]))
        self.assertEqual(indexed["indexed"].iloc[3], 120)

    def test_filing_url_requires_a_valid_issuer_and_accession(self):
        self.assertEqual(
            filing_url("0000320193", "0000320193-25-000079"),
            "https://www.sec.gov/Archives/edgar/data/320193/000032019325000079/0000320193-25-000079-index.htm",
        )
        self.assertIsNone(filing_url("0000320193", None))
        self.assertIsNone(filing_url("0000320193", "../bad"))
        self.assertIsNone(filing_url("invalid", "0000320193-25-000079"))
