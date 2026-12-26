"""Read published research data and derive comparable fiscal series."""

import json
import re
from io import BytesIO
from zipfile import ZipFile

import pandas as pd


STATEMENTS = {
    "Income statement": ("revenue", "operating_income", "net_income"),
    "Balance sheet": ("total_assets", "total_liabilities", "equity"),
    "Cash flow": ("operating_cash_flow",),
}
AMOUNTS = {
    "revenue": "Revenue",
    "operating_income": "Operating income",
    "net_income": "Net income",
    "total_assets": "Total assets",
    "total_liabilities": "Total liabilities",
    "equity": "Equity",
    "operating_cash_flow": "Operating cash flow",
}
RATIOS = {
    "revenue_growth_yoy": "Revenue growth YoY",
    "operating_margin": "Operating margin",
    "net_profit_margin": "Net profit margin",
    "liabilities_to_assets": "Liabilities / assets",
}
METRICS = {**AMOUNTS, **RATIOS}


def read_research(path, *, max_bytes=None):
    with ZipFile(path) as archive:
        if max_bytes is not None and sum(entry.file_size for entry in archive.infolist()) > max_bytes:
            raise ValueError("Snapshot archive exceeds its unpacked size limit.")
        metadata = json.loads(archive.read("metadata.json"))
        tables = [
            pd.read_parquet(BytesIO(archive.read(f"{name}.parquet")))
            for name in ("financials", "coverage", "reconciliation")
        ]
    return metadata, *tables


def listings(value):
    return json.loads(value) if pd.notna(value) and value else []


def company_labels(coverage):
    labels = {}
    for row in coverage.sort_values(["company_name", "cik"], key=lambda col: col.str.casefold()).itertuples():
        tickers = sorted({listing["ticker"] for listing in listings(row.listings) if listing.get("ticker")})
        name = row.company_name
        labels[row.cik] = f"{'/'.join(tickers)} · {name}" if tickers else f"{name} · {row.cik}"
    return labels


def period_label(row):
    year = f"FY {row.fiscal_year}"
    return f"{year} Q{row.fiscal_quarter}" if pd.notna(row.fiscal_quarter) else year


def filing_url(cik, accession):
    if not isinstance(cik, str) or not re.fullmatch(r"[0-9]{10}", cik):
        return None
    if not isinstance(accession, str) or not re.fullmatch(r"[0-9]{10}-[0-9]{2}-[0-9]{6}", accession):
        return None
    directory = accession.replace("-", "")
    return f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{directory}/{accession}-index.htm"


def common_index(frame, companies, metric):
    """Index each issuer to its own value in the first shared positive fiscal period."""
    values = frame.pivot(index="period_key", columns="cik", values=metric).reindex(columns=companies)
    starts = values.loc[(values.gt(0) & values.lt(float("inf"))).all(axis=1)].sort_index()
    if starts.empty:
        return frame.iloc[:0].copy(), None
    base_key = starts.index[0]
    indexed = frame[frame["period_key"].ge(base_key)].copy()
    indexed["indexed"] = indexed[metric] / indexed["cik"].map(starts.iloc[0]) * 100
    if metric == "revenue":
        base_concepts = indexed[indexed["period_key"].eq(base_key)].set_index("cik")["revenue_concept"]
        comparable = indexed["revenue_concept"].eq(indexed["cik"].map(base_concepts)).fillna(False)
        indexed.loc[~comparable, "indexed"] = float("nan")
    return indexed, base_key


def amount(value, percent=False):
    if pd.isna(value):
        return "—"
    if percent:
        return f"{value:.1%}"
    sign = "−" if value < 0 else ""
    for scale, suffix in ((1e12, "T"), (1e9, "B"), (1e6, "M")):
        if abs(value) >= scale:
            return f"{sign}${abs(value) / scale:,.2f}{suffix}"
    return f"{sign}${abs(value):,.0f}"
