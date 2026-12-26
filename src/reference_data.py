from pathlib import Path

import pandas as pd
import requests

from config import sec_headers, project_dir


REFERENCE_URL = "https://www.sec.gov/files/company_tickers_exchange.json"
REFERENCE_DIR = Path(project_dir) / "data" / "reference"


def get_company_reference():
    response = requests.get(
        REFERENCE_URL, headers=sec_headers(), timeout=30
    )

    response.raise_for_status()
    data = response.json()

    df = pd.DataFrame(data["data"], columns=data["fields"])

    df = df[["cik", "name", "ticker", "exchange"]]
    df = df.rename(columns={"name": "company_name"}).astype("string")

    df["cik"] = df["cik"].str.zfill(10)

    if df.empty or not df["cik"].str.fullmatch(
        r"\d{10}"
    ).fillna(False).all():
        raise ValueError("Company reference data is empty or contains invalid CIKs")

    return df.drop_duplicates().sort_values(list(df.columns)).reset_index(drop=True)


def refresh_company_reference():
    reference_df = get_company_reference()

    REFERENCE_DIR.mkdir(parents=True, exist_ok=True)
    output_path = REFERENCE_DIR / "company_reference.parquet"

    reference_df.to_parquet(output_path, index=False)

    print(f"Reference rows: {len(reference_df):,}")
    print(f"Distinct CIKs: {reference_df['cik'].nunique():,}")
    print(f"Saved to: {output_path}")

    return output_path
