# CapitalLake

CapitalLake fetches SEC EDGAR Company Facts, extracts and validates financial observations, and writes per-company Parquet files and execution reports.

The current dataset covers 199 companies and 4,590,872 observations across 14 columns with one standardized schema.

Install with `python -m pip install -r requirements.txt`. Copy `.env.example` to `.env`, set `SEC_EMAIL` to your contact email, and run `python src/main.py`. Run `python scripts/schema_profile.py` to inspect local Parquet schemas.

Planned development includes Databricks, PySpark, and Delta Lake.
