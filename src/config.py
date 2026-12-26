# config.py

import os
import re
from pathlib import Path

project_dir = Path(__file__).resolve().parent.parent

raw_dir = project_dir / "data" / "raw"

processed_dir = project_dir / "data" / "processed"

reports_dir = project_dir / "data" / "reports"

batches_dir = project_dir / "data" / "batches"

landing_volume = "dbfs:/Volumes/capital_lake/landing/ingestion_batches"

def sec_headers():
    email = os.environ.get("SEC_EMAIL")
    if email is None:
        env_file = project_dir / ".env"
        if env_file.is_file():
            for line in env_file.read_text(encoding="utf-8").splitlines():
                key, separator, value = line.partition("=")
                if separator and key.strip() == "SEC_EMAIL":
                    email = value.strip().strip('"').strip("'")
                    break

    email = (email or "").strip()
    if not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", email) or email.lower().endswith("@example.com"):
        raise RuntimeError("Set SEC_EMAIL to your contact email in the environment or project .env before accessing SEC EDGAR.")

    return {
        "User-Agent": f"CapitalLake {email}",
        "Accept-Encoding": "gzip, deflate",
    }


for directory in (raw_dir, processed_dir, reports_dir, batches_dir):
    directory.mkdir(parents=True, exist_ok=True)
