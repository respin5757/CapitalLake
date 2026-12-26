# ingest.py

import requests
import hashlib
import json

from config import sec_headers, project_dir
from file_utils import load_json

def load_ciks():
    return load_json(project_dir / "config" / "company_ciks.json")


def fetch_company_data(cik):
    url = f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json"

    response = requests.get(
        url,
        headers=sec_headers(),
        timeout=30
    )

    response.raise_for_status()

    return response.json()


def compute_hash(data):
    content = json.dumps(
        data,
        sort_keys=True,
        separators=(",", ":")
    )

    return hashlib.sha256(content.encode("utf-8")).hexdigest()
