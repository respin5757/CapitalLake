"""Expand the pinned CIK universe from a saved SEC company reference."""

import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd

from batch_utils import CIK, matches
from config import project_dir
from file_utils import load_json
from ingest import load_ciks


def select_ciks(current, reference, target, *, excluded=()):
    if not current or not all(matches(CIK, cik) for cik in current) or len(set(current)) != len(current):
        raise ValueError("The current universe must contain unique ten-digit CIK strings.")
    if target < len(current):
        raise ValueError("The target cannot remove issuers from the pinned universe.")

    excluded = set(excluded)
    if excluded.intersection(current):
        raise ValueError("The pinned universe overlaps the SEC Company Facts exclusions.")

    listed = reference.loc[reference["exchange"].isin(["NYSE", "Nasdaq"]), "cik"]
    if not all(matches(CIK, cik) for cik in listed):
        raise ValueError("Exchange-listed CIKs must be ten-digit strings.")
    additions = sorted(set(listed) - set(current) - excluded)
    needed = target - len(current)
    if len(additions) < needed:
        raise ValueError(f"Only {len(additions)} additional exchange-listed CIKs are available.")
    return [*current, *additions[:needed]]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference", type=Path, required=True)
    parser.add_argument("--target", type=int, required=True)
    args = parser.parse_args()

    current = load_ciks()
    exclusions = load_json(project_dir / "config" / "company_facts_exclusions.json")
    universe = select_ciks(current, pd.read_parquet(args.reference), args.target, excluded=exclusions)
    path = project_dir / "config" / "company_ciks.json"
    with TemporaryDirectory(dir=path.parent) as scratch:
        output = Path(scratch) / path.name
        output.write_text(json.dumps(universe, indent=2) + "\n", encoding="utf-8")
        output.replace(path)
    print(f"Retained {len(current)} configured CIKs and added {len(universe) - len(current)}.")
