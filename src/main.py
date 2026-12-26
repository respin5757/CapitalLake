# main.py

import argparse
import time
from datetime import datetime, timezone

import pandas as pd
import requests

from reference_data import get_company_reference
from config import batches_dir, reports_dir
from extract import extract_financial_facts, create_dataframe
from file_utils import save_json, save_parquet
from ingest import fetch_company_data, compute_hash, load_ciks
from validation import validation
from batch_utils import CIK, REFERENCE_FILE, load_published_state, matches, publish_batch


def main(ciks=None, *, allow_bootstrap=False):

    test_run = ciks is not None

    if ciks is None:
        ciks = load_ciks()

    ciks = list(ciks)
    if not ciks or not all(matches(CIK, cik) for cik in ciks) or len(ciks) != len(set(ciks)):
        raise ValueError("Provide a nonempty list of unique, ten-digit CIK strings.")

    published_state = load_published_state(allow_bootstrap=allow_bootstrap)
    published_hashes = published_state["hashes"]

    execution_results = []
    changed_companies = []

    run_ts = datetime.now(timezone.utc)
    file_stamp = run_ts.strftime("%Y%m%d_%H%M%S_%f")

    batch_id = f"test_{file_stamp}" if test_run else file_stamp
    batch_dir = batches_dir / batch_id
    batch_dir.mkdir()

    for cik in ciks:
        try:
            raw_data = fetch_company_data(cik)
            content_hash = compute_hash(raw_data)

            if published_hashes.get(cik) == content_hash:
                print(f"CIK {cik}: Unchanged. Skipping.")

                execution_results.append({
                    "CIK": cik,
                    "Rows": 0,
                    "Error": None,
                    "Status": "UNCHANGED"
                })

                continue

            financial_facts = extract_financial_facts(raw_data)
            df = create_dataframe(financial_facts)

            results = validation(raw_data, df, cik)

            if results["passed"]:
                print(f"CIK {cik}: Validation passed. Saving Parquet.")

                filename = f"CIK{cik}.parquet"

                save_json(batch_dir / f"CIK{cik}.json", raw_data)
                save_parquet(df, batch_dir / filename)

                changed_companies.append({
                    "cik": cik,
                    "hash": content_hash,
                    "rows": len(df),
                    "file": filename
                })

                execution_results.append({
                    "CIK": cik,
                    "Rows": len(df),
                    "Error": None,
                    "Status": "PASS"
                })

            else:
                failed_checks = [
                    name
                    for name, passed in results["checks"].items()
                    if not passed
                ]

                execution_results.append({
                    "CIK": cik,
                    "Rows": 0,
                    "Error": ", ".join(failed_checks),
                    "Status": "VALIDATION_FAILED"
                })

                print(f"CIK {cik}: Validation failed.")
                print(results["checks"])

        except requests.exceptions.RequestException as e:
            execution_results.append({
                "CIK": cik,
                "Rows": 0,
                "Error": str(e),
                "Status": "INGESTION_ERROR"
            })

            print(f"CIK {cik}: SEC request failed: {e}")

        except (OSError, ValueError, KeyError, TypeError, AttributeError) as e:
            execution_results.append({
                "CIK": cik,
                "Rows": 0,
                "Error": str(e),
                "Status": "PROCESSING_ERROR"
            })

            print(f"CIK {cik}: Processing failed: {e}")

        finally:
            time.sleep(0.2)

    execution_report_df = pd.DataFrame(execution_results)

    save_parquet(
        execution_report_df,
        reports_dir / f"execution_report_{file_stamp}.parquet"
    )

    manifest = {
        "batch_id": batch_id,
        "base_batch_id": published_state["last_batch_id"],
        "created_at": run_ts.isoformat(),
        "test_run": test_run,
        "companies": changed_companies,
    }
    if not test_run and execution_report_df["Status"].isin(["PASS", "UNCHANGED"]).any():
        reference_df = get_company_reference()
        reference_df = reference_df[reference_df["cik"].isin(set(ciks) | published_hashes.keys())]
        if reference_df.empty:
            raise ValueError("SEC company reference contains no records for the CapitalLake universe.")
        records = reference_df.astype(object).where(reference_df.notna(), None).to_dict("records")
        reference_hash = compute_hash(records)
        if reference_hash != published_state.get("reference", {}).get("hash"):
            save_parquet(reference_df, batch_dir / REFERENCE_FILE)
            manifest["reference"] = {
                "batch_id": batch_id,
                "file": REFERENCE_FILE,
                "hash": reference_hash,
                "rows": len(reference_df),
            }

    if changed_companies or "reference" in manifest:
        remote_dir = publish_batch(batch_dir, manifest, published_state)

        print(f"Batch uploaded: {remote_dir}")

    else:
        print("No validated changes to upload.")

    print(execution_report_df["Status"].value_counts())

    return execution_report_df


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Validate SEC observations and stage changes.")
    parser.add_argument("--initialize-state", action="store_true", help="Allow a new workspace without state.json.")
    options = parser.parse_args()
    report = main(allow_bootstrap=options.initialize_state)
    raise SystemExit(0 if report["Status"].isin(["PASS", "UNCHANGED"]).all() else 1)
