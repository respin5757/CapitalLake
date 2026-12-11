#main.py

import time
from datetime import datetime, timezone

import pandas as pd
import requests

from config import processed_dir, reports_dir
from extract import load_raw_data, extract_financial_facts, create_dataframe
from file_utils import save_parquet
from ingest import get_company_data, get_ciks
from validation import validation

def main():
    
    
    ciks = get_ciks(limit=200) 
    
    execution_results = []
    
    run_ts = datetime.now(timezone.utc)
    file_stamp = run_ts.strftime("%Y%m%d_%H%M%S")
    
    for cik in ciks:
        try:
            get_company_data(cik, refresh=False)
            raw_data = load_raw_data(cik)
            financial_facts = extract_financial_facts(raw_data)
            df = create_dataframe(financial_facts)
            
            results = validation(raw_data, df, cik)
            
            if results["passed"]:
                print(f"CIK {cik}: Validation passed. Saving Parquet.")
                save_parquet(df, processed_dir / f"CIK{cik}.parquet")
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
                    "Error":", ".join(failed_checks),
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

        except (OSError, ValueError) as e:
            execution_results.append({
                "CIK": cik,
                "Rows": 0,
                "Error": str(e),
                "Status": "PROCESSING_ERROR"
            })
            print(f"CIK {cik}: Processing failed: {e}") 
               
        time.sleep(0.15) # delay to avoid hitting SEC rate limits

    execution_report_df = pd.DataFrame(execution_results)
    save_parquet(execution_report_df, reports_dir / f"execution_report_{file_stamp}.parquet")
    
    return execution_report_df
    
if __name__ == "__main__":
    main()