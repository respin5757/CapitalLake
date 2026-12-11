# ingest.py

import pandas as pd
import requests

from config import raw_dir, sec_headers
from file_utils import save_json

def get_ciks(limit=200):

    resp = requests.get("https://www.sec.gov/files/company_tickers.json", headers=sec_headers(), timeout=10)
    
    resp.raise_for_status()
    
    df = pd.DataFrame.from_dict(resp.json(), orient="index")
    df["cik"] = df["cik_str"].astype(str).str.zfill(10)
    
    ciks = df.drop_duplicates(subset=["cik"]).head(limit)
    
    return ciks["cik"].tolist()


def get_company_data(cik, refresh=False):
    
    file_path = raw_dir / f"CIK{cik}.json"
    
    if not refresh and file_path.exists():
        return file_path
    
    else: 
        company_data_url = (f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json")
        
        data = requests.get(company_data_url, headers=sec_headers(), timeout = 10)
        
        data.raise_for_status() 

        save_json(file_path, data.json())
        
        return file_path
    
   
