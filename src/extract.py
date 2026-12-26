# extract.py

import pandas as pd

from config import raw_dir
from file_utils import load_json

def load_raw_data(cik):
    
    company_data = load_json(raw_dir/f"CIK{cik}.json")
        
    return company_data

def extract_financial_facts(company_data):
    
    cik = str(company_data['cik']).zfill(10)
    company_name = company_data['entityName']
    processed_company_data = []

    for taxonomy, concepts in company_data.get('facts', {}).items():
        for concept, concept_data in concepts.items():
            for unit, filings in concept_data.get('units', {}).items():
                for entry in filings:
                    record = {
                        'company_name': company_name,
                        'cik': cik,
                        'concept': concept,
                        'taxonomy': taxonomy,
                        'unit': unit,
                        'end': entry.get('end'),
                        'val': entry.get('val'),
                        'accn': entry.get('accn'),
                        'fy': entry.get('fy'),
                        'fp': entry.get('fp'),
                        'form': entry.get('form'),
                        'filed': entry.get('filed'),
                        'start': entry.get('start'),
                        'frame': entry.get('frame')
                    }
                    processed_company_data.append(record)
        
    return processed_company_data

def create_dataframe(records):
    schema = {
        "company_name": "string",
        "cik": "string",
        "concept": "string",
        "taxonomy": "string",
        "unit": "string",
        "end": "string",
        "val": "float64",
        "accn": "string",
        "fy": "Int64",
        "fp": "string",
        "form": "string",
        "filed": "string",
        "start": "string",
        "frame": "string"
    }
    return pd.DataFrame(records, columns=list(schema)).astype(schema)

