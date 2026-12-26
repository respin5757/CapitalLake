#validation.py

import pandas as pd


def row_count(raw_data, processed_data):
    
    raw_row_count= 0
    for taxonomy, concepts in raw_data.get('facts', {}).items():
        for concept, concept_data in concepts.items():
            for unit, filings in concept_data.get('units', {}).items():
                raw_row_count += len(filings)
    
    return raw_row_count == processed_data.shape[0] and raw_row_count > 0    

def null_check(dataframe):
    non_null_columns = ('company_name', 'cik', 'concept', 'taxonomy', 'unit', 'end', 'val', 'accn', 'form', 'filed')
    null_counts= {}  
      
    for col in non_null_columns:
        if col in dataframe.columns:
            null_counts[col] = int(dataframe[col].isnull().sum())
            
    if any(count > 0 for count in null_counts.values()):
        return False
                    
    return True
    
def cik_check(raw_data, dataframe, requested_cik):
    if dataframe.empty:
        return False

    requested_cik = str(requested_cik).zfill(10)
    raw_cik = str(raw_data["cik"]).zfill(10)
    normalized_ciks = dataframe["cik"].astype(str).str.zfill(10)

    return (
        requested_cik == raw_cik
        and bool(normalized_ciks.eq(raw_cik).all())
    )
    


def column_check(dataframe):
    columns = ['company_name', 'cik', 'concept', 'taxonomy', 'unit', 'end', 'val', 'accn', 'fy', 'fp', 'form', 'filed', 'start', 'frame']
    for col in columns:
        if col not in dataframe.columns.tolist():
            return False
    return True
    

def date_validation(dataframe):

    parsed_start = pd.to_datetime(
        dataframe["start"],
        format="%Y-%m-%d",
        errors="coerce"
    )

    parsed_end = pd.to_datetime(
        dataframe["end"],
        format="%Y-%m-%d",
        errors="coerce"
    )

    parsed_filed = pd.to_datetime(
        dataframe["filed"],
        format="%Y-%m-%d",
        errors="coerce"
    )
    
    iso_date = r"[0-9]{4}-[0-9]{2}-[0-9]{2}"
    invalid_start = dataframe["start"].notna() & (
        parsed_start.isna() | ~dataframe["start"].str.fullmatch(iso_date, na=False)
    )

    invalid_end = parsed_end.isna() | ~dataframe["end"].str.fullmatch(iso_date, na=False)
    invalid_filed = parsed_filed.isna() | ~dataframe["filed"].str.fullmatch(iso_date, na=False)
    
    invalid_period = parsed_start > parsed_end
    
    invalid_dates = (
        invalid_start
        | invalid_end
        | invalid_filed
        | invalid_period
    )
    
    return invalid_dates.sum() == 0
    
    
def duplicate_check(dataframe):
    observation_key = [
        "cik",
        "taxonomy",
        "concept",
        "unit",
        "start",
        "end",
        "accn"
    ]

    return not dataframe.duplicated(
        subset=observation_key
    ).any()

def validation(raw_data, dataframe, requested_cik): 
    
    if not column_check(dataframe):
        return {
            "passed": False,
            "checks": {
                "column_check": False
            }
        }  

    checks = {
        "column_check": True,
        "row_count": row_count(raw_data, dataframe),
        "null_check": null_check(dataframe),
        "cik_check": cik_check(raw_data, dataframe, requested_cik),
        "date_validation": date_validation(dataframe),
        "finite_values": not dataframe["val"].isin([float("inf"), float("-inf")]).any(),
        "duplicate_check": duplicate_check(dataframe)
    }

    return {
        "passed": all(checks.values()),
        "checks": checks
    }
    

