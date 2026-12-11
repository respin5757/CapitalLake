# file_utils.py

import json

def load_json(file_path):
    with open(file_path, "r", encoding="utf-8") as file:
        return json.load(file)
    
def save_json(file_path, data):
    with open(file_path, "w", encoding="utf-8") as file:
        json.dump(data, file)
        
def save_parquet(df, file_path):
    df.to_parquet(file_path, index=False)