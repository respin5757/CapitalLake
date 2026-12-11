# schema_profile.py

import sys
from pathlib import Path
from collections import defaultdict, Counter

import pyarrow.parquet as pq

# Add the production source directory to the module search path.
sys.path.insert(
    0, str(Path(__file__).resolve().parents[1] / "src")
)

from config import processed_dir


def profile_parquet_schemas(directory: Path):

    files = sorted(directory.glob("*.parquet"))

    column_types = defaultdict(Counter)
    nullability = defaultdict(Counter)
    schema_files = defaultdict(list)

    total_rows = 0

    for file_path in files:

        parquet_file = pq.ParquetFile(file_path)
        schema = parquet_file.schema_arrow

        schema_fields = []

        total_rows += parquet_file.metadata.num_rows

        for field in schema:

            column_types[field.name][str(field.type)] += 1
            nullability[field.name][field.nullable] += 1

            schema_fields.append((field.name, str(field.type)))

        signature = tuple(sorted(schema_fields))

        schema_files[signature].append(file_path.name)

    return total_rows, column_types, nullability, schema_files


if __name__ == "__main__":

    total_rows, column_types, nullability, schema_files = (
        profile_parquet_schemas(processed_dir)
    )

    files_inspected = sum(
        len(filenames) for filenames in schema_files.values()
    )

    print("\n--- Dataset Summary ---")
    print(f"Files inspected: {files_inspected}")
    print(f"Total observations: {total_rows:,}")
    print(f"Unique columns: {len(column_types)}")
    print(f"Unique schemas: {len(schema_files)}")

    print("\n--- Inconsistent Column Types ---")

    inconsistent_columns = []

    for column, types in column_types.items():
        if len(types) > 1:
            inconsistent_columns.append(column)
            print(f"{column}: {dict(types)}")

    print("\n--- Schema Groups ---")

    for index, (signature, filenames) in enumerate(
        schema_files.items(), start=1
    ):

        schema_dict = dict(signature)

        print(f"\nSchema {index}")
        print(f"Number of files: {len(filenames)}")
        print(f"Representative file: {filenames[0]}")

        for column in inconsistent_columns:
            print(f"  {column}: {schema_dict.get(column, 'MISSING')}")

    print("\n--- Column Presence ---")

    for column, types in column_types.items():
        presence = sum(types.values())

        if presence != files_inspected:
            print(f"{column}: present in {presence}/{files_inspected} files")