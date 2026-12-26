# Operations

## Set up Databricks

Use Unity Catalog and serverless compute. Authenticate the CLI with `databricks auth login --host YOUR_WORKSPACE_URL --profile capitallake` and export `DATABRICKS_CONFIG_PROFILE=capitallake`.

For a fresh workspace, create the landing volume and Bronze table.

```sql
CREATE CATALOG IF NOT EXISTS capital_lake;
CREATE SCHEMA IF NOT EXISTS capital_lake.landing;
CREATE SCHEMA IF NOT EXISTS capital_lake.bronze;
CREATE VOLUME IF NOT EXISTS capital_lake.landing.ingestion_batches;

CREATE TABLE IF NOT EXISTS capital_lake.bronze.financial_facts (
  company_name STRING, cik STRING, concept STRING, taxonomy STRING, unit STRING,
  `end` STRING, val DOUBLE, accn STRING, fy BIGINT, fp STRING, form STRING,
  filed STRING, `start` STRING, frame STRING, source_file STRING, ingested_at TIMESTAMP
) USING DELTA;
```

Import [the five job notebooks](../notebooks). Chain them in order, set job parameter `batch_id`, and allow one concurrent run. Upload `src/snapshot_format.py` as a workspace file and set notebook 05's `snapshot_module_dir` to its parent absolute `/Workspace/...` path. The job identity needs access to the volume and tables. On a fresh volume, set `SEC_EMAIL`, run `python src/main.py --initialize-state`, then run the job with the staged batch ID.

## Run and schedule

Set the GitHub secrets `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET`, and `SEC_EMAIL`. Use OAuth scopes `files jobs`. Grant the service principal catalog and schema usage, read/write access to the landing volume, and `CAN_MANAGE_RUN` on the job.

Run [the workflow](../.github/workflows/financial_pipeline.yml) manually. Verify a changed run and a no-change run, then set repository variable `CAPITAL_LAKE_WEEKLY_ENABLED=true` for Saturdays at **8:17 a.m. Central**. Execution summaries show outcomes by issuer and validated observation counts.

## Serve the data

Notebook 05 builds one Parquet archive on the driver and checks its copy before advancing the checkpoint. Actions verifies the checksum, uploads a draft prerelease, checks the upload, then makes it public. It skips existing versions and retains the three most recent data releases.

Set the Community Cloud entrypoint to `dashboard/app.py` on `main` with Python 3.12. Streamlit checks for updates every ten minutes and keeps the most recent usable data during outages. The host uses no Databricks credentials. A cold start needs a reachable feed, and Community Cloud can sleep when idle. [Hosting limits](https://docs.streamlit.io/deploy/streamlit-community-cloud/manage-your-app)

## Recover a failed batch

- Check the Databricks run and `pending.json`. If the run is still active, wait. If it failed before publication, repair it with the same batch ID and inputs.
- If `state.json` already shows the batch but the pending marker remains, verify the hashes and repair only notebook 05. Restore a missing or damaged checkpoint from a verified publication before resuming.
- Delta commits per table. A failed run can leave newer tables visible before the checkpoint advances. The snapshot exporter checks the checkpoint before and after reading.
- If GitHub publication fails after the checkpoint advances, rerun the workflow. Unchanged ingestion still checks for a missing release. A GitHub draft stays private until the asset is verified.

## Data notes

The 500-CIK list retains published issuers and uses NYSE or Nasdaq listings for additions. [Exclusions](../config/company_facts_exclusions.json) record confirmed SEC payload gaps. To grow the list, use `python src/expand_universe.py --reference data/reference/company_reference.parquet --target TARGET` with a saved SEC reference.

Gold covers US GAAP in USD. Derived quarters can mix filing vintages. Comparable annual and quarterly sums pass within the greater of $1 million and 0.1% of the annual amount.

For offline analysis, run `python src/export_gold.py --warehouse-id YOUR_WAREHOUSE_ID` with an authenticated profile. The app will read the resulting local archive. The public feed carries only the compact research tables, which keeps Databricks compute out of the dashboard request path.
