# CapitalLake

CapitalLake is an incremental SEC financial data platform that turns Company Facts into annual and quarterly financial datasets in Databricks. Its Streamlit workbench lets you compare issuers, inspect data quality, and follow financial values back to their SEC filings.

## Scale and stack

| Source observations | Published issuers | Annual Gold records | Quarterly Gold records |
| ---: | ---: | ---: | ---: |
| **11,444,740** | **491** | **6,488** | **25,936** |

The configured universe targets **500 issuers**. The table reflects verified published coverage.

**Stack** · Python 3.12, pandas, PyArrow, Parquet, PySpark, Delta Lake, Unity Catalog, Databricks Jobs, GitHub Actions, Streamlit, Altair

## Application preview

![CapitalLake Streamlit workbench comparing annual net income and screening issuers](docs/images/capitallake-workbench.png)

**Company Intelligence** explores statements and trends. **Comparative Research** aligns fiscal periods, indexes performance, and screens issuers. **Data Intelligence** shows coverage, reconciliation results, and filing provenance.

## Engineering highlights

- **Incremental ingestion.** Fingerprints SEC payloads, standardizes the schema, validates source observations, and stages changed issuers as Parquet.
- **Medallion modeling.** Selective Delta Lake updates replace changed Bronze observations. Silver selects the latest accounting facts, and Gold constructs annual and quarterly financials.
- **Orchestration.** GitHub Actions tests ingestion, uses scoped OAuth to call Databricks Jobs, and checks that the publication checkpoint advanced after downstream tasks succeeded. Manual dispatch is available in the workflow configuration.
- **Traceability.** Gold retains filing accessions and compares fiscal-year totals with the sum of reported and derived quarters where periods, values, and concepts are comparable.

Gold covers mapped US GAAP concepts in USD. The workbench labels derived quarters and contract-revenue proxies. Coverage varies by issuer and fiscal period.

## Architecture

```mermaid
%%{init: {"theme": "neutral", "flowchart": {"nodeSpacing": 24, "rankSpacing": 26, "wrappingWidth": 175}}}%%
flowchart TB
    SEC["SEC EDGAR<br/>Company Facts"] --> Python["Python ingestion<br/>Hash, validate, and stage"]
    Actions["GitHub Actions<br/>Manual dispatch"] -. runs .-> Python
    Python --> Landing["Unity Catalog landing<br/>Parquet, manifest, pending marker"]
    Actions -. submits pending batch .-> Transform
    Landing --> Transform

    subgraph Transform["Databricks Jobs · Delta Lake"]
        direction LR
        Bronze["Bronze<br/>Selective replacement"] --> Silver["Silver<br/>Latest accounting facts"]
        Silver --> Gold["Gold<br/>Financials and reconciliation"]
    end

    Transform --> Checkpoint["Publication state<br/>Batch ID and issuer hashes"]
    Checkpoint -. informs next ingestion .-> Python
    Transform --> Snapshot["Local Parquet snapshot<br/>Financials, coverage, quality"]
    Checkpoint -. checked during export .-> Snapshot
    Snapshot --> App["Streamlit research workbench"]
```

## Run locally

Use Python 3.12, the Databricks CLI, and a SQL warehouse. The export profile needs read access to the landing checkpoint and analytics tables. Streamlit runs offline after the export.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r dashboard/requirements.txt
databricks auth login --host YOUR_WORKSPACE_URL --profile capitallake
export DATABRICKS_CONFIG_PROFILE=capitallake
python src/export_gold.py --warehouse-id YOUR_WAREHOUSE_ID
python -m streamlit run dashboard/app.py --server.address 127.0.0.1
```

See the [operations runbook](docs/operations.md) for workspace setup, workflow activation, and recovery.
