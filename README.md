# CapitalLake

[Open the live Streamlit app](https://capitallake.streamlit.app/)

CapitalLake is an incremental SEC financial data platform that turns Company Facts into annual and quarterly financial datasets in Databricks. Its Streamlit workbench lets you compare issuers, inspect data quality, and follow financial values back to their SEC filings.

## Scale and stack

| Source observations | Published issuers | Annual Gold records | Quarterly Gold records |
| ---: | ---: | ---: | ---: |
| **11,444,740** | **491** | **6,488** | **25,936** |

The published expansion added 292 issuers and skipped 199 unchanged payloads. Databricks completed in 7m 34s. The pinned list targets 500 issuers.

**Stack** · Python 3.12, pandas, PyArrow, Parquet, PySpark, Delta Lake, Unity Catalog, Databricks Jobs, GitHub Actions, Streamlit, Altair

## Application preview

![CapitalLake Streamlit workbench comparing annual net income and screening issuers](docs/images/capitallake-workbench.png)

**Company Intelligence** explores statements and trends. **Comparative Research** aligns fiscal periods, indexes performance, and screens issuers. **Data Intelligence** shows coverage, reconciliation results, and filing provenance.

## Engineering highlights

- **Incremental ingestion.** Fingerprints SEC payloads, standardizes the schema, validates source observations, and stages changed issuers as Parquet.
- **Medallion modeling.** Selective Delta Lake updates replace changed Bronze observations. Silver selects the latest accounting facts, and Gold constructs annual and quarterly financials.
- **Orchestration.** GitHub Actions tests ingestion and calls Databricks Jobs with scoped OAuth. The job checks the snapshot before advancing the checkpoint, and Actions publishes the verified archive to GitHub Releases.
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

    Transform --> Checkpoint["Publication state<br/>Batch ID, issuer hashes, snapshot checksum"]
    Checkpoint -. informs next ingestion .-> Python
    Checkpoint --> Releases["GitHub Releases<br/>Versioned Parquet snapshot"]
    Releases -->|HTTPS| App["Streamlit research workbench"]
```

## Run locally

Use Python 3.12. The app reads the [public data releases](https://github.com/respin5757/CapitalLake/releases) over HTTPS. A local export takes precedence when present.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r dashboard/requirements.txt
python -m streamlit run dashboard/app.py --server.address 127.0.0.1
```

See the [operations runbook](docs/operations.md) for workspace setup, workflow activation, and recovery.
