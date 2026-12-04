# Cloud Databricks & Respiratory CSV to SQL Server ETL Pipeline

> **Enterprise Confidentiality Notice (NDA):** This repository presents the reference architecture and a fully sanitized implementation of a production healthcare data integration pipeline. All proprietary server hostnames, credentials, schema identifiers, and organization-specific names have been redacted and replaced with generic placeholders.

## 1. Project Objective & Context

An automated, two-step end-to-end ETL pipeline designed to integrate:

1. **Cloud Lab Requisitions (`Source A`):** Streams historical and daily clinical lab requisitions (`726K+` to `1.45M+` records) from a Cloud Databricks Lakehouse into an on-premises SQL Server warehouse.
2. **Respiratory PCR Snapshots (`Source B`):** Ingests daily rolling-snapshot CSV exports with UTF-8 BOM handling, atomic transaction commits, and post-commit timestamped archiving.

Both sources converge in a deduplicated **1:1 reporting view (`dbo.vw_Lab_Report`)** powering executive Power BI dashboards with zero row fan-out.

## 2. System Architecture

```mermaid
flowchart TD
    subgraph Cloud["Cloud Data Source (Source A)"]
        DBX["Databricks SQL Warehouse<br/>Lab Requisitions & Investigations"]
        OAUTH["OAuth 2.0<br/>Service Principal"]
    end

    subgraph FileDrop["External File Drop (Source B)"]
        CSV["Daily Respiratory CSV<br/>(Overnight File Drop)"]
        ARCH["Timestamped Archive Folder<br/>(_Archive_YYYYMMDD_HHMMSS_ffffff)"]
    end

    subgraph Engine["Python 3.12 ETL Engine"]
        S1["Step 1: src/etl_pipeline.py<br/>50K Chunked Streaming + ID Normalization"]
        S2["Step 2: src/respiratory_csv_etl.py<br/>Rolling Snapshot + Atomic Load + Archive"]
    end

    subgraph SQL["On-Premises SQL Server DW"]
        AGENT["SQL Server Agent<br/>(Daily Scheduled Job: 2-Step + Retry)"]
        STG1["dbo.Staging_Lab_Requisitions"]
        STG2["dbo.Staging_Respiratory_Lab"]
        VIEW["dbo.vw_Lab_Report<br/>1:1 ROW_NUMBER() Deduplicated View"]
    end

    BI["Power BI Executive Dashboards<br/>(Post-ETL Scheduled Refresh)"]

    OAUTH -->|Bearer Token| S1
    DBX -->|fetchmany 50K| S1
    CSV -->|csv.DictReader| S2
    AGENT -->|Step 1| S1
    AGENT -->|Step 2 on Success| S2
    S1 -->|fast_executemany| STG1
    S2 -->|Atomic Commit| STG2
    S2 -->|Post-Commit Move| ARCH
    STG1 --> VIEW
    STG2 --> VIEW
    VIEW --> BI
```

## 3. Key Engineering Highlights

* **Zero Hardcoded Secrets:** All Databricks OAuth 2.0 Service Principal credentials and SQL Server ODBC connection strings are loaded strictly from environment variables with fail-fast startup validation.
* **Memory-Bounded Streaming (`50K` Chunks):** `src/etl_pipeline.py` streams cloud warehouse rows using `cursor.fetchmany(50_000)` and loads SQL Server via `pyodbc` `fast_executemany = True`, preventing memory spikes on `1.45M+` row backfills.
* **Cross-Source ID Normalization:** Both scripts apply identical deterministic normalization (`strip`, `upper`, remove hyphens and spaces) to numeric National IDs and alphanumeric Passport IDs, eliminating silent join misses.
* **Atomic Load & Post-Commit Archiving:** `src/respiratory_csv_etl.py` strips UTF-8 BOM headers (`utf-8-sig`), validates all 25 expected CSV columns before loading, executes `TRUNCATE` + chunked `INSERT` inside one transaction (`autocommit=False`), and moves pending CSV files to the timestamped archive directory only after `sql_conn.commit()` succeeds.
* **Zero Row Fan-Out Reporting View:** `SQL/vw_lab_report.sql` deduplicates `dbo.Staging_Respiratory_Lab` using `ROW_NUMBER() OVER (PARTITION BY NationalID ORDER BY CompletionDate DESC, ReceivedDate DESC, CreationDate DESC)` before left-joining to `dbo.Staging_Lab_Requisitions`, preserving exact 1:1 grain for Power BI aggregations.

## 4. Sanitized Verification Metrics

| Validation Metric | Verified Result | Purpose |
| :--- | ---: | :--- |
| Lab Requisitions Staging (`dbo.Staging_Lab_Requisitions`) | 726,724 | Baseline cloud extraction row count |
| Respiratory PCR Staging (`dbo.Staging_Respiratory_Lab`) | 27,713 | Latest rolling-snapshot CSV load |
| Combined Reporting View (`dbo.vw_Lab_Report`) | 726,724 | Confirms exact 1:1 join with zero row fan-out |
| Matched Respiratory Records | 53,991 | Cross-source match rate after ID normalization |
| Unnormalized IDs Remaining | 0 | Confirms zero hyphens, spaces, or lowercase IDs |

## 5. Repository Structure

```text
Databricks-SQL-ETL-Pipeline/
├── .github/
│   └── workflows/
│       └── ci.yml                # Automated pytest CI on push/PR to main
├── SQL/
│   └── vw_lab_report.sql         # 1:1 ROW_NUMBER() deduplicated reporting view + QA check
├── src/
│   ├── etl_pipeline.py           # Step 1: Databricks OAuth2 -> SQL Server (50K chunks)
│   └── respiratory_csv_etl.py    # Step 2: Rolling CSV snapshot -> SQL Server + Archive
├── tests/
│   └── test_etl_helpers.py       # Unit tests for ID normalization, chunking, and archiving
├── .env.example                  # Environment variable template (no real secrets)
├── LICENSE                       # MIT License
├── README.md
└── requirements.txt              # Python runtime dependencies
```

## 6. Setup & Usage

### Prerequisites

* Python 3.12+
* Microsoft ODBC Driver 17 (or 18) for SQL Server
* Install dependencies: `pip install -r requirements.txt`

### Configuration

1. Copy `.env.example` to `.env` (never commit `.env` to version control).
2. Populate your Databricks Service Principal, SQL Server ODBC connection string, and local CSV drop/archive paths.
3. Deploy `SQL/vw_lab_report.sql` to your target SQL Server database.

### Execution

```bash
# Step 1: Stream Cloud Databricks lab requisitions (optional YYYY-MM-DD start date)
python src/etl_pipeline.py 2025-01-01

# Step 2: Load latest respiratory CSV snapshot and archive processed files
python src/respiratory_csv_etl.py

# Run unit tests
pytest -v
```
