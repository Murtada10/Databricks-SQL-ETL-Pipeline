# Cloud Databricks & Respiratory CSV to SQL Server ETL Pipeline

> **Enterprise Confidentiality Notice (NDA):** This repository presents the reference architecture and a fully sanitized implementation of a production healthcare data integration pipeline. All proprietary server hostnames, credentials, schema identifiers, and organization-specific names have been redacted and replaced with generic placeholders.

---

## 1. Project Objective & Context

An automated, two-step end-to-end ETL pipeline designed to integrate:
1. **Cloud Lab Requisitions (`Source A`):** Streams historical and daily clinical lab requisitions (`726K+` to `1.45M+` records) from a Cloud Databricks Lakehouse into an on-premises SQL Server warehouse.
2. **Respiratory PCR Snapshots (`Source B`):** Ingests daily rolling-snapshot CSV exports with UTF-8 BOM handling, atomic transaction commits, and post-commit timestamped archiving.

Both sources converge in a deduplicated **1:1 reporting view (`dbo.vw_Lab_Report`)** powering executive Power BI dashboards with zero row fan-out.

---

## 2. System Architecture

```mermaid
flowchart TD
    subgraph Cloud["Cloud Data Source (Source A)"]
        DBX["Databricks SQL Warehouse<br/>Lab Requisitions & Investigations"]
        OAUTH["OAuth 2.0<br/>Service Principal"]
    end

    subgraph FileDrop["External File Drop (Source B)"]
        CSV["Daily Respiratory CSV<br/>(02:00 AM Arrival)"]
        ARCH["Timestamped Archive Folder<br/>(_Archive_YYYYMMDD_HHMMSS_ffffff)"]
    end

    subgraph Engine["Python 3.12 ETL Engine"]
        S1["Step 1: src/etl_pipeline.py<br/>50K Chunked Streaming + ID Normalization"]
        S2["Step 2: src/respiratory_csv_etl.py<br/>Rolling Snapshot + Atomic Load + Archive"]
    end

    subgraph SQL["On-Premises SQL Server DW"]
        AGENT["SQL Server Agent<br/>Daily 03:00 AM (2-Step + Retry)"]
        STG1["dbo.Staging_Lab_Requisitions"]
        STG2["dbo.Staging_Respiratory_Lab"]
        VIEW["dbo.vw_Lab_Report<br/>1:1 ROW_NUMBER() Deduplicated View"]
    end

    BI["Power BI Executive Dashboards<br/>(Scheduled Refresh > 03:30 AM)"]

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
