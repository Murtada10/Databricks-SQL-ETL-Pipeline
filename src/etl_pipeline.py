"""
Step 1: Cloud Databricks SQL Warehouse -> On-Premises SQL Server ETL Pipeline.

Streams clinical lab requisitions in 50,000-row chunks using OAuth 2.0
Service Principal authentication, normalizes National/Passport IDs, and
performs an atomic bulk load via pyodbc fast_executemany.

All connection parameters and secrets are loaded strictly from environment
variables (see .env.example).
"""

from __future__ import annotations

import logging
import os
import sys
from datetime import datetime
from typing import Any

import pyodbc
import requests
from databricks import sql as databricks_sql

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger(__name__)

# ==========================================
# 1. Configuration (Environment Variables Only)
# ==========================================
CHUNK_SIZE = int(os.getenv("ETL_CHUNK_SIZE", "50000"))
DEFAULT_START_DATE = os.getenv("ETL_DEFAULT_START_DATE", "2025-01-01")
DATABRICKS_SOURCE_TABLE = os.getenv(
    "DATABRICKS_SOURCE_TABLE",
    "catalog.schema.lab_requisitions",
)
SQL_TARGET_TABLE = os.getenv(
    "SQL_TARGET_TABLE",
    "dbo.Staging_Lab_Requisitions",
)

EXTRACT_QUERY_TEMPLATE = f"""
SELECT
    requisition_id,
    sample_id,
    status,
    facility_name,
    facility_code,
    city,
    region,
    national_id,
    creation_date,
    received_date,
    completion_date,
    test_name,
    test_result
FROM {DATABRICKS_SOURCE_TABLE}
WHERE creation_date >= %(start_date)s
"""

INSERT_SQL = f"""
INSERT INTO {SQL_TARGET_TABLE} (
    RequisitionID,
    SampleID,
    Status,
    FacilityName,
    FacilityCode,
    City,
    Region,
    NationalID,
    CreationDate,
    ReceivedDate,
    CompletionDate,
    TestName,
    TestResult
)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""


def require_env(var_name: str) -> str:
    """Return a required environment variable or fail fast."""
    value = os.getenv(var_name, "").strip()
    if not value:
        raise EnvironmentError(
            f"Missing required environment variable: {var_name}"
        )
    return value


def validate_iso_date(date_str: str) -> str:
    """Validate YYYY-MM-DD input date to prevent malformed filters."""
    datetime.strptime(date_str, "%Y-%m-%d")
    return date_str


def clean_str(value: Any) -> str | None:
    """Trim whitespace and convert blank strings to None."""
    if value is None:
        return None
    cleaned = str(value).strip()
    return cleaned if cleaned else None


def clean_national_id(value: Any) -> str | None:
    """Normalize both numeric National IDs and alphanumeric Passport IDs."""
    cleaned = clean_str(value)
    if not cleaned:
        return None
    normalized = cleaned.upper().replace("-", "").replace(" ", "")
    return normalized if normalized else None


def get_databricks_oauth_token(
    server_hostname: str,
    client_id: str,
    client_secret: str,
) -> str:
    """Request an OAuth 2.0 M2M Bearer token for Databricks SQL Warehouse."""
    token_url = f"https://{server_hostname}/oidc/v1/token"
    response = requests.post(
        token_url,
        auth=(client_id, client_secret),
        data={
            "grant_type": "client_credentials",
            "scope": "all-apis",
        },
        timeout=30,
    )
    response.raise_for_status()
    payload = response.json()
    access_token = payload.get("access_token")
    if not access_token:
        raise RuntimeError("Databricks OAuth response did not include access_token.")
    return access_token


def transform_row(row: Any) -> tuple[Any, ...]:
    """Map and normalize a single Databricks source row for SQL Server."""
    return (
        clean_str(row[0]),
        clean_str(row[1]),
        clean_str(row[2]),
        clean_str(row[3]),
        clean_str(row[4]),
        clean_str(row[5]),
        clean_str(row[6]),
        clean_national_id(row[7]),
        row[8],
        row[9],
        row[10],
        clean_str(row[11]),
        clean_str(row[12]),
    )


def run_etl_pipeline(start_date: str) -> None:
    """Stream records from Databricks and atomically load into SQL Server."""
    server_hostname = require_env("DATABRICKS_SERVER_HOSTNAME")
    http_path = require_env("DATABRICKS_HTTP_PATH")
    client_id = require_env("DATABRICKS_CLIENT_ID")
    client_secret = require_env("DATABRICKS_CLIENT_SECRET")
    sql_conn_str = require_env("SQL_SERVER_CONN_STR")

    logger.info("Starting Databricks -> SQL Server ETL (start_date=%s)", start_date)
    access_token = get_databricks_oauth_token(
        server_hostname=server_hostname,
        client_id=client_id,
        client_secret=client_secret,
    )

    total_inserted = 0

    with databricks_sql.connect(
        server_hostname=server_hostname,
        http_path=http_path,
        access_token=access_token,
    ) as dbx_conn, dbx_conn.cursor() as dbx_cursor:
        logger.info("Executing parameterized Databricks extraction query...")
        dbx_cursor.execute(EXTRACT_QUERY_TEMPLATE, {"start_date": start_date})

        with pyodbc.connect(sql_conn_str, autocommit=False) as sql_conn:
            sql_cursor = sql_conn.cursor()
            try:
                logger.info("Truncating %s...", SQL_TARGET_TABLE)
                sql_cursor.execute(f"TRUNCATE TABLE {SQL_TARGET_TABLE};")
                sql_cursor.fast_executemany = True

                while True:
                    batch = dbx_cursor.fetchmany(CHUNK_SIZE)
                    if not batch:
                        break

                    transformed = [transform_row(row) for row in batch]
                    sql_cursor.executemany(INSERT_SQL, transformed)
                    total_inserted += len(transformed)
                    logger.info("Loaded %s rows...", f"{total_inserted:,}")

                sql_conn.commit()
                logger.info(
                    "Committed %s rows into %s.",
                    f"{total_inserted:,}",
                    SQL_TARGET_TABLE,
                )
            except Exception:
                sql_conn.rollback()
                logger.exception("SQL Server load failed; transaction rolled back.")
                raise


def main() -> None:
    raw_start_date = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_START_DATE
    try:
        start_date = validate_iso_date(raw_start_date)
        run_etl_pipeline(start_date)
    except Exception as exc:
        logger.error("ETL pipeline failed: %s", exc)
        sys.exit(1)


if __name__ == "__main__":
    main()
