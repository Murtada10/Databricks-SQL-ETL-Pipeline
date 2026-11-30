"""Cloud Databricks to SQL Server ETL Pipeline (Source A: Lab Requisitions)."""

import logging
import os
import sys
from datetime import datetime
from typing import List, Optional, Tuple

import pyodbc
import requests
from databricks import sql
from dotenv import load_dotenv

# ==========================================
# Logging & Configuration
# ==========================================
load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger(__name__)

DATABRICKS_SERVER = os.getenv("DATABRICKS_SERVER")
DATABRICKS_HTTP_PATH = os.getenv("DATABRICKS_HTTP_PATH")
DATABRICKS_CLIENT_ID = os.getenv("DATABRICKS_CLIENT_ID")
DATABRICKS_CLIENT_SECRET = os.getenv("DATABRICKS_CLIENT_SECRET")

SQL_SERVER_DRIVER = os.getenv("SQL_SERVER_DRIVER", "ODBC Driver 17 for SQL Server")
SQL_SERVER_HOST = os.getenv("SQL_SERVER_HOST")
SQL_SERVER_DB = os.getenv("SQL_SERVER_DB")
SQL_SERVER_USER = os.getenv("SQL_SERVER_USER")
SQL_SERVER_PASSWORD = os.getenv("SQL_SERVER_PASSWORD")

CHUNK_SIZE = int(os.getenv("ETL_CHUNK_SIZE", "50000"))
DEFAULT_START_DATE = os.getenv("ETL_DEFAULT_START_DATE", "2025-01-01")


def validate_env() -> None:
    """Ensure all required environment variables are present before execution."""
    required_vars = [
        "DATABRICKS_SERVER",
        "DATABRICKS_HTTP_PATH",
        "DATABRICKS_CLIENT_ID",
        "DATABRICKS_CLIENT_SECRET",
        "SQL_SERVER_HOST",
        "SQL_SERVER_DB",
        "SQL_SERVER_USER",
        "SQL_SERVER_PASSWORD",
    ]
    missing = [var for var in required_vars if not os.getenv(var)]
    if missing:
        raise EnvironmentError(f"Missing required environment variables: {', '.join(missing)}")


def get_start_date() -> str:
    """Validate CLI date input to prevent malformed queries or SQL injection."""
    target_date = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_START_DATE
    try:
        datetime.strptime(target_date, "%Y-%m-%d")
    except ValueError as exc:
        raise ValueError(f"Invalid date format '{target_date}'. Expected YYYY-MM-DD.") from exc
    return target_date


def clean_national_id(val: Optional[object]) -> Optional[str]:
    """Normalize both numeric National IDs and alphanumeric Passport IDs."""
    if val is None:
        return None
    cleaned = str(val).strip().upper().replace("-", "").replace(" ", "")
    return cleaned if cleaned else None


def get_databricks_oauth_token() -> str:
    """Obtain an OAuth 2.0 bearer token via Service Principal client credentials."""
    token_url = f"https://{DATABRICKS_SERVER}/oidc/v1/token"
    response = requests.post(
        token_url,
        auth=(DATABRICKS_CLIENT_ID, DATABRICKS_CLIENT_SECRET),
        data={"grant_type": "client_credentials", "scope": "all-apis"},
        timeout=30,
    )
    response.raise_for_status()
    token = response.json().get("access_token")
    if not token:
        raise RuntimeError("Databricks OAuth response did not include an access_token.")
    return token


def build_sql_conn_str() -> str:
    """Build SQL Server ODBC connection string from environment variables."""
    return (
        f"DRIVER={{{SQL_SERVER_DRIVER}}};"
        f"SERVER={SQL_SERVER_HOST};"
        f"DATABASE={SQL_SERVER_DB};"
        f"UID={SQL_SERVER_USER};"
        f"PWD={SQL_SERVER_PASSWORD};"
    )


def build_source_query(start_date: str) -> str:
    """Construct type-safe Databricks extraction query with sanitized identifiers."""
    return f"""
        SELECT
            lab.CandidateID AS CandidateNID,
            lab.InvestigationID,
            inv.INVESTIGATIONCODE AS InvestigationCode,
            lab.CREATEDDATE AS InvestigationDate,
            lab.REQUISITIONCODE AS RequisitionCode,
            lab.PHYSICIANREQUESTDATE AS PhysicianRequestDate,
            lab.REQUISITIONSPECIMENID AS Sample_ID_Source,
            lab.TESTSTATUS AS TestStatus,
            lab.TestName,
            lab.Disease
        FROM <catalog>.<schema>.lab_requisitions lab
        LEFT JOIN <catalog>.<schema>.investigations inv
            ON TRIM(CAST(lab.InvestigationID AS STRING)) = TRIM(CAST(inv.InvestigationID AS STRING))
        WHERE lab.CREATEDDATE >= '{start_date}'
          AND lab.REQUISITIONSPECIMENID IS NOT NULL
    """


def run_etl_pipeline() -> None:
    """Execute end-to-end chunked streaming ETL from Databricks to SQL Server."""
    validate_env()
    start_date = get_start_date()
    logger.info("Starting Databricks-to-SQL ETL Pipeline (start_date=%s)...", start_date)

    insert_query = """
        INSERT INTO dbo.Staging_Lab_Requisitions (
            CandidateNID,
            InvestigationID,
            InvestigationCode,
            InvestigationDate,
            RequisitionCode,
            PhysicianRequestDate,
            Sample_ID_Source,
            TestStatus,
            TestName,
            Disease
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """

    try:
        logger.info("Authenticating with Databricks via OAuth 2.0 Service Principal...")
        access_token = get_databricks_oauth_token()

        logger.info("Connecting to Databricks SQL Warehouse and streaming source dataset...")
        with sql.connect(
            server_hostname=DATABRICKS_SERVER,
            http_path=DATABRICKS_HTTP_PATH,
            access_token=access_token,
        ) as db_conn:
            db_cursor = db_conn.cursor()
            db_cursor.execute(build_source_query(start_date))

            with pyodbc.connect(build_sql_conn_str(), autocommit=False) as sql_conn:
                sql_cursor = sql_conn.cursor()

                logger.info("Truncating target staging table dbo.Staging_Lab_Requisitions...")
                sql_cursor.execute("TRUNCATE TABLE dbo.Staging_Lab_Requisitions;")
                sql_cursor.fast_executemany = True

                total_inserted = 0
                while True:
                    rows = db_cursor.fetchmany(CHUNK_SIZE)
                    if not rows:
                        break

                    chunk_data: List[Tuple] = [
                        (
                            clean_national_id(row[0]),
                            row[1],
                            str(row[2]).strip() if row[2] is not None else None,
                            row[3],
                            str(row[4]).strip() if row[4] is not None else None,
                            row[5],
                            str(row[6]).strip() if row[6] is not None else None,
                            str(row[7]).strip() if row[7] is not None else None,
                            str(row[8]).strip() if row[8] is not None else None,
                            str(row[9]).strip() if row[9] is not None else None,
                        )
                        for row in rows
                    ]

                    sql_cursor.executemany(insert_query, chunk_data)
                    sql_conn.commit()
                    total_inserted += len(chunk_data)
                    logger.info("Streamed and loaded %s records...", f"{total_inserted:,}")

        logger.info("ETL completed successfully. Total records loaded: %s", f"{total_inserted:,}")

    except Exception:
        logger.exception("Databricks ETL pipeline failed during execution.")
        sys.exit(1)


if __name__ == "__main__":
    run_etl_pipeline()
