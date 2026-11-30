"""Respiratory Lab CSV Rolling-Snapshot ETL & Post-Commit Archiver (Source B)."""

import csv
import logging
import os
import shutil
import sys
from datetime import datetime
from pathlib import Path
from typing import Optional

import pyodbc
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

SOURCE_DIR = Path(os.getenv("RESPIRATORY_SOURCE_DIR", "./data/incoming/respiratory"))
ARCHIVE_DIR = Path(os.getenv("RESPIRATORY_ARCHIVE_DIR", "./data/archive/respiratory"))
FILE_PATTERN = os.getenv("RESPIRATORY_FILE_PATTERN", "Respiratory_20*.csv")
CHUNK_SIZE = int(os.getenv("RESPIRATORY_CHUNK_SIZE", "10000"))

SQL_SERVER_DRIVER = os.getenv("SQL_SERVER_DRIVER", "ODBC Driver 17 for SQL Server")
SQL_SERVER_HOST = os.getenv("SQL_SERVER_HOST")
SQL_SERVER_DB = os.getenv("SQL_SERVER_DB")
SQL_SERVER_USER = os.getenv("SQL_SERVER_USER")
SQL_SERVER_PASSWORD = os.getenv("SQL_SERVER_PASSWORD")

CSV_COLUMNS = [
    "Sample ID",
    "Status",
    "Hospital Name",
    "Hospital NHIC",
    "City",
    "Region",
    "National ID",
    "Creation Date",
    "Received Date",
    "Completion Date",
    "Influenza A - PCR",
    "Influenza B - PCR",
    "Respiratory Syncytial Virus (RSV) - PCR",
    "SARS-CoV-2 - PCR",
    "MERS-CoV - PCR",
    "Parainfluenza Virus - PCR",
    "Adenovirus - PCR",
    "Rhinovirus - PCR",
    "Human Metapneumovirus - PCR",
    "Influenza A H1N1 - PCR",
    "Influenza A H1N1 pdm09 - PCR",
    "Influenza A H1N1 Seasonal - PCR",
    "Influenza A H3N2 - PCR",
    "Influenza B Victoria - PCR",
    "Influenza B Yamagata - PCR",
]

INSERT_SQL = """
    INSERT INTO dbo.Staging_Respiratory_Lab (
        SampleID, Status, HospitalName, HospitalNHIC, City, Region,
        NationalID, CreationDate, ReceivedDate, CompletionDate,
        InfluenzaA_PCR, InfluenzaB_PCR, RSV_PCR, SARS_CoV2_PCR, MERS_CoV_PCR,
        Parainfluenza_PCR, Adenovirus_PCR, Rhinovirus_PCR, HMPV_PCR,
        InfluenzaA_H1N1_PCR, InfluenzaA_H1N1pdm09_PCR, InfluenzaA_H1N1Seas_PCR,
        InfluenzaA_H3N2_PCR, InfluenzaB_Victoria_PCR, InfluenzaB_Yamagata_PCR,
        SourceFileName
    )
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""


def validate_env() -> None:
    """Ensure SQL Server environment variables are present."""
    required_vars = [
        "SQL_SERVER_HOST",
        "SQL_SERVER_DB",
        "SQL_SERVER_USER",
        "SQL_SERVER_PASSWORD",
    ]
    missing = [var for var in required_vars if not os.getenv(var)]
    if missing:
        raise EnvironmentError(f"Missing required environment variables: {', '.join(missing)}")


def build_sql_conn_str() -> str:
    """Build SQL Server ODBC connection string from environment variables."""
    return (
        f"DRIVER={{{SQL_SERVER_DRIVER}}};"
        f"SERVER={SQL_SERVER_HOST};"
        f"DATABASE={SQL_SERVER_DB};"
        f"UID={SQL_SERVER_USER};"
        f"PWD={SQL_SERVER_PASSWORD};"
    )


def clean_str(value: Optional[str]) -> Optional[str]:
    if value is None:
        return None
    cleaned = value.strip()
    return cleaned if cleaned else None


def clean_national_id(value: Optional[str]) -> Optional[str]:
    """Normalize both numeric National IDs and alphanumeric Passport IDs."""
    cleaned = clean_str(value)
    if not cleaned:
        return None
    normalized = cleaned.upper().replace("-", "").replace(" ", "")
    return normalized if normalized else None


def clean_dt(value: Optional[str]) -> Optional[datetime]:
    cleaned = clean_str(value)
    if not cleaned:
        return None
    return datetime.strptime(cleaned, "%Y-%m-%d %H:%M:%S")


def archive_file(file_path: Path) -> Path:
    """Move a processed file to the archive folder with a collision-safe timestamp."""
    ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
    dest = ARCHIVE_DIR / f"{file_path.stem}_Archive_{ts}{file_path.suffix}"
    shutil.move(str(file_path), str(dest))
    return dest


def run_respiratory_etl() -> None:
    """Load the latest rolling-snapshot CSV atomically, then archive pending files."""
    validate_env()

    if not SOURCE_DIR.exists():
        logger.warning("Source directory does not exist: %s", SOURCE_DIR)
        return

    files = sorted(
        (
            p for p in SOURCE_DIR.glob(FILE_PATTERN)
            if p.is_file() and p.parent == SOURCE_DIR
        ),
        key=lambda p: (p.stat().st_mtime, p.name),
    )
    if not files:
        logger.info("No matching files (%s) found in %s. Nothing to load.", FILE_PATTERN, SOURCE_DIR)
        return

    latest_file = files[-1]
    logger.info("Found %d file(s). Loading latest snapshot: %s", len(files), latest_file.name)

    rows_buffer = []
    total_inserted = 0

    with pyodbc.connect(build_sql_conn_str(), autocommit=False) as sql_conn:
        sql_cursor = sql_conn.cursor()
        try:
            logger.info("Truncating dbo.Staging_Respiratory_Lab...")
            sql_cursor.execute("TRUNCATE TABLE dbo.Staging_Respiratory_Lab;")
            sql_cursor.fast_executemany = True

            # utf-8-sig automatically strips UTF-8 BOM from the first column header
            with latest_file.open("r", encoding="utf-8-sig", newline="") as f:
                reader = csv.DictReader(f)
                missing_cols = [c for c in CSV_COLUMNS if c not in (reader.fieldnames or [])]
                if missing_cols:
                    raise ValueError(f"CSV schema mismatch. Missing columns: {missing_cols}")

                for row in reader:
                    record = (
                        clean_str(row["Sample ID"]),
                        clean_str(row["Status"]),
                        clean_str(row["Hospital Name"]),
                        clean_str(row["Hospital NHIC"]),
                        clean_str(row["City"]),
                        clean_str(row["Region"]),
                        clean_national_id(row["National ID"]),
                        clean_dt(row["Creation Date"]),
                        clean_dt(row["Received Date"]),
                        clean_dt(row["Completion Date"]),
                        clean_str(row["Influenza A - PCR"]),
                        clean_str(row["Influenza B - PCR"]),
                        clean_str(row["Respiratory Syncytial Virus (RSV) - PCR"]),
                        clean_str(row["SARS-CoV-2 - PCR"]),
                        clean_str(row["MERS-CoV - PCR"]),
                        clean_str(row["Parainfluenza Virus - PCR"]),
                        clean_str(row["Adenovirus - PCR"]),
                        clean_str(row["Rhinovirus - PCR"]),
                        clean_str(row["Human Metapneumovirus - PCR"]),
                        clean_str(row["Influenza A H1N1 - PCR"]),
                        clean_str(row["Influenza A H1N1 pdm09 - PCR"]),
                        clean_str(row["Influenza A H1N1 Seasonal - PCR"]),
                        clean_str(row["Influenza A H3N2 - PCR"]),
                        clean_str(row["Influenza B Victoria - PCR"]),
                        clean_str(row["Influenza B Yamagata - PCR"]),
                        latest_file.name,
                    )
                    rows_buffer.append(record)

                    if len(rows_buffer) >= CHUNK_SIZE:
                        sql_cursor.executemany(INSERT_SQL, rows_buffer)
                        total_inserted += len(rows_buffer)
                        rows_buffer.clear()
                        logger.info("Inserted %s respiratory rows...", f"{total_inserted:,}")

                if rows_buffer:
                    sql_cursor.executemany(INSERT_SQL, rows_buffer)
                    total_inserted += len(rows_buffer)

            sql_conn.commit()
            logger.info("Committed %s rows from %s.", f"{total_inserted:,}", latest_file.name)

        except Exception:
            sql_conn.rollback()
            logger.exception("Error during Respiratory CSV ETL. Transaction rolled back.")
            sys.exit(1)

    # Archive pending files ONLY after SQL commit succeeds
    for f_path in files:
        archived_to = archive_file(f_path)
        logger.info("Archived %s -> %s", f_path.name, archived_to)


if __name__ == "__main__":
    run_respiratory_etl()
