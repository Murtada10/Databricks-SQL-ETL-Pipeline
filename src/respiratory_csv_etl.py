"""
Step 2: Respiratory PCR Rolling-Snapshot CSV -> SQL Server ETL Pipeline.

Reads the newest matching daily CSV snapshot with UTF-8 BOM handling,
validates all required columns, normalizes National/Passport IDs, performs
an atomic TRUNCATE + chunked INSERT into dbo.Staging_Respiratory_Lab, and
archives pending files only after the SQL transaction commits.

All paths and connection strings are configured via environment variables
(see .env.example).
"""

from __future__ import annotations

import csv
import logging
import os
import shutil
import sys
from datetime import datetime
from pathlib import Path

import pyodbc

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger(__name__)

# ==========================================
# 1. Configuration (Environment Variables Only)
# ==========================================
SOURCE_DIR = Path(os.getenv("RESPIRATORY_SOURCE_DIR", "./data/incoming"))
ARCHIVE_DIR = Path(os.getenv("RESPIRATORY_ARCHIVE_DIR", "./data/archive"))
FILE_PATTERN = os.getenv("RESPIRATORY_FILE_PATTERN", "Respiratory_20*.csv")
CHUNK_SIZE = int(os.getenv("RESPIRATORY_CHUNK_SIZE", "10000"))
SQL_TARGET_TABLE = os.getenv(
    "RESPIRATORY_TARGET_TABLE",
    "dbo.Staging_Respiratory_Lab",
)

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

INSERT_SQL = f"""
    INSERT INTO {SQL_TARGET_TABLE} (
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


def require_env(var_name: str) -> str:
    """Return a required environment variable or fail fast."""
    value = os.getenv(var_name, "").strip()
    if not value:
        raise EnvironmentError(
            f"Missing required environment variable: {var_name}"
        )
    return value


def clean_str(value: str | None) -> str | None:
    if value is None:
        return None
    cleaned = value.strip()
    return cleaned if cleaned else None


def clean_national_id(value: str | None) -> str | None:
    """Normalize both numeric National IDs and alphanumeric Passport IDs."""
    cleaned = clean_str(value)
    if not cleaned:
        return None
    normalized = cleaned.upper().replace("-", "").replace(" ", "")
    return normalized if normalized else None


def clean_dt(value: str | None) -> datetime | None:
    cleaned = clean_str(value)
    if not cleaned:
        return None
    return datetime.strptime(cleaned, "%Y-%m-%d %H:%M:%S")


def archive_file(file_path: Path) -> Path:
    """Move a processed CSV snapshot into the timestamped archive directory."""
    ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
    dest = ARCHIVE_DIR / f"{file_path.stem}_Archive_{ts}{file_path.suffix}"
    shutil.move(str(file_path), str(dest))
    return dest


def run_respiratory_etl() -> None:
    """Load the latest rolling CSV snapshot atomically and archive all pending files."""
    sql_conn_str = require_env("SQL_SERVER_CONN_STR")

    if not SOURCE_DIR.exists():
        logger.warning("Source directory does not exist: %s", SOURCE_DIR)
        return

    files = sorted(
        (
            p
            for p in SOURCE_DIR.glob(FILE_PATTERN)
            if p.is_file() and p.parent == SOURCE_DIR
        ),
        key=lambda p: (p.stat().st_mtime, p.name),
    )
    if not files:
        logger.info(
            "No matching files (%s) found in %s. Nothing to load.",
            FILE_PATTERN,
            SOURCE_DIR,
        )
        return

    # Full rolling snapshot: load the newest file, archive all pending files after success
    latest_file = files[-1]
    logger.info(
        "Found %d file(s). Loading latest snapshot: %s",
        len(files),
        latest_file.name,
    )

    rows_buffer: list[tuple] = []
    total_inserted = 0

    with pyodbc.connect(sql_conn_str, autocommit=False) as sql_conn:
        sql_cursor = sql_conn.cursor()
        try:
            logger.info("Truncating %s...", SQL_TARGET_TABLE)
            sql_cursor.execute(f"TRUNCATE TABLE {SQL_TARGET_TABLE};")
            sql_cursor.fast_executemany = True

            # utf-8-sig automatically strips the UTF-8 BOM from "Sample ID"
            with latest_file.open("r", encoding="utf-8-sig", newline="") as f:
                reader = csv.DictReader(f)
                missing_cols = [
                    c for c in CSV_COLUMNS if c not in (reader.fieldnames or [])
                ]
                if missing_cols:
                    raise ValueError(
                        f"CSV schema mismatch. Missing columns: {missing_cols}"
                    )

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
                        logger.info("Inserted %s rows...", f"{total_inserted:,}")

                if rows_buffer:
                    sql_cursor.executemany(INSERT_SQL, rows_buffer)
                    total_inserted += len(rows_buffer)

            sql_conn.commit()
            logger.info(
                "Committed %s rows from %s.",
                f"{total_inserted:,}",
                latest_file.name,
            )

        except Exception:
            sql_conn.rollback()
            logger.exception("Error during Respiratory CSV ETL; transaction rolled back.")
            sys.exit(1)

    # Archive ONLY after SQL commit succeeds
    for f_path in files:
        archived_to = archive_file(f_path)
        logger.info("Archived: %s -> %s", f_path.name, archived_to)


if __name__ == "__main__":
    run_respiratory_etl()
