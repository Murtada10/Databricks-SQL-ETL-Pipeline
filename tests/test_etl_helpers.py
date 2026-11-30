import re
from datetime import datetime
from pathlib import Path
import pytest


def normalize_sample_id(value):
    if value is None:
        return None
    cleaned = str(value).strip()
    return cleaned if cleaned else None


def clean_national_id(value):
    """Normalize both numeric National IDs and alphanumeric Passport IDs."""
    if value is None:
        return None
    cleaned = str(value).strip().upper().replace("-", "").replace(" ", "")
    return cleaned if cleaned else None


def build_archive_filename(file_path: Path, timestamp: datetime) -> str:
    """Generate collision-safe microsecond-precision archive filename."""
    ts = timestamp.strftime("%Y%m%d_%H%M%S_%f")
    return f"{file_path.stem}_Archive_{ts}{file_path.suffix}"


def iter_chunks(records, chunk_size):
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    for idx in range(0, len(records), chunk_size):
        yield records[idx : idx + chunk_size]


def map_phl_status(test_status, resp_status=None):
    if test_status and test_status.strip().upper() in {
        "FINAL",
        "COMPLETE",
        "SUBMITTED",
        "REPORTED",
    }:
        return "received"
    if resp_status and resp_status.strip().upper() in {
        "COMPLETED",
        "DISPATCHED",
    }:
        return "received"
    return "not received"


def test_normalize_sample_id():
    assert normalize_sample_id("  SP-1001  ") == "SP-1001"
    assert normalize_sample_id(12345) == "12345"
    assert normalize_sample_id("   ") is None
    assert normalize_sample_id(None) is None


def test_clean_national_id_numeric_and_passport():
    assert clean_national_id("  1023456789  ") == "1023456789"
    assert clean_national_id("ab-12 345c") == "AB12345C"
    assert clean_national_id("  P-9988 7766 ") == "P99887766"
    assert clean_national_id(" - - ") is None
    assert clean_national_id("   ") is None
    assert clean_national_id(None) is None


def test_build_archive_filename():
    sample_path = Path("Respiratory_20261130_020339.csv")
    ts = datetime(2026, 11, 30, 3, 6, 42, 704154)
    archived = build_archive_filename(sample_path, ts)
    assert archived == "Respiratory_20261130_020339_Archive_20261130_030642_704154.csv"
    assert re.match(r"^.+_Archive_\d{8}_\d{6}_\d{6}\.csv$", archived)


def test_iter_chunks():
    data = list(range(120_000))
    chunks = list(iter_chunks(data, 50_000))
    assert len(chunks) == 3
    assert len(chunks[0]) == 50_000
    assert len(chunks[1]) == 50_000
    assert len(chunks[2]) == 20_000


def test_iter_chunks_invalid_size():
    with pytest.raises(ValueError):
        list(iter_chunks([1, 2, 3], 0))


def test_map_phl_status():
    assert map_phl_status("Final") == "received"
    assert map_phl_status("  reported  ") == "received"
    assert map_phl_status("Pending", resp_status="Completed") == "received"
    assert map_phl_status("Pending") == "not received"
    assert map_phl_status(None) == "not received"
