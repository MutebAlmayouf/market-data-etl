from pathlib import Path

import pytest

from market_data_etl.store.migrate import (
    Migration,
    MigrationError,
    find_pending,
    load_migrations,
)


def write(directory: Path, name: str, sql: str = "CREATE TABLE IF NOT EXISTS t (x UInt8)") -> None:
    (directory / name).write_text(sql, encoding="utf-8")


def test_loads_sql_files_in_name_order(tmp_path: Path) -> None:
    write(tmp_path, "002_b.sql")
    write(tmp_path, "001_a.sql")
    write(tmp_path, "notes.txt", "not a migration")

    assert [m.filename for m in load_migrations(tmp_path)] == ["001_a.sql", "002_b.sql"]


def test_strips_trailing_semicolon(tmp_path: Path) -> None:
    write(tmp_path, "001_a.sql", "SELECT 1;\n")

    assert load_migrations(tmp_path)[0].sql == "SELECT 1"


def test_checksum_ignores_windows_line_endings(tmp_path: Path) -> None:
    (tmp_path / "001_a.sql").write_bytes(b"SELECT 1\r\nFROM t\r\n")
    windows = load_migrations(tmp_path)[0].checksum
    (tmp_path / "001_a.sql").write_bytes(b"SELECT 1\nFROM t\n")

    assert load_migrations(tmp_path)[0].checksum == windows


@pytest.mark.parametrize("name", ["1_a.sql", "001-a.sql", "001_A.sql", "001_.sql"])
def test_rejects_bad_file_names(tmp_path: Path, name: str) -> None:
    write(tmp_path, name)

    with pytest.raises(MigrationError, match="Bad migration file name"):
        load_migrations(tmp_path)


def test_rejects_duplicate_numbers(tmp_path: Path) -> None:
    write(tmp_path, "001_a.sql")
    write(tmp_path, "001_b.sql")

    with pytest.raises(MigrationError, match="share number 001"):
        load_migrations(tmp_path)


def make(filename: str, checksum: str = "abc") -> Migration:
    return Migration(filename=filename, sql="SELECT 1", checksum=checksum)


def test_pending_skips_applied_files() -> None:
    migrations = [make("001_a.sql"), make("002_b.sql"), make("003_c.sql")]

    pending = find_pending(migrations, applied={"001_a.sql": "abc"})

    assert [m.filename for m in pending] == ["002_b.sql", "003_c.sql"]


def test_edited_applied_file_stops_everything() -> None:
    with pytest.raises(MigrationError, match="edited after it was applied"):
        find_pending([make("001_a.sql", checksum="new")], applied={"001_a.sql": "old"})


def test_deleted_applied_file_stops_everything() -> None:
    with pytest.raises(MigrationError, match="file is gone"):
        find_pending([], applied={"001_a.sql": "abc"})


def test_packaged_migrations_are_valid() -> None:
    migrations = load_migrations()  # the real files in market_data_etl/sql/

    assert [m.filename for m in migrations][:3] == [
        "001_bars_daily.sql",
        "002_splits.sql",
        "003_etl_runs.sql",
    ]
