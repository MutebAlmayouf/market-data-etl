import hashlib
import zipfile
from datetime import UTC, date, datetime
from pathlib import Path

import httpx
import pytest

from market_data_etl.sources.binance.files import (
    BulkFile,
    BulkFileError,
    NotPublished,
    download,
    fetch_verified,
    plan_files,
    read_bars,
)

ROW_MS = "1767225600000,1.0,2.0,0.5,1.5,10.0,1767225659999,15.0,7,4.0,6.0,0"
ROW_US = "1767225660000000,1.5,2.5,1.0,2.0,20.0,1767225719999999,40.0,9,8.0,16.0,0"


def make_zip(path: Path, lines: list[str], member: str = "BTCUSDT-1m-2026-01.csv") -> bytes:
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr(member, "\n".join(lines) + "\n")
    return path.read_bytes()


# --- plan_files -------------------------------------------------------------------


def test_plan_uses_monthly_files_then_daily_files() -> None:
    files = plan_files("BTCUSDT", start=date(2026, 9, 15), today=date(2026, 12, 4))

    assert [(f.kind, f.period) for f in files] == [
        ("monthly", "2026-09"),
        ("monthly", "2026-10"),
        ("monthly", "2026-11"),
        ("daily", "2026-12-01"),
        ("daily", "2026-12-02"),
        ("daily", "2026-12-03"),  # today (the 4th) comes from REST
    ]


def test_plan_on_the_first_of_the_month_has_no_daily_files() -> None:
    files = plan_files("BTCUSDT", start=date(2026, 11, 1), today=date(2026, 12, 1))

    assert [(f.kind, f.period) for f in files] == [("monthly", "2026-11")]


def test_file_names_and_urls_follow_the_archive_layout() -> None:
    file = BulkFile("BTCUSDT", "monthly", "2017-08")

    assert file.name == "BTCUSDT-1m-2017-08.zip"
    assert file.url == (
        "https://data.binance.vision/data/spot/monthly/klines/BTCUSDT/1m/BTCUSDT-1m-2017-08.zip"
    )


# --- read_bars --------------------------------------------------------------------


def test_reads_millisecond_and_microsecond_rows_and_skips_header(tmp_path: Path) -> None:
    path = tmp_path / "f.zip"
    make_zip(path, ["open_time,open,high,low,close,volume,close_time", ROW_MS, ROW_US])

    rows = read_bars(path, "BTCUSDT")

    assert [row[1] for row in rows] == [
        datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
        datetime(2026, 1, 1, 0, 1, tzinfo=UTC),
    ]
    assert rows[1][2:] == (1.5, 2.5, 1.0, 2.0, 20.0, 40.0, 9, 8.0, 16.0)


def test_zip_with_unexpected_contents_is_rejected(tmp_path: Path) -> None:
    path = tmp_path / "f.zip"
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr("a.csv", ROW_MS)
        archive.writestr("../../evil.sh", "rm -rf /")

    with pytest.raises(BulkFileError, match="expected one CSV"):
        read_bars(path, "BTCUSDT")


# --- download and checksum --------------------------------------------------------


def archive_server(zip_bytes: bytes, checksum: str | None = None) -> httpx.Client:
    """A fake data.binance.vision serving one zip and its .CHECKSUM; 404 for anything else."""
    digest = checksum or hashlib.sha256(zip_bytes).hexdigest()
    hits: list[str] = []

    def respond(request: httpx.Request) -> httpx.Response:
        hits.append(request.url.path)
        if request.url.path.endswith("2026-01.zip"):
            return httpx.Response(200, content=zip_bytes)
        if request.url.path.endswith("2026-01.zip.CHECKSUM"):
            return httpx.Response(200, text=f"{digest}  BTCUSDT-1m-2026-01.zip\n")
        return httpx.Response(404)

    client = httpx.Client(transport=httpx.MockTransport(respond))
    client.hits = hits  # type: ignore[attr-defined]
    return client


def test_download_writes_file_and_reuses_it(tmp_path: Path) -> None:
    zip_bytes = make_zip(tmp_path / "source.zip", [ROW_MS])
    http = archive_server(zip_bytes)
    file = BulkFile("BTCUSDT", "monthly", "2026-01")

    first = download(http, file, tmp_path / "cache")
    second = download(http, file, tmp_path / "cache")

    assert first == second == tmp_path / "cache" / "BTCUSDT" / "BTCUSDT-1m-2026-01.zip"
    assert first.read_bytes() == zip_bytes
    assert http.hits.count("/data/spot/monthly/klines/BTCUSDT/1m/BTCUSDT-1m-2026-01.zip") == 1  # type: ignore[attr-defined]
    assert not list((tmp_path / "cache" / "BTCUSDT").glob("*.part"))


def test_missing_file_raises_not_published(tmp_path: Path) -> None:
    http = archive_server(b"")

    with pytest.raises(NotPublished):
        download(http, BulkFile("BTCUSDT", "monthly", "2016-01"), tmp_path)


def test_checksum_mismatch_is_rejected_and_file_removed(tmp_path: Path) -> None:
    zip_bytes = make_zip(tmp_path / "source.zip", [ROW_MS])
    http = archive_server(zip_bytes, checksum="0" * 64)
    file = BulkFile("BTCUSDT", "monthly", "2026-01")

    with pytest.raises(BulkFileError, match="checksum"):
        fetch_verified(http, file, tmp_path / "cache")
    assert not (tmp_path / "cache" / "BTCUSDT" / file.name).exists()


def test_verified_file_returns_path_and_checksum(tmp_path: Path) -> None:
    zip_bytes = make_zip(tmp_path / "source.zip", [ROW_MS])
    http = archive_server(zip_bytes)

    path, checksum = fetch_verified(http, BulkFile("BTCUSDT", "monthly", "2026-01"), tmp_path)

    assert checksum == hashlib.sha256(zip_bytes).hexdigest()
    assert path.exists()
