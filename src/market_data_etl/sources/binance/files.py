"""Bulk 1-minute kline files from data.binance.vision (Binance's official public archive).

Monthly zips exist for every finished month (published a few days after it ends);
daily zips exist up to yesterday. Each zip holds one CSV and has a `.CHECKSUM` file
with its SHA-256 next to it.

Downloaded zips are untrusted input: they are checksum-verified, size-checked, and read
in memory. Nothing inside them is ever extracted to disk or executed.
"""

import csv
import hashlib
import io
import zipfile
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Literal

import httpx

from market_data_etl.sources.binance.parsing import BarRow, csv_row_to_row

BULK_BASE_URL = "https://data.binance.vision/data/spot"
MAX_CSV_BYTES = 100 * 1024 * 1024  # a month of 1m bars is ~5 MB; anything huge is wrong

type Kind = Literal["monthly", "daily"]


class NotPublished(Exception):
    """The archive has no such file (symbol not listed yet, or not published yet)."""


class BulkFileError(Exception):
    """A downloaded file is not what it should be (checksum, layout, size)."""


@dataclass(frozen=True)
class BulkFile:
    symbol: str
    kind: Kind
    period: str  # "2017-08" for monthly, "2026-12-05" for daily

    @property
    def name(self) -> str:
        return f"{self.symbol}-1m-{self.period}.zip"

    @property
    def url(self) -> str:
        return f"{BULK_BASE_URL}/{self.kind}/klines/{self.symbol}/1m/{self.name}"


def month_start(day: date) -> date:
    return day.replace(day=1)


def next_month(first_of_month: date) -> date:
    return (first_of_month + timedelta(days=32)).replace(day=1)


def daily_files(symbol: str, first: date, until: date) -> list[BulkFile]:
    """One daily file per day from `first` up to, not including, `until`."""
    days = (until - first).days
    return [
        BulkFile(symbol, "daily", (first + timedelta(days=offset)).isoformat())
        for offset in range(max(days, 0))
    ]


def plan_files(symbol: str, start: date, today: date) -> list[BulkFile]:
    """Files covering `start` up to yesterday: monthly for finished months, daily after.

    Today is never included: its bars come from REST.
    """
    files: list[BulkFile] = []
    month = month_start(start)
    this_month = month_start(today)
    while month < this_month:
        files.append(BulkFile(symbol, "monthly", month.strftime("%Y-%m")))
        month = next_month(month)
    files.extend(daily_files(symbol, max(this_month, start), today))
    return files


def download(http: httpx.Client, file: BulkFile, directory: Path) -> Path:
    """Download a file to directory/<symbol>/<name> unless it is already there.

    Written to a .part file first and renamed when complete, so a crash never
    leaves a half-written zip under the real name.
    """
    target = directory / file.symbol / file.name
    if target.exists():
        return target
    response = http.get(file.url)
    if response.status_code == 404:
        raise NotPublished(file.name)
    response.raise_for_status()
    target.parent.mkdir(parents=True, exist_ok=True)
    partial = target.with_name(target.name + ".part")
    partial.write_bytes(response.content)
    partial.replace(target)  # atomic on the same disk
    return target


def published_checksum(http: httpx.Client, file: BulkFile) -> str:
    """The SHA-256 Binance publishes for a file ("<hex>  <name>")."""
    response = http.get(file.url + ".CHECKSUM")
    if response.status_code == 404:
        raise NotPublished(file.name + ".CHECKSUM")
    response.raise_for_status()
    return response.text.split()[0].lower()


def sha256_of(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read_bars(path: Path, symbol: str) -> list[BarRow]:
    """Parse the single CSV inside a kline zip, in memory."""
    with zipfile.ZipFile(path) as archive:
        members = archive.infolist()
        if len(members) != 1 or not members[0].filename.endswith(".csv"):
            names = [member.filename for member in members]
            raise BulkFileError(f"{path.name}: expected one CSV, found {names}")
        member = members[0]
        if member.file_size > MAX_CSV_BYTES:
            raise BulkFileError(f"{path.name}: CSV is {member.file_size} bytes, too large")
        with archive.open(member) as raw:
            text = io.TextIOWrapper(raw, encoding="utf-8", newline="")
            rows = [csv_row_to_row(symbol, fields) for fields in csv.reader(text)]
    return [row for row in rows if row is not None]


def fetch_verified(http: httpx.Client, file: BulkFile, directory: Path) -> tuple[Path, str]:
    """Download (or reuse) a file and check it against Binance's checksum.

    A cached file that fails the check is deleted and downloaded once more.
    Returns (path, checksum).
    """
    expected = published_checksum(http, file)
    path = download(http, file, directory)
    if sha256_of(path) != expected:
        path.unlink()
        path = download(http, file, directory)
        if sha256_of(path) != expected:
            path.unlink()
            raise BulkFileError(f"{file.name}: checksum does not match the published one")
    return path, expected
