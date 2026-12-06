import hashlib
import io
import zipfile
from datetime import date
from pathlib import Path

import httpx
import pytest
from clickhouse_connect.driver.client import Client

from market_data_etl.pipelines.crypto_backfill import load_bulk_files
from market_data_etl.store.migrate import apply_migrations

pytestmark = pytest.mark.integration

FIRST_MINUTE_MS = 1_767_225_600_000  # 2026-01-01 00:00 UTC
MINUTES = 5


def january_zip() -> bytes:
    """A tiny BTCUSDT January file: five 1-minute rows."""
    opens = [FIRST_MINUTE_MS + i * 60_000 for i in range(MINUTES)]
    lines = [f"{ms},1,2,0.5,1.5,10,{ms + 59_999},15,7,4,6,0" for ms in opens]
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("BTCUSDT-1m-2026-01.csv", "\n".join(lines) + "\n")
    return buffer.getvalue()


def archive_server(zip_bytes: bytes) -> httpx.Client:
    digest = hashlib.sha256(zip_bytes).hexdigest()

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith(".zip"):
            return httpx.Response(200, content=zip_bytes)
        return httpx.Response(200, text=f"{digest}  BTCUSDT-1m-2026-01.zip\n")

    return httpx.Client(transport=httpx.MockTransport(respond))


def final_count(client: Client) -> int:
    return int(client.query("SELECT count() FROM crypto_bars_1m FINAL").result_rows[0][0])


def test_backfill_resumes_and_never_duplicates(clickhouse: Client, tmp_path: Path) -> None:
    apply_migrations(clickhouse)
    http = archive_server(january_zip())

    def load(raw_dir: Path) -> int:
        return load_bulk_files(
            clickhouse, http, "BTCUSDT", date(2026, 1, 1), date(2026, 2, 1), raw_dir
        )

    assert load(tmp_path / "a") == MINUTES
    assert load(tmp_path / "a") == 0  # recorded as loaded: skipped

    # Even if the bookkeeping is lost and the file loads again, FINAL keeps one row a minute.
    clickhouse.command("TRUNCATE TABLE crypto_backfill_files")
    assert load(tmp_path / "b") == MINUTES
    assert final_count(clickhouse) == MINUTES
