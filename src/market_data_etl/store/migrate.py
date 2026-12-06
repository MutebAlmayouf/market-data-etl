"""Apply the numbered SQL files in market_data_etl/sql/ in order, each exactly once.

Rules for migration files:
- Name: three digits, underscore, lowercase words: `005_bars_daily_adjusted.sql`.
- One SQL statement per file (ClickHouse rejects several in one request).
- Never edit a file that has already run anywhere; add a new file instead.
  A changed file is caught by its checksum and stops `init-db`.
- Write statements so they can run twice (`IF NOT EXISTS`): ClickHouse has no
  transactions, so a crash between running a file and recording it reruns it.
"""

import hashlib
import logging
import re
from dataclasses import dataclass
from importlib.resources import files
from importlib.resources.abc import Traversable

from clickhouse_connect.driver.client import Client

logger = logging.getLogger(__name__)

MIGRATIONS_DIR = files("market_data_etl") / "sql"
MIGRATIONS_TABLE = "schema_migrations"
FILENAME_PATTERN = re.compile(r"^\d{3}_[a-z0-9_]+\.sql$")

CREATE_MIGRATIONS_TABLE = f"""
CREATE TABLE IF NOT EXISTS {MIGRATIONS_TABLE}
(
    filename    String,
    checksum    String,
    applied_at  DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY filename
"""


class MigrationError(Exception):
    """The migration files and the database disagree; a person has to decide what to do."""


@dataclass(frozen=True)
class Migration:
    filename: str
    sql: str
    checksum: str


def load_migrations(directory: Traversable = MIGRATIONS_DIR) -> list[Migration]:
    """Read every .sql file in the directory, sorted by name, and check the names."""
    migrations = []
    seen_numbers: dict[str, str] = {}
    for entry in sorted(directory.iterdir(), key=lambda item: item.name):
        if not entry.name.endswith(".sql"):
            continue
        if not FILENAME_PATTERN.match(entry.name):
            raise MigrationError(f"Bad migration file name: {entry.name} (want 001_some_name.sql)")
        number = entry.name[:3]
        if number in seen_numbers:
            raise MigrationError(
                f"Two migrations share number {number}: {seen_numbers[number]} and {entry.name}"
            )
        seen_numbers[number] = entry.name
        # Normalise line endings so a Windows checkout gives the same checksum as Linux.
        sql = entry.read_text(encoding="utf-8").replace("\r\n", "\n")
        checksum = hashlib.sha256(sql.encode()).hexdigest()
        migrations.append(Migration(entry.name, sql.strip().rstrip(";"), checksum))
    return migrations


def find_pending(migrations: list[Migration], applied: dict[str, str]) -> list[Migration]:
    """Return the migrations not yet applied, in order.

    `applied` maps filename -> checksum as recorded in the database.
    Raises MigrationError if an applied file was edited or deleted.
    """
    local = {migration.filename: migration for migration in migrations}
    for filename, recorded_checksum in applied.items():
        if filename not in local:
            raise MigrationError(f"{filename} was applied but the file is gone")
        if local[filename].checksum != recorded_checksum:
            raise MigrationError(
                f"{filename} was edited after it was applied; "
                "revert the edit and add a new migration file instead"
            )
    return [migration for migration in migrations if migration.filename not in applied]


def applied_migrations(client: Client) -> dict[str, str]:
    result = client.query(f"SELECT filename, checksum FROM {MIGRATIONS_TABLE}")
    return {filename: checksum for filename, checksum in result.result_rows}


def apply_migrations(client: Client, directory: Traversable = MIGRATIONS_DIR) -> list[str]:
    """Bring the database schema up to date. Returns the filenames applied this time."""
    migrations = load_migrations(directory)  # check files before touching the database
    client.command(CREATE_MIGRATIONS_TABLE)
    pending = find_pending(migrations, applied_migrations(client))
    for migration in pending:
        logger.info("Applying %s", migration.filename)
        client.command(migration.sql)
        client.insert(
            MIGRATIONS_TABLE,
            [[migration.filename, migration.checksum]],
            column_names=["filename", "checksum"],
        )
    return [migration.filename for migration in pending]
