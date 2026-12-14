"""Offline import from a Channels SQLite file into the Service PostgreSQL database."""

import argparse
import fcntl
import sqlite3
from contextlib import closing
from pathlib import Path

from a13n_service.settings import load_settings
from sqlalchemy import create_engine, select, text
from sqlalchemy.exc import SQLAlchemyError

from a13n_channels.database import database

LEGACY_TABLES = (
    "qq_accounts",
    "weixin_accounts",
    "github_accounts",
    "connector_accounts",
    "qq_messages",
    "weixin_messages",
    "github_messages",
    "connector_messages",
    "channel_routes",
    "channel_route_context_resets",
    "channel_threads",
    "channel_deliveries",
    "channel_sends",
)


def import_sqlite(path: Path, url: str) -> dict[str, int]:
    tables = [database.metadata.tables[database.name(name)] for name in LEGACY_TABLES]
    engine = create_engine(url, hide_parameters=True)
    counts: dict[str, int] = {}
    try:
        with (
            path.with_suffix(path.suffix + ".lock").open("a") as lock,
            closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as source,
            engine.begin() as target,
        ):
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            source.row_factory = sqlite3.Row
            source.execute("BEGIN")
            target.execute(text("LOCK TABLE " + ", ".join(table.name for table in tables) + " IN EXCLUSIVE MODE"))
            for table in tables:
                if target.execute(select(1).select_from(table).limit(1)).first():
                    raise ValueError("The Channels PostgreSQL tables must be empty before importing.")
            for table in tables:
                name = table.name.removeprefix(database.prefix)
                columns = [column.name for column in table.c if column.identity is None]
                if name == "channel_sends":
                    columns = ["delivery_id", "call_id", "text", "status", "message_id"]
                source_columns = {row["name"] for row in source.execute(f"PRAGMA table_info({name})")}
                if not set(columns) <= source_columns:
                    raise ValueError(
                        f"Missing columns in {name}. Start the previous Channels release once to update the source schema."
                    )
                cursor = source.execute(f"SELECT {', '.join(columns)} FROM {name} ORDER BY rowid")
                counts[name] = 0
                while batch := cursor.fetchmany(500):
                    rows = [dict(row) for row in batch]
                    if name in {"channel_deliveries", "channel_sends"}:
                        for row in rows:
                            if row["status"] == "sending":
                                row["status"] = "unknown"
                    target.execute(table.insert(), rows)
                    counts[name] += len(batch)
    finally:
        engine.dispose()
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sqlite_path", type=Path)
    parser.add_argument("--config", type=Path, help="Service configuration file")
    args = parser.parse_args()
    settings = load_settings(args.config)
    try:
        counts = import_sqlite(args.sqlite_path, settings.database.url.get_secret_value())
    except BlockingIOError:
        parser.exit(1, "Stop the Channels Service process before importing its SQLite database.\n")
    except (ValueError, sqlite3.Error) as error:
        parser.exit(1, f"{error}\n")
    except SQLAlchemyError as error:
        parser.exit(
            1,
            f"PostgreSQL import failed ({type(error).__name__}). Check the connection and apply the Channels migrations before importing.\n",
        )
    for table, count in counts.items():
        print(f"{table}: {count}")


if __name__ == "__main__":
    main()
