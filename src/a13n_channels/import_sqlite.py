"""Offline import from a Channels SQLite file into the Service PostgreSQL database."""

import argparse
import errno
import os
import sqlite3
from contextlib import closing
from pathlib import Path

from a13n_service.settings import load_settings
from sqlalchemy import create_engine, select, text
from sqlalchemy.exc import SQLAlchemyError

from a13n_channels.database import database
from a13n_channels.legacy_history import (
    LEGACY_PLATFORMS,
    finish_legacy_history,
    legacy_message_columns,
    prepare_legacy_history,
    stage_legacy_messages,
)

UNCHANGED_TABLES = (
    "qq_accounts",
    "weixin_accounts",
    "github_accounts",
    "connector_accounts",
    "channel_routes",
    "channel_route_context_resets",
    "channel_threads",
    "channel_deliveries",
    "channel_sends",
)


def lock_source(lock) -> None:
    if os.name == "nt":
        import msvcrt

        try:
            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError as error:
            if error.errno in {errno.EACCES, errno.EAGAIN, errno.EDEADLK}:
                raise BlockingIOError from error
            raise
    else:
        import fcntl

        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)


def require_columns(source: sqlite3.Connection, name: str, columns) -> None:
    source_columns = {row["name"] for row in source.execute(f"PRAGMA table_info({name})")}
    if not set(columns) <= source_columns:
        raise ValueError(
            f"Missing columns in {name}. Start the previous Channels release once to update the source schema."
        )


def import_sqlite(path: Path, url: str) -> dict[str, int]:
    tables = [database.metadata.tables[database.name(name)] for name in UNCHANGED_TABLES]
    owned_tables = list(database.metadata.tables.values())
    engine = create_engine(url, hide_parameters=True)
    counts: dict[str, int] = {}
    try:
        with (
            path.with_suffix(path.suffix + ".lock").open("a+b") as lock,
            closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as source,
            engine.begin() as target,
        ):
            lock_source(lock)
            source.row_factory = sqlite3.Row
            source.execute("BEGIN")
            target.execute(text("LOCK TABLE " + ", ".join(table.name for table in owned_tables) + " IN EXCLUSIVE MODE"))
            for table in owned_tables:
                if target.execute(select(1).select_from(table).limit(1)).first():
                    raise ValueError("The Channels PostgreSQL tables must be empty before importing.")
            for table in tables:
                name = table.name.removeprefix(database.prefix)
                columns = [column.name for column in table.c if column.identity is None]
                if name == "github_accounts":
                    columns.remove("webhook_secret")
                if name == "channel_deliveries":
                    columns.remove("execution_principal_id")
                if name == "channel_sends":
                    columns = ["delivery_id", "call_id", "text", "status", "message_id"]
                require_columns(source, name, columns)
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
            prepare_legacy_history(target)
            for platform in LEGACY_PLATFORMS:
                name = f"{platform}_messages"
                columns = legacy_message_columns(platform)
                require_columns(source, name, columns)
                projection = ", ".join(f"message.{column}" for column in columns)
                cursor = source.execute(f"""
                    SELECT {projection}, message.rowid AS legacy_sequence, account.workspace_id
                    FROM {name} message JOIN {platform}_accounts account ON account.id = message.channel_id
                    ORDER BY message.rowid
                """)
                counts[name] = 0
                while batch := cursor.fetchmany(500):
                    counts[name] += stage_legacy_messages(target, platform, map(dict, batch))
            finish_legacy_history(target, database.name)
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
