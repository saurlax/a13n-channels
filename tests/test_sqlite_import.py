import asyncio
import sqlite3
from contextlib import closing

import pytest
from a13n_service.infra.crypto import KeyRing

from a13n_channels.accounts import Accounts
from a13n_channels.database import database
from a13n_channels.import_sqlite import LEGACY_TABLES, import_sqlite


def test_import_preserves_message_order_and_refuses_to_merge_into_live_tables(
    tmp_path, channels_database_url, channel_storage
):
    source = tmp_path / "channels.sqlite3"
    with closing(sqlite3.connect(source)) as legacy, legacy:
        for name in LEGACY_TABLES:
            table = database.metadata.tables[database.name(name)]
            columns = ", ".join(column.name for column in table.columns if column.identity is None)
            legacy.execute(f"CREATE TABLE {name} ({columns})")
        legacy.execute("INSERT INTO qq_accounts VALUES ('channel', 'org', 'workspace', 'Bot', 'bot', 'encrypted', 1)")
        legacy.executemany(
            "INSERT INTO qq_messages VALUES ('channel', 'bot', ?, '{}', ?)",
            [("message-z", 1), ("message-a", 3)],
        )

    assert import_sqlite(source, channels_database_url)["qq_messages"] == 2
    with pytest.raises(ValueError, match="must be empty"):
        import_sqlite(source, channels_database_url)

    async def inspect():
        store = Accounts(channel_storage, KeyRing(active_key_id=None, keys={}))
        account = (await store.query("SELECT app_secret FROM @qq_accounts"))[0]
        assert account["app_secret"] == "encrypted"
        messages = await store.query("SELECT message_id, reply_sequence FROM @qq_messages ORDER BY sequence")
        assert [(row["message_id"], row["reply_sequence"]) for row in messages] == [
            ("message-z", 1),
            ("message-a", 3),
        ]

    asyncio.run(inspect())
