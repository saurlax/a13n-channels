"""Channels tables and access through the Service database."""

import re
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager

from a13n_service.app_database import AppDatabase
from a13n_service.infra.db import Storage, transaction
from sqlalchemy import (
    BigInteger,
    Column,
    DateTime,
    Double,
    ForeignKey,
    Identity,
    Index,
    Integer,
    Table,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.exc import StatementError
from sqlalchemy.ext.asyncio import AsyncSession

APP_ID = "saurlax.channels"
database = AppDatabase(APP_ID, migrations="a13n_channels:migrations")

type Record = Mapping[str, object]


def table(name: str, *columns: Column | UniqueConstraint) -> Table:
    return Table(database.name(name), database.metadata, *columns)


def required(*names: str) -> list[Column]:
    return [Column(name, Text, nullable=False) for name in names]


def account(name: str, *columns: Column | UniqueConstraint) -> Table:
    return table(
        name, Column("id", Text, primary_key=True), *required("organization_id", "workspace_id", "name"), *columns
    )


def message(platform: str, *columns: Column) -> Table:
    return table(
        f"{platform}_messages",
        Column(
            "channel_id",
            Text,
            ForeignKey(database.name(f"{platform}_accounts") + ".id", ondelete="CASCADE"),
            primary_key=True,
        ),
        Column("account_id", Text, primary_key=True),
        Column("message_id", Text, primary_key=True),
        *required("payload"),
        *columns,
        Column("sequence", BigInteger, Identity(), nullable=False),
    )


qq_accounts = account(
    "qq_accounts",
    Column("app_id", Text, nullable=False, unique=True),
    *required("app_secret"),
    Column("intents", Integer, nullable=False),
)
weixin_accounts = account(
    "weixin_accounts",
    Column("bot_id", Text, unique=True),
    Column("credentials", Text),
    Column("cursor", Text, nullable=False, server_default=""),
)
github_accounts = account(
    "github_accounts",
    *required("platform", "app_id", "credentials", "cursor"),
    UniqueConstraint("workspace_id", "platform", "app_id"),
)
connector_accounts = account(
    "connector_accounts",
    *required("platform", "app_id", "credentials"),
    Column("cursor", Text, nullable=False, server_default=""),
    UniqueConstraint("platform", "app_id"),
)

qq_messages = message("qq", Column("reply_sequence", Integer, server_default="0", nullable=False))
weixin_messages = message("weixin", Column("context", Text))
github_messages = message("github")
connector_messages = message("connector", Column("context", Text))

routes = table(
    "channel_routes",
    Column("id", Text, primary_key=True),
    *required("workspace_id", "name", "agent_id"),
    Column("enabled", Integer, nullable=False),
    *required("sources", "binding_id"),
    Column("principal_id", Text),
)
route_context_resets = table(
    "channel_route_context_resets",
    Column("route_id", Text, ForeignKey(routes.c.id, ondelete="CASCADE"), primary_key=True),
    Column("generation", Integer, nullable=False),
)
threads = table(
    "channel_threads",
    *(
        Column(name, Text, primary_key=True)
        for name in ("binding_id", "channel_id", "account_id", "kind", "conversation_id")
    ),
    *required("thread_id"),
)
deliveries = table(
    "channel_deliveries",
    Column("id", Text, primary_key=True),
    *required(
        "workspace_id",
        "route_id",
        "binding_id",
        "agent_id",
        "channel_id",
        "account_id",
        "kind",
        "conversation_id",
        "message_id",
    ),
    Column("status", Text, nullable=False, server_default="queued"),
    *(Column(name, Text) for name in ("thread_id", "entry_id", "run_id")),
    Column("next_at", Double, nullable=False, server_default="0"),
    Column("error", Text),
    *required("destination"),
    *(Column(name, Text) for name in ("mqtt_reply_topic", "tool_key", "tool_request")),
    Column("sequence", BigInteger, Identity(), nullable=False),
)
sends = table(
    "channel_sends",
    Column("delivery_id", Text, ForeignKey(deliveries.c.id, ondelete="CASCADE"), primary_key=True),
    Column("call_id", Text, primary_key=True),
    *required("text", "status"),
    Column("message_id", Text),
    Column("generation", Text),
    Column("run_id", Text),
    Column("run_attempt_id", Text),
    Column("claim_token", Text),
    Column("error", Text),
    Column("expires_at", DateTime(timezone=True)),
)
listener_leases = table(
    "listener_leases",
    Column("channel_id", Text, primary_key=True),
    *required("token", "status"),
    Column("expires_at", DateTime(timezone=True), nullable=False),
)
delivery_sweeps = table(
    "delivery_sweeps",
    Column("organization_id", Text, primary_key=True),
    Column("token", Text, nullable=False),
    Column("expires_at", DateTime(timezone=True), nullable=False),
)
Index(database.name("routes_workspace"), routes.c.workspace_id)
Index(database.name("delivery_due"), deliveries.c.status, deliveries.c.next_at)
Index(
    database.name("delivery_source"),
    deliveries.c.channel_id,
    deliveries.c.account_id,
    deliveries.c.kind,
    deliveries.c.conversation_id,
    deliveries.c.status,
)
Index(database.name("delivery_route"), deliveries.c.route_id)
Index(database.name("delivery_tool_key"), deliveries.c.tool_key, unique=True)
Index(database.name("delivery_destination"), deliveries.c.destination, deliveries.c.status)
Index(database.name("send_expiry"), sends.c.status, sends.c.expires_at)

ACCOUNTS_VIEW = """
    SELECT id, organization_id, workspace_id, name, app_id, 'qq' AS platform,
           app_secret AS generation, app_secret, intents, '' AS cursor, NULL AS credentials
    FROM @qq_accounts
    UNION ALL
    SELECT id, organization_id, workspace_id, name, bot_id, 'weixin',
           credentials, NULL, NULL, cursor, credentials FROM @weixin_accounts
    UNION ALL
    SELECT id, organization_id, workspace_id, name, app_id, platform,
           credentials, NULL, NULL, cursor, credentials FROM @github_accounts
    UNION ALL
    SELECT id, organization_id, workspace_id, name, app_id, platform,
           credentials, NULL, NULL, cursor, credentials FROM @connector_accounts
"""


class QuerySession:
    """Run the App's parameterized SQL with table names resolved by the App database."""

    def __init__(self, session: AsyncSession):
        self.session = session

    async def execute(self, sql: str, args: tuple = ()):
        if "@channel_accounts" in sql:
            sql = sql.replace("@channel_accounts", f"({ACCOUNTS_VIEW}) AS channel_accounts")
        sql = re.sub(r"@([a-z_]+)", lambda match: database.name(match[1]), sql)
        parts = sql.split("?")
        binds = {f"p{index}": value for index, value in enumerate(args)}
        if len(parts) != len(binds) + 1:
            raise ValueError("Wrong number of database parameters")
        sql = "".join(part + f":{bind}" for part, bind in zip(parts, binds)) + parts[-1]
        try:
            return await self.session.execute(text(sql), binds)
        except StatementError as error:
            error.hide_parameters = True
            raise


@asynccontextmanager
async def channel_transaction(storage: Storage) -> AsyncIterator[QuerySession]:
    async with transaction(storage) as session:
        yield QuerySession(session)
