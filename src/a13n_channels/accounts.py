"""App-owned accounts, encrypted credentials, and received channel messages."""

import json
import re

from a13n_service.infra.crypto import Envelope, KeyRing, SecretLocation
from a13n_service.infra.db import Storage
from a13n_service.infra.errors import ServiceError, not_found
from a13n_service.infra.ids import new_object_id

from a13n_channels.channels.adapter import ChannelError
from a13n_channels.channels.github import GITHUB_KINDS, LOGIN_PATTERN, GitHubBinding
from a13n_channels.channels.qq import QQCreate, QQSecret
from a13n_channels.channels.qq_content import QQInbound
from a13n_channels.channels.weixin import WeixinCredentials
from a13n_channels.database import QuerySession, Record, channel_transaction
from a13n_channels.listeners import LEASE_SECONDS, Lease
from a13n_channels.messages import ChannelMessage
from a13n_channels.routing import Route, RouteInput, enqueue, github_channel_ids, read_routes, validate_route


class Accounts:
    def __init__(self, storage: Storage, keys: KeyRing):
        self.storage = storage
        self.keys = keys

    def transaction(self):
        return channel_transaction(self.storage)

    async def query(self, sql: str, *args: object) -> list[Record]:
        async with self.transaction() as db:
            result = await db.execute(sql, args)
            return list(result.mappings()) if result.returns_rows else []  # type: ignore[attr-defined]

    async def acquire_listener(self, lease: Lease) -> bool:
        return bool(
            await self.query(
                """INSERT INTO @listener_leases AS held (channel_id, token, expires_at, status)
               VALUES (?, ?, clock_timestamp() + make_interval(secs => ?), 'connecting')
               ON CONFLICT (channel_id) DO UPDATE SET token = excluded.token,
                   expires_at = excluded.expires_at, status = excluded.status
               WHERE held.expires_at <= clock_timestamp() RETURNING token""",
                lease.channel_id,
                lease.token,
                LEASE_SECONDS,
            )
        )

    async def renew_listener(self, lease: Lease, status: str) -> bool:
        return bool(
            await self.query(
                """UPDATE @listener_leases SET expires_at = clock_timestamp() + make_interval(secs => ?), status = ?
               WHERE channel_id = ? AND token = ? AND expires_at > clock_timestamp() RETURNING token""",
                LEASE_SECONDS,
                status,
                lease.channel_id,
                lease.token,
            )
        )

    async def release_listener(self, lease: Lease) -> None:
        await self.query(
            "DELETE FROM @listener_leases WHERE channel_id = ? AND token = ?", lease.channel_id, lease.token
        )

    async def listener_states(self, workspace_id: str) -> dict[str, str]:
        rows = await self.query(
            """SELECT listener.channel_id, listener.status FROM @listener_leases listener
               JOIN @channel_accounts ON channel_accounts.id = listener.channel_id
               WHERE workspace_id = ? AND listener.expires_at > clock_timestamp()""",
            workspace_id,
        )
        return {row["channel_id"]: row["status"] for row in rows}

    async def rename(self, workspace_id: str, channel_id: str, name: str) -> bool:
        async with self.transaction() as db:
            row = (
                (
                    await db.execute(
                        "SELECT platform FROM @channel_accounts WHERE workspace_id = ? AND id = ?",
                        (workspace_id, channel_id),
                    )
                )
                .mappings()
                .first()
            )
            if row is None:
                return False
            table = {
                "qq": "qq_accounts",
                "weixin": "weixin_accounts",
                "github": "github_accounts",
                "github_app": "github_accounts",
            }.get(row["platform"], "connector_accounts")
            await db.execute(
                f"UPDATE @{table} SET name = ? WHERE workspace_id = ? AND id = ?", (name, workspace_id, channel_id)
            )
            return True

    async def routes(self, workspace_id: str) -> list[Route]:
        async with self.transaction() as db:
            return await read_routes(db, workspace_id)

    async def mqtt_subscriptions(self, workspace_ids: set[str]) -> dict[str, set[str]]:
        subscriptions: dict[str, set[str]] = {}
        async with self.transaction() as db:
            for workspace_id in workspace_ids:
                for route in await read_routes(db, workspace_id):
                    if not route.enabled or not route.principal_id:
                        continue
                    for source in route.sources:
                        if source.kind == "topic" and source.channel_id != "*" and source.conversation_id != "*":
                            subscriptions.setdefault(source.channel_id, set()).add(source.conversation_id)
        return subscriptions

    async def save_route(
        self, workspace_id: str, route_id: str, body: RouteInput, principal_id: str, create: bool
    ) -> Route:
        async with self.transaction() as db:
            await db.execute("SELECT pg_advisory_xact_lock(hashtextextended(?, 60413))", (workspace_id,))
            routes = await read_routes(db, workspace_id)
            previous = next((route for route in routes if route.id == route_id), None)
            if not create and previous is None:
                raise not_found("channel_route", route_id)
            github_channels = await github_channel_ids(db, workspace_id)
            if body.enabled and any(
                (source.channel_id in github_channels or source.kind in GITHUB_KINDS)
                and (source.repository is None or not body.allowed_users.get(source.channel_id))
                for source in body.sources
            ):
                raise ServiceError(
                    "invalid_argument",
                    "Set the GitHub repositories in Sources and allowed users in Filters.",
                    {"field": "repository"},
                )
            if any(
                not re.fullmatch(LOGIN_PATTERN, user)
                for channel_id in github_channels
                for user in body.allowed_users.get(channel_id, [])
            ):
                raise ServiceError("invalid_argument", "Enter valid GitHub usernames.", {"field": "allowed_users"})
            validate_route(body, routes, route_id, github_channels)
            for channel_id in {source.channel_id for source in body.sources} | body.allowed_users.keys():
                if channel_id == "*":
                    if channel_id in body.allowed_users:
                        raise ServiceError("invalid_argument", "Choose an account for each allowed user.")
                    continue
                account = (
                    (
                        await db.execute(
                            "SELECT * FROM @channel_accounts WHERE id = ? AND workspace_id = ?",
                            (channel_id, workspace_id),
                        )
                    )
                    .mappings()
                    .first()
                )
                if not account:
                    raise ServiceError("invalid_argument", "Choose a channel in this workspace.")
                if (
                    body.enabled
                    and account["platform"] == "mqtt"
                    and any(
                        source.channel_id == channel_id and (source.kind != "topic" or source.conversation_id == "*")
                        for source in body.sources
                    )
                    and not self.connector_credentials(account).get("topic_filter")
                ):
                    raise ServiceError(
                        "invalid_argument", "Enter an MQTT subscription filter in Sources.", {"field": "mqtt_source"}
                    )
            if any(source.repository and source.channel_id not in github_channels for source in body.sources):
                raise ServiceError("invalid_argument", "Choose a GitHub channel for a repository source.")
            destination_changed = previous is not None and (
                previous.thread_policy != body.thread_policy or previous.fixed_thread_id != body.fixed_thread_id
            )
            if (
                destination_changed
                and (
                    await db.execute(
                        """SELECT 1 FROM @channel_deliveries WHERE route_id = ?
                   AND status IN ('wake_queued', 'wake_submitted', 'queued', 'submitted', 'sending') LIMIT 1""",
                        (route_id,),
                    )
                )
                .mappings()
                .first()
            ):
                raise ServiceError(
                    "conflict",
                    "Wait for route deliveries to finish before changing the Thread destination.",
                    {"reason": "thread_destination_busy"},
                )
            binding_id = (
                previous.binding_id
                if previous
                and not destination_changed
                and previous.agent_id == body.agent_id
                and previous.principal_id == principal_id
                else new_object_id("chbind")
            )
            route = Route(**body.model_dump(), id=route_id, binding_id=binding_id, principal_id=principal_id)
            await db.execute(
                """INSERT INTO @channel_routes VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                   ON CONFLICT(id) DO UPDATE SET name=excluded.name, agent_id=excluded.agent_id,
                   enabled=excluded.enabled, sources=excluded.sources, binding_id=excluded.binding_id,
                   principal_id=excluded.principal_id""",
                (
                    route_id,
                    workspace_id,
                    route.name,
                    route.agent_id,
                    int(route.enabled),
                    route.model_dump_json(
                        include={
                            "sources",
                            "thread_policy",
                            "context_idle_seconds",
                            "fixed_thread_id",
                            "multiparty_messages",
                            "wake_agent_id",
                            "allowed_users",
                            "mqtt_reply_topic",
                        }
                    ),
                    binding_id,
                    principal_id,
                ),
            )
            if previous and (not route.enabled or binding_id != previous.binding_id):
                await self._stop_deliveries(db, route_id)
                if binding_id != previous.binding_id:
                    await db.execute("DELETE FROM @channel_threads WHERE binding_id = ?", (previous.binding_id,))
            elif previous and previous.wake_agent_id != route.wake_agent_id:
                await db.execute(
                    """UPDATE @channel_deliveries SET status = 'stopped'
                       WHERE route_id = ? AND status IN ('wake_queued', 'wake_submitted')""",
                    (route_id,),
                )
            return route

    async def delete_route(self, workspace_id: str, route_id: str) -> None:
        async with self.transaction() as db:
            await db.execute("SELECT pg_advisory_xact_lock(hashtextextended(?, 60413))", (workspace_id,))
            row = (
                (
                    await db.execute(
                        "DELETE FROM @channel_routes WHERE workspace_id = ? AND id = ? RETURNING binding_id",
                        (workspace_id, route_id),
                    )
                )
                .mappings()
                .first()
            )
            if row is None:
                raise not_found("channel_route", route_id)
            await self._stop_deliveries(db, route_id)
            await db.execute("DELETE FROM @channel_threads WHERE binding_id = ?", (row["binding_id"],))

    async def reset_conversations(self, workspace_id: str, route_id: str) -> None:
        async with self.transaction() as db:
            await db.execute("SELECT pg_advisory_xact_lock(hashtextextended(?, 60413))", (workspace_id,))
            row = (
                (
                    await db.execute(
                        """UPDATE @channel_routes SET sources = CAST(CAST(sources AS jsonb) - 'fixed_thread_id' AS text)
                   WHERE workspace_id = ? AND id = ? RETURNING binding_id""",
                        (workspace_id, route_id),
                    )
                )
                .mappings()
                .first()
            )
            if row is None:
                raise not_found("channel_route", route_id)
            await db.execute(
                """INSERT INTO @channel_route_context_resets AS current (route_id, generation) VALUES (?, 1)
                   ON CONFLICT (route_id) DO UPDATE SET generation = current.generation + 1""",
                (route_id,),
            )
            await db.execute("DELETE FROM @channel_threads WHERE binding_id = ?", (row["binding_id"],))
            await db.execute(
                """UPDATE @channel_deliveries SET destination = concat('["route",', to_json(binding_id), ']')
                   WHERE route_id = ? AND binding_id = ? AND status IN ('wake_queued', 'wake_submitted', 'queued')
                       AND tool_key IS NULL AND (CAST(destination AS jsonb) ->> 0) = 'thread'""",
                (route_id, row["binding_id"]),
            )

    @staticmethod
    async def _stop_deliveries(db: QuerySession, route_id: str) -> None:
        await db.execute(
            """UPDATE @channel_deliveries SET status = 'stopped'
               WHERE route_id = ? AND status IN ('wake_queued', 'wake_submitted', 'queued', 'submitted')""",
            (route_id,),
        )

    @staticmethod
    def location(organization_id: str, channel_id: str) -> SecretLocation:
        return SecretLocation(organization_id, "channels.qq_accounts", "app_secret", channel_id)

    def encrypt(self, organization_id: str, channel_id: str, secret: QQSecret) -> str:
        return self.keys.protect(
            secret.app_secret.get_secret_value().encode(), self.location(organization_id, channel_id)
        ).model_dump_json()

    def credentials(self, account: Record) -> QQCreate:
        secret = self.keys.reveal(
            Envelope.model_validate_json(account["app_secret"]),
            self.location(account["organization_id"], account["id"]),
        )
        return QQCreate(
            name=account["name"], app_id=account["app_id"], app_secret=secret.decode(), qq_intents=account["intents"]
        )

    async def receive(self, incoming: ChannelMessage, generation: str, *, lease: Lease | None = None) -> bool:
        async with self.transaction() as db:
            if lease is not None and (lease.channel_id != incoming.channel_id or not await lease.owns(db)):
                return False
            account = (
                (
                    await db.execute(
                        "SELECT app_id, workspace_id, organization_id FROM @qq_accounts WHERE id = ? AND app_secret = ? FOR SHARE",
                        (incoming.channel_id, generation),
                    )
                )
                .mappings()
                .first()
            )
            if account is None:
                return False
            payload = incoming.model_dump(mode="json", exclude_defaults=True)
            if isinstance(incoming, QQInbound) and (incoming.attachment_urls or incoming.event_reply_id):
                payload["qq_context"] = self.seal(
                    account["organization_id"],
                    "channels.qq_messages",
                    "context",
                    self.qq_message_key(incoming.channel_id, account["app_id"], incoming.id),
                    json.dumps({"urls": incoming.attachment_urls, "event_reply_id": incoming.event_reply_id}).encode(),
                )
            saved = await db.execute(
                """INSERT INTO @qq_messages (channel_id, account_id, message_id, payload)
                   VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING""",
                (incoming.channel_id, account["app_id"], incoming.id, json.dumps(payload, ensure_ascii=False)),
            )
            if saved.rowcount:
                await enqueue(db, account["workspace_id"], account["app_id"], incoming)
            return bool(saved.rowcount)

    @staticmethod
    def qq_message_key(channel_id: str, account_id: str, message_id: str) -> str:
        return json.dumps([channel_id, account_id, message_id], separators=(",", ":"))

    def qq_message_context(self, account: Record, message_id: str, context: str) -> dict:
        return json.loads(
            self.unseal(
                account["organization_id"],
                "channels.qq_messages",
                "context",
                self.qq_message_key(account["id"], account["app_id"], message_id),
                context,
            )
        )

    def seal(self, organization_id: str, table: str, column: str, row_id: str, value: bytes) -> str:
        return self.keys.protect(value, SecretLocation(organization_id, table, column, row_id)).model_dump_json()

    def unseal(self, organization_id: str, table: str, column: str, row_id: str, value: str) -> bytes:
        return self.keys.reveal(
            Envelope.model_validate_json(value), SecretLocation(organization_id, table, column, row_id)
        )

    def weixin_credentials(self, row: Record) -> WeixinCredentials:
        value = self.unseal(
            row["organization_id"], "channels.weixin_accounts", "credentials", row["id"], row["credentials"]
        )
        return WeixinCredentials.model_validate_json(value)

    async def receive_weixin(
        self, account: Record, cursor: str, messages: list[tuple[ChannelMessage, str]], *, lease: Lease | None = None
    ) -> None:
        channel_id = account["id"]
        async with self.transaction() as db:
            if lease is not None and (lease.channel_id != account["id"] or not await lease.owns(db)):
                raise ChannelError("The channel listener no longer owns the account.", retryable=True)
            changed = (
                await db.execute(
                    "UPDATE @weixin_accounts SET cursor = ? WHERE id = ? AND credentials = ?",
                    (cursor, channel_id, account["credentials"]),
                )
            ).rowcount
            if not changed:
                return
            for message, context in messages:
                stored = (
                    self.seal(
                        account["organization_id"],
                        "channels.weixin_messages",
                        "context",
                        f"{channel_id}:{message.id}",
                        context.encode(),
                    )
                    if context
                    else None
                )
                inserted = (
                    await db.execute(
                        "INSERT INTO @weixin_messages (channel_id, account_id, message_id, payload, context) "
                        "VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING",
                        (channel_id, account["app_id"], message.id, message.model_dump_json(), stored),
                    )
                ).rowcount
                if inserted:
                    await enqueue(db, account["workspace_id"], account["app_id"], message)

    def github_credentials(self, row: Record) -> GitHubBinding:
        data = json.loads(
            self.unseal(
                row["organization_id"], "channels.github_accounts", "credentials", row["id"], row["credentials"]
            )
        )
        data.pop("repositories", None)
        data.pop("allowed_users", None)
        return GitHubBinding.model_validate(data)

    async def github_repositories(self, account: Record) -> set[str]:
        return {
            source.repository.lower()
            for route in await self.routes(account["workspace_id"])
            if route.enabled and route.principal_id and route.allowed_users.get(account["id"])
            for source in route.sources
            if source.channel_id == account["id"] and source.repository
        }

    async def receive_github(
        self, account: Record, message: ChannelMessage | None, cursor: str | None, *, lease: Lease | None = None
    ) -> None:
        async with self.transaction() as db:
            if lease is not None and (lease.channel_id != account["id"] or not await lease.owns(db)):
                raise ChannelError("The channel listener no longer owns the account.", retryable=True)
            if message is None:
                await db.execute(
                    "UPDATE @github_accounts SET cursor = ? WHERE id = ? AND credentials = ?",
                    (cursor, account["id"], account["credentials"]),
                )
                return
            inserted = (
                await db.execute(
                    """INSERT INTO @github_messages (channel_id, account_id, message_id, payload)
                   SELECT id, app_id, ?, ? FROM @github_accounts WHERE id = ? AND credentials = ? ON CONFLICT DO NOTHING""",
                    (message.id, message.model_dump_json(), account["id"], account["credentials"]),
                )
            ).rowcount
            if inserted:
                await enqueue(db, account["workspace_id"], account["app_id"], message)

    def connector_credentials(self, account: Record) -> dict[str, str]:
        return json.loads(
            self.unseal(
                account["organization_id"],
                "channels.connector_accounts",
                "credentials",
                account["id"],
                account["credentials"],
            )
        )

    async def receive_connector(
        self,
        account: Record,
        message: ChannelMessage | None,
        cursor: str | None,
        context: dict[str, str] | None,
        *,
        lease: Lease | None = None,
    ) -> None:
        channel_id, account_id = account["id"], account["app_id"]
        async with self.transaction() as db:
            if lease is not None and (lease.channel_id != account["id"] or not await lease.owns(db)):
                raise ChannelError("The channel listener no longer owns the account.", retryable=True)
            if (
                not (
                    await db.execute(
                        "SELECT 1 FROM @connector_accounts WHERE id = ? AND credentials = ? FOR UPDATE",
                        (channel_id, account["credentials"]),
                    )
                )
                .mappings()
                .first()
            ):
                raise ChannelError("The channel account changed.", retryable=True)
            if message is not None:
                if message.channel_id != channel_id:
                    raise ValueError("A connector must emit messages for its own account.")
                private = None
                if context:
                    private = self.seal(
                        account["organization_id"],
                        "channels.connector_messages",
                        "context",
                        f"{channel_id}:{message.id}",
                        json.dumps(context).encode(),
                    )
                inserted = (
                    await db.execute(
                        "INSERT INTO @connector_messages (channel_id, account_id, message_id, payload, context) "
                        "VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING",
                        (channel_id, account_id, message.id, message.model_dump_json(), private),
                    )
                ).rowcount
                if inserted:
                    await enqueue(db, account["workspace_id"], account_id, message)
            if cursor is not None:
                await db.execute("UPDATE @connector_accounts SET cursor = ? WHERE id = ?", (cursor, channel_id))
