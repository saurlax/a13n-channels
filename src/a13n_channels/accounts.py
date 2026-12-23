"""App-owned accounts, encrypted credentials, and received channel messages."""

import json
import re
from datetime import UTC, datetime
from typing import Literal

from a13n_service.infra.crypto import Envelope, KeyRing, SecretLocation
from a13n_service.infra.db import Storage
from a13n_service.infra.errors import ServiceError, not_found
from a13n_service.infra.ids import new_object_id
from a13n_service.tenancy.authorize import Verb

from a13n_channels.channels.adapter import ChannelError
from a13n_channels.channels.github import GITHUB_KINDS, LOGIN_PATTERN, GitHubBinding
from a13n_channels.channels.qq import QQCreate, QQSecret
from a13n_channels.channels.qq_content import QQInbound
from a13n_channels.channels.weixin import WeixinCredentials
from a13n_channels.database import QuerySession, Record, channel_transaction
from a13n_channels.listeners import LEASE_SECONDS, Lease
from a13n_channels.messages import (
    ChannelMessage,
    attachments_json,
    conversation_title,
    message_from_row,
    parse_timestamp,
    safe_structure,
)
from a13n_channels.routing import (
    Route,
    RouteInput,
    enqueue,
    github_channel_ids,
    lock_routes,
    read_routes,
    validate_route,
)

LATEST_FIELDS = (
    "latest_sequence",
    "latest_message_id",
    "latest_direction",
    "latest_sender_id",
    "latest_text",
    "latest_attachments",
    "latest_sent_at",
)
_NEWER = "(excluded.latest_sent_at, excluded.latest_sequence) >= (current.latest_sent_at, current.latest_sequence)"
_UPDATE_LATEST = ", ".join(
    f"{field} = CASE WHEN {_NEWER} THEN excluded.{field} ELSE current.{field} END" for field in LATEST_FIELDS
)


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

    async def source_row(self, account: Record, message_id: str, *, private: bool = False) -> Record | None:
        context_column = ", private.context" if private else ""
        context_join = (
            "LEFT JOIN @channel_message_contexts private ON private.message_id = message.id" if private else ""
        )
        rows = await self.query(
            f"""SELECT message.*{context_column} FROM @channel_messages message {context_join}
                WHERE message.workspace_id = ? AND message.channel_id = ? AND message.account_id = ?
                  AND message.direction = 'incoming' AND message.external_message_id = ?""",
            account["workspace_id"],
            account["id"],
            account["app_id"],
            message_id,
        )
        return rows[0] if rows else None

    async def source_message(self, account: Record, message_id: str) -> ChannelMessage | None:
        row = await self.source_row(account, message_id)
        return message_from_row(row) if row is not None else None

    async def _lock_outbound_account(self, db: QuerySession, account: Record) -> bool:
        # Serialize inserts with account deletion so the delete trigger sees every committed outbound row.
        table = {
            "qq": "qq_accounts",
            "weixin": "weixin_accounts",
            "github": "github_accounts",
            "github_app": "github_accounts",
        }.get(account["platform"], "connector_accounts")
        identity = "bot_id" if table == "weixin_accounts" else "app_id"
        result = await db.execute(
            f"SELECT id FROM @{table} WHERE id = ? AND workspace_id = ? AND {identity} = ? FOR SHARE",
            (account["id"], account["workspace_id"], account["app_id"]),
        )
        return result.first() is not None

    async def _save_message(
        self,
        db: QuerySession,
        account: Record,
        kind: str,
        conversation_id: str,
        text: str,
        external_message_id: str | None,
        *,
        direction: Literal["incoming", "outgoing"],
        sent_at: datetime,
        sender_id: str | None = None,
        bot_mentioned: bool | None = None,
        attachments: str = "[]",
        structured: str = "{}",
        name: str | None = None,
        context: str | None = None,
        reply_to_message_id: str | None = None,
        delivery_id: str | None = None,
        call_id: str | None = None,
    ) -> bool:
        conflict = (
            "(channel_id, account_id, external_message_id) WHERE direction = 'incoming'"
            if direction == "incoming"
            else "(delivery_id, call_id) WHERE delivery_id IS NOT NULL AND call_id IS NOT NULL"
        )
        result = await db.execute(
            f"""INSERT INTO @channel_messages
               (id, workspace_id, channel_id, account_id, kind, conversation_id, direction, external_message_id,
                reply_to_message_id, sender_id, text, bot_mentioned, attachments, structured, sent_at, delivery_id, call_id)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT {conflict} DO NOTHING RETURNING id, sequence""",
            (
                new_object_id("chmsg"),
                account["workspace_id"],
                account["id"],
                account["app_id"],
                kind,
                conversation_id,
                direction,
                external_message_id,
                reply_to_message_id,
                sender_id,
                text,
                bot_mentioned,
                attachments,
                structured,
                sent_at,
                delivery_id,
                call_id,
            ),
        )
        saved = result.first()
        if saved is None:
            return False
        message_id, sequence = saved
        if context is not None:
            await db.execute(
                "INSERT INTO @channel_message_contexts (message_id, context) VALUES (?, ?)", (message_id, context)
            )
        await db.execute(
            f"""INSERT INTO @channel_conversations AS current
                 (channel_id, account_id, kind, conversation_id, workspace_id, name, {", ".join(LATEST_FIELDS)})
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                 ON CONFLICT (channel_id, account_id, kind, conversation_id) DO UPDATE SET
                     name = COALESCE(excluded.name, current.name), {_UPDATE_LATEST}""",
            (
                account["id"],
                account["app_id"],
                kind,
                conversation_id,
                account["workspace_id"],
                name,
                sequence,
                message_id,
                direction,
                sender_id,
                text,
                attachments,
                sent_at,
            ),
        )
        return True

    async def _receive_message(
        self, db: QuerySession, account: Record, message: ChannelMessage, context: str | None
    ) -> bool:
        structured = safe_structure(message.structured)
        inserted = await self._save_message(
            db,
            account,
            message.kind,
            message.conversation_id,
            message.text,
            message.id,
            direction="incoming",
            sent_at=parse_timestamp(message.timestamp),
            sender_id=message.sender_id,
            bot_mentioned=message.bot_mentioned,
            attachments=attachments_json.dump_json(message.attachments).decode(),
            structured=json.dumps(structured, ensure_ascii=False),
            name=conversation_title(message.structured.get("conversation_name"), message.structured.get("title")).get(
                "conversation_name"
            ),
            context=context,
        )
        if inserted:
            await enqueue(db, account["workspace_id"], account["app_id"], message)
        return inserted

    async def record_outbound(
        self,
        account: Record,
        kind: str,
        conversation_id: str,
        text: str,
        message_id: str | None,
        *,
        reply_to_message_id: str | None = None,
    ) -> None:
        async with self.transaction() as db:
            if await self._lock_outbound_account(db, account):
                await self._save_message(
                    db,
                    account,
                    kind,
                    conversation_id,
                    text,
                    message_id,
                    direction="outgoing",
                    sent_at=datetime.now(UTC),
                    reply_to_message_id=reply_to_message_id,
                )

    async def finish_send(
        self,
        account: Record,
        delivery_id: str,
        call_id: str,
        status: str,
        message_id: str | None,
        text: str,
        *,
        detail: str | None = None,
        claim_token: str | None = None,
    ) -> None:
        async with self.transaction() as db:
            record = status == "sent" and await self._lock_outbound_account(db, account)
            updated = await db.execute(
                """UPDATE @channel_sends AS send SET status = ?, message_id = ?, error = ?
                   FROM @channel_deliveries delivery
                   WHERE send.delivery_id = delivery.id AND send.delivery_id = ? AND send.call_id = ?
                     AND (CAST(? AS text) IS NULL OR (send.status = 'sending' AND send.claim_token = ?))
                   RETURNING delivery.kind, delivery.conversation_id, delivery.message_id AS source_message_id""",
                (status, message_id, detail, delivery_id, call_id, claim_token, claim_token),
            )
            source = updated.mappings().first()
            if record and source is not None:
                await self._save_message(
                    db,
                    account,
                    source["kind"],
                    source["conversation_id"],
                    text,
                    message_id,
                    direction="outgoing",
                    sent_at=datetime.now(UTC),
                    reply_to_message_id=source["source_message_id"],
                    delivery_id=delivery_id,
                    call_id=call_id,
                )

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
                    if not route.enabled or not (route.principal_id or route.sender_identities):
                        continue
                    for source in route.sources:
                        if source.kind == "topic" and source.channel_id != "*" and source.conversation_id != "*":
                            subscriptions.setdefault(source.channel_id, set()).add(source.conversation_id)
        return subscriptions

    async def save_route(
        self,
        workspace_id: str,
        route_id: str,
        body: RouteInput,
        principal_id: str,
        create: bool,
        *,
        execution_verbs: dict[str, frozenset[Verb]] | None = None,
    ) -> Route:
        async with self.transaction() as db:
            await lock_routes(db, workspace_id)
            routes = await read_routes(db, workspace_id)
            previous = next((route for route in routes if route.id == route_id), None)
            if not create and previous is None:
                raise not_found("channel_route", route_id)
            if previous and previous.sender_identities is not None and body.sender_identities is None:
                raise ServiceError("invalid_argument", "Choose execution identities for this route.")
            identities = body.sender_identities
            execution_verbs = execution_verbs or {}
            if identities is not None and (
                execution_verbs.keys() != identities.principals
                or any(not {"read", "run"} <= verbs for verbs in execution_verbs.values())
            ):
                raise ServiceError("forbidden", "Authorize every execution identity before saving the route.")
            legacy_principal = principal_id if identities is None else None
            sender_channels = identities.senders.keys() if identities is not None else body.allowed_users.keys()
            github_channels = await github_channel_ids(db, workspace_id)
            source_channels = {source.channel_id for source in body.sources}
            if identities is not None and any(
                channel not in source_channels and ("*" not in source_channels or channel in github_channels)
                for channel in sender_channels
            ):
                raise ServiceError(
                    "invalid_argument",
                    "Choose a source covering every sender mapping account.",
                    {"field": "sender_mapping_account"},
                )
            if body.enabled and any(
                (source.channel_id in github_channels or source.kind in GITHUB_KINDS)
                and (source.repository is None or not body.sender_ids(source.channel_id))
                for source in body.sources
            ):
                raise ServiceError(
                    "invalid_argument",
                    "Set the GitHub repositories in Sources and enter specific GitHub senders.",
                    {"field": "repository"},
                )
            for channel_id in github_channels:
                users = body.sender_ids(channel_id) or ()
                if any(not re.fullmatch(LOGIN_PATTERN, user) for user in users) or (
                    identities is not None and len({user.lower() for user in users}) != len(users)
                ):
                    raise ServiceError(
                        "invalid_argument", "Enter distinct, valid GitHub usernames.", {"field": "allowed_users"}
                    )
            validate_route(body, routes, route_id, github_channels)
            for channel_id in source_channels | sender_channels:
                if channel_id == "*":
                    if channel_id in sender_channels:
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
                and previous.principal_id == legacy_principal
                and previous.sender_identities == identities
                and previous.execution_verbs == execution_verbs
                and (
                    identities is None
                    or {(s.address, s.mentions_only) for s in previous.sources}
                    == {(s.address, s.mentions_only) for s in body.sources}
                )
                else new_object_id("chbind")
            )
            route = Route(
                **body.model_dump(),
                id=route_id,
                binding_id=binding_id,
                principal_id=legacy_principal,
                execution_verbs=execution_verbs,
            )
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
                            "sender_identities",
                            "execution_verbs",
                            "mqtt_reply_topic",
                        }
                    ),
                    binding_id,
                    legacy_principal,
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
            await lock_routes(db, workspace_id)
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
            await lock_routes(db, workspace_id)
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
                        "SELECT id, app_id, workspace_id, organization_id FROM @qq_accounts WHERE id = ? AND app_secret = ? FOR SHARE",
                        (incoming.channel_id, generation),
                    )
                )
                .mappings()
                .first()
            )
            if account is None:
                return False
            context = None
            if isinstance(incoming, QQInbound) and (incoming.attachment_urls or incoming.event_reply_id):
                context = self.seal(
                    account["organization_id"],
                    "channels.qq_messages",
                    "context",
                    self.qq_message_key(incoming.channel_id, account["app_id"], incoming.id),
                    json.dumps({"urls": incoming.attachment_urls, "event_reply_id": incoming.event_reply_id}).encode(),
                )
            return await self._receive_message(db, account, incoming, context)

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
                    "UPDATE @weixin_accounts SET cursor = ? WHERE id = ? AND bot_id = ? AND credentials = ?",
                    (cursor, channel_id, account["app_id"], account["credentials"]),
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
                await self._receive_message(db, account, message, stored)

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
        return self._github_repositories(account, await self.routes(account["workspace_id"]))

    @staticmethod
    def _github_repositories(account: Record, routes: list[Route]) -> set[str]:
        return {
            source.repository.lower()
            for route in routes
            if route.enabled and (route.principal_id or route.sender_identities) and route.sender_ids(account["id"])
            for source in route.sources
            if source.channel_id == account["id"] and source.repository
        }

    async def receive_webhook(self, db: QuerySession, account: Record, message: ChannelMessage) -> bool:
        routes = await read_routes(db, account["workspace_id"])
        if message.conversation_id.rpartition("#")[0].lower() not in self._github_repositories(account, routes):
            return False
        return await self._receive_message(db, account, message, None)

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
            current = await db.execute(
                "SELECT id FROM @github_accounts WHERE id = ? AND app_id = ? AND credentials = ? FOR SHARE",
                (account["id"], account["app_id"], account["credentials"]),
            )
            if current.first() is not None:
                await self._receive_message(db, account, message, None)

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
        channel_id = account["id"]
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
                await self._receive_message(db, account, message, private)
            if cursor is not None:
                await db.execute("UPDATE @connector_accounts SET cursor = ? WHERE id = ?", (cursor, channel_id))
