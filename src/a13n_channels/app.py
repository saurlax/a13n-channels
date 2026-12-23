"""Workspace channel management and outbound listeners."""

import asyncio
import hmac
import json
import logging
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from typing import Annotated

import httpx
import jwt
from a13n_service.app_definitions import AppDefinition, OrganizationSweep
from a13n_service.app_plugins import Frontend
from a13n_service.app_sdk import is_app_enabled
from a13n_service.infra.db import short_session
from a13n_service.infra.errors import ServiceError, not_found
from a13n_service.infra.ids import new_object_id
from a13n_service.resources.agents import service as agents
from a13n_service.runs import threads
from a13n_service.runs.runtime import Runtime
from a13n_service.tenancy.access import WorkspaceScope, workspace_scope
from a13n_service.tenancy.app_plugins import app_router, app_webhook_router, policy
from a13n_service.tenancy.authorize import authorize
from a13n_service.tenancy.requests import Actor, CurrentRuntime, WorkspaceId
from a13n_service.tenancy.tables import OrganizationRow, WorkspaceRow
from fastapi import Query, Request, Response
from pydantic import BaseModel, ConfigDict, Field, SecretStr, StringConstraints
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from websockets.exceptions import WebSocketException

from a13n_channels.accounts import Accounts
from a13n_channels.channels.adapter import ChannelError, Connection
from a13n_channels.channels.github import (
    GITHUB_KINDS,
    GITHUB_WEBHOOK_EVENTS,
    GitHubBind,
    GitHubConnection,
    GitHubCredentials,
    GitHubPlatform,
    stamp,
)
from a13n_channels.channels.mqtt import MQTTConnection
from a13n_channels.channels.qq import (
    QQ_CONVERSATION_KINDS,
    AppId,
    ChannelId,
    QQAccount,
    QQConnection,
    QQCreate,
    QQRejected,
    QQSecret,
)
from a13n_channels.channels.qq_content import QQReply, QQRichContent, outbound_text, validate_rich
from a13n_channels.channels.qq_pairing import LoginId, QQScan, QQScanCredentials, QQScans, QQScanSave, QQScanStatus
from a13n_channels.channels.registry import ADAPTERS
from a13n_channels.channels.weixin import (
    WEIXIN_CONVERSATION_KIND,
    LoginRequired,
    Pairing,
    PairingPoll,
    PairingResult,
    PairingSave,
    WeixinConnection,
    WeixinCreate,
    poll_pairing,
    start_pairing,
)
from a13n_channels.connector_accounts import ConnectorDescription, ConnectorInput, save_account
from a13n_channels.conversations import (
    ConversationList,
    ConversationTranscript,
    conversation_messages,
    decode_conversation_cursor,
    list_conversations,
)
from a13n_channels.database import APP_ID, Record, database
from a13n_channels.delivery import DELIVERY_SWEEP_TIMEOUT, Deliveries
from a13n_channels.identities import authorize_identities, list_identities
from a13n_channels.listeners import CLOSE_MARGIN_SECONDS, LEASE_SECONDS, RENEW_SECONDS, Lease, Listener
from a13n_channels.messages import ChannelMessage, TextReply, message_from_row
from a13n_channels.routing import RouteInput
from a13n_channels.tools import DELIVERY_FACTORY_KEY, FACTORY_KEY, ChannelToolFactory

log = logging.getLogger(__name__)
GITHUB_WEBHOOK_LIMIT = 2 * 1024 * 1024
LEGACY_CONVERSATION_KINDS = {
    "qq": QQ_CONVERSATION_KINDS,
    "weixin": (WEIXIN_CONVERSATION_KIND,),
    "github": GITHUB_KINDS,
    "github_app": GITHUB_KINDS,
}


class QQEdit(BaseModel):
    model_config = ConfigDict(extra="forbid")

    app_id: AppId | None = None
    app_secret: SecretStr | None = Field(default=None, min_length=1, max_length=4096)


class QQAccounts(BaseModel):
    configured: bool
    accounts: list[QQAccount]


class ChannelAccount(BaseModel):
    id: str
    platform: str
    name: str
    account_id: str | None
    state: str
    conversation_kinds: tuple[str, ...]


class ChannelList(BaseModel):
    configured: bool
    accounts: list[ChannelAccount]
    qq_scan_available: bool = False
    connectors: list[ConnectorDescription] = Field(default_factory=list)


class ChannelRename(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=80)]


class ChannelsRuntime:
    def __init__(self, runtime: Runtime, store: Accounts, http: httpx.AsyncClient):
        self.host = runtime
        self.store = store
        self.http = http
        self.members: dict[str, Listener] = {}
        self.supervisor: asyncio.Task | None = None
        self.connectors: dict[str, tuple[str, Connection]] = {}
        self.status: dict[str, str] = {}
        self.changed = asyncio.Event()
        self.pairings: dict[str | tuple[str, str, str], Pairing] = {}
        self.qq_scans = QQScans()
        self.qq_probes: set[str] = set()
        self.deliveries = Deliveries(store, runtime, self.send_reply)
        self.replies = self.deliveries.replies

    def view(self, row: Record, state: str | None = None) -> QQAccount:
        return QQAccount(
            id=row["id"], name=row["name"], app_id=row["app_id"], state=self.status.get(row["id"], state or "inactive")
        )

    async def _enabled_accounts(self) -> dict[str, Record]:
        rows = await self.store.query("""
            SELECT * FROM @channel_accounts WHERE generation IS NOT NULL
        """)
        if not rows:
            return {}
        statement = (
            select(WorkspaceRow.id, WorkspaceRow.organization_id, OrganizationRow.settings)
            .join(OrganizationRow, OrganizationRow.id == WorkspaceRow.organization_id)
            .where(WorkspaceRow.id.in_({row["workspace_id"] for row in rows}), WorkspaceRow.archived_at.is_(None))
        )
        async with short_session(self.host.storage) as session:
            scopes = {
                (ws, org)
                for ws, org, settings in (await session.execute(statement)).all()
                if APP_ID in policy(settings).enabled
            }
        return {row["id"]: row for row in rows if (row["workspace_id"], row["organization_id"]) in scopes}

    async def _listener_accounts(self) -> dict[str, Record]:
        accounts = await self._enabled_accounts()
        return {key: row for key, row in accounts.items() if row["platform"] != "github_app"}

    def start_listener_supervisor(self) -> None:
        # Only the Service organization sweep calls this, on control and all processes.
        if self.supervisor is None or self.supervisor.done():
            self.supervisor = self.host.tasks.start(self.serve(), name="channels-listeners", service=True)

    async def stop_listener(self, member: Listener) -> None:
        channel_id = member.lease.channel_id
        member.deadline.cancel()
        member.task.cancel()
        await asyncio.gather(member.task, return_exceptions=True)
        self.members.pop(channel_id, None)
        self.connectors.pop(channel_id, None)
        self.status.pop(channel_id, None)
        try:
            await self.store.release_listener(member.lease)
        except SQLAlchemyError:
            log.warning("Could not release the listener for %s", channel_id)

    async def serve(self) -> None:
        loop = asyncio.get_running_loop()
        try:
            while True:
                self.changed.clear()
                try:
                    desired = await self._listener_accounts()
                    mqtt_workspaces = {row["workspace_id"] for row in desired.values() if row["platform"] == "mqtt"}
                    subscriptions = await self.store.mqtt_subscriptions(mqtt_workspaces) if mqtt_workspaces else {}
                    for channel_id, member in list(self.members.items()):
                        row = desired.get(channel_id)
                        connector = self.connectors.get(channel_id)
                        connection = connector[1] if connector else None
                        filters_changed = isinstance(connection, MQTTConnection) and (
                            connection.subscriptions
                            != connection.subscription_filters(subscriptions.get(channel_id, set()))
                        )
                        state = self.status[channel_id]
                        checked_at = loop.time()
                        if (
                            row is None
                            or member.generation != row["generation"]
                            or filters_changed
                            or (member.task.done() and state not in {"login_required", "inactive"})
                            or not await self.store.renew_listener(member.lease, state)
                        ):
                            await self.stop_listener(member)
                        else:
                            member.renewed(checked_at)
                    for channel_id, row in desired.items():
                        if channel_id in self.members:
                            continue
                        lease = Lease.new(channel_id)
                        checked_at = loop.time()
                        if not await self.store.acquire_listener(lease):
                            continue
                        try:
                            task = self._listen(row, lease, subscriptions.get(channel_id, set()))
                        except (ServiceError, ChannelError):
                            self.status[channel_id] = "error"
                            await self.store.renew_listener(lease, "error")
                            continue
                        deadline = loop.call_at(checked_at + LEASE_SECONDS - CLOSE_MARGIN_SECONDS, task.cancel)
                        self.members[channel_id] = Listener(lease, row["generation"], task, deadline)
                except SQLAlchemyError:
                    log.warning("Could not reconcile Channels listeners")
                await self.qq_scans.expire()
                now = loop.time()
                self.pairings = {key: item for key, item in self.pairings.items() if item.expires > now}
                try:
                    await asyncio.wait_for(self.changed.wait(), timeout=RENEW_SECONDS)
                except TimeoutError:
                    pass
        finally:
            await asyncio.gather(*(self.stop_listener(member) for member in list(self.members.values())))

    def _listen(self, row: Record, lease: Lease, subscriptions: set[str] | None = None) -> asyncio.Task:
        channel_id = row["id"]
        ready = asyncio.Event()

        def status(state: str) -> None:
            self.status[channel_id] = state
            if state == "connected":
                ready.set()
            else:
                ready.clear()

        if row["platform"] == "qq":
            qq = QQConnection(self.http, channel_id, self.store.credentials(row))

            async def receive(message: ChannelMessage) -> bool:
                return await self.store.receive(message, row["generation"], lease=lease)

            work = qq.listen(receive, status)
        elif row["platform"] == "weixin":
            weixin = WeixinConnection(self.http, channel_id, self.store.weixin_credentials(row))

            async def ingest(cursor: str, messages: list[tuple[ChannelMessage, str]]) -> None:
                await self.store.receive_weixin(row, cursor, messages, lease=lease)

            work = weixin.listen(row["cursor"], ingest, status)
        elif row["platform"] in ADAPTERS:
            adapter = ADAPTERS[row["platform"]]
            connection = adapter.connect(self.http, channel_id, row["app_id"], self.store.connector_credentials(row))
            if isinstance(connection, MQTTConnection):
                connection.subscriptions = connection.subscription_filters(subscriptions or set())

            async def ingest_connector(
                message: ChannelMessage | None, *, cursor: str | None = None, context: dict[str, str] | None = None
            ) -> None:
                await self.store.receive_connector(row, message, cursor, context, lease=lease)

            self.connectors[channel_id] = (row["generation"], connection)
            work = connection.listen(row["cursor"], ingest_connector, status)
            if adapter.reply_requires_listener:
                work = self.replies.with_listener(
                    lease,
                    row,
                    work,
                    ready,
                    lambda message_id, text: self.send_reply(row, message_id, text, listener_connection=connection),
                )
        else:
            binding = self.store.github_credentials(row)

            async def ingest_github(message: ChannelMessage | None, cursor: str | None) -> None:
                await self.store.receive_github(row, message, cursor, lease=lease)

            async def repositories() -> set[str]:
                return await self.store.github_repositories(row)

            work = GitHubConnection(self.http, channel_id, binding).listen(
                binding, row["cursor"], repositories, ingest_github, status
            )
        status("connecting")
        return self.host.tasks.start(work, name=f"channels-{channel_id}")

    async def send_reply(
        self,
        account: Record,
        message_id: str,
        text: str | None,
        *,
        rich: QQRichContent | None = None,
        data: bytes | None = None,
        reference_id: str | None = None,
        mqtt_reply_topic: str | None = None,
        listener_connection: Connection | None = None,
    ) -> str:
        channel_id = account["id"]
        if account["platform"] == "qq":
            credentials = self.store.credentials(account)
            source = await self.store.query(
                """WITH source AS (
                       SELECT * FROM @channel_messages
                       WHERE workspace_id = ? AND channel_id = ? AND account_id = ?
                         AND direction = 'incoming' AND external_message_id = ?
                       FOR KEY SHARE
                   ), claim AS (
                       INSERT INTO @channel_message_contexts AS current (message_id, reply_sequence)
                       SELECT id, 1 FROM source
                       ON CONFLICT (message_id) DO UPDATE SET reply_sequence = current.reply_sequence + 1
                       RETURNING message_id, context, reply_sequence
                   )
                   SELECT source.*, claim.context, claim.reply_sequence FROM source JOIN claim ON source.id = claim.message_id""",
                account["workspace_id"],
                channel_id,
                credentials.app_id,
                message_id,
            )
            if not source:
                raise not_found("qq_message", message_id)
            stored = source[0]
            incoming = message_from_row(stored)
            event_reply_id = None
            if stored["context"]:
                context = self.store.qq_message_context(account, message_id, stored["context"])
                event_reply_id = context["event_reply_id"]
            connection = QQConnection(self.http, channel_id, credentials)
            try:
                validate_rich(incoming.kind, text, rich)
            except ValueError as error:
                raise ServiceError("invalid_argument", str(error)) from None
            try:
                if rich is None and reference_id is None and event_reply_id is None:
                    return await connection.reply(incoming, text, source[0]["reply_sequence"])
                return await connection.reply(
                    incoming,
                    text,
                    source[0]["reply_sequence"],
                    rich=rich,
                    data=data,
                    reference_id=reference_id,
                    event_reply_id=event_reply_id,
                )
            except httpx.HTTPStatusError as error:
                if 400 <= error.response.status_code < 500 and error.response.status_code != 408:
                    raise ServiceError(
                        "invalid_argument", "QQ rejected the reply. Check message expiry and bot permissions."
                    ) from None
                raise ServiceError("unavailable", "QQ did not confirm the reply.") from None
            except QQRejected as error:
                raise ServiceError("invalid_argument", str(error)) from None
            except (httpx.HTTPError, ValueError, KeyError, TypeError):
                raise ServiceError("unavailable", "QQ did not confirm the reply.") from None

        if text is None or rich is not None or reference_id is not None:
            raise ServiceError("invalid_argument", "This channel supports text replies.")

        if account["platform"] in ADAPTERS:
            rows = await self.store.query(
                """SELECT message.*, private.context FROM @channel_messages AS message
                   JOIN @connector_accounts AS account ON account.id = message.channel_id
                       AND account.workspace_id = message.workspace_id AND account.app_id = message.account_id
                   LEFT JOIN @channel_message_contexts private ON private.message_id = message.id
                   WHERE message.workspace_id = ? AND message.channel_id = ? AND message.account_id = ?
                     AND message.direction = 'incoming' AND message.external_message_id = ? AND account.credentials = ?""",
                account["workspace_id"],
                channel_id,
                account["app_id"],
                message_id,
                account["generation"],
            )
            if not rows:
                raise not_found("channel_message", message_id)
            adapter = ADAPTERS[account["platform"]]
            if adapter.reply_requires_listener and listener_connection is None:
                raise ServiceError("unavailable", "This reply requires the channel listener.")
            private = rows[0]["context"]
            context = (
                json.loads(
                    self.store.unseal(
                        account["organization_id"],
                        "channels.connector_messages",
                        "context",
                        f"{channel_id}:{message_id}",
                        private,
                    )
                )
                if private
                else {}
            )
            try:
                connection = listener_connection or adapter.connect(
                    self.http, channel_id, account["app_id"], self.store.connector_credentials(account)
                )
                message = message_from_row(rows[0])
                if isinstance(connection, MQTTConnection):
                    return await connection.reply(message, text, context, reply_topic=mqtt_reply_topic)
                return await connection.reply(message, text, context)
            except ChannelError as error:
                raise ServiceError("unavailable" if error.retryable else "invalid_argument", str(error)) from None
            except (httpx.HTTPError, OSError, TimeoutError, ValueError, KeyError, TypeError, WebSocketException):
                raise ServiceError("unavailable", "The connector did not confirm delivery.") from None

        if account["platform"] in {"github", "github_app"}:
            incoming = await self.store.source_message(account, message_id)
            if incoming is None:
                raise not_found("github_message", message_id)
            binding = self.store.github_credentials(account)
            try:
                return await GitHubConnection(self.http, channel_id, binding).reply(incoming, text)
            except httpx.HTTPStatusError as error:
                if error.response.status_code < 500:
                    raise ServiceError(
                        "invalid_argument", "GitHub rejected the comment. Check repository permissions."
                    ) from None
                raise ServiceError("unavailable", "GitHub did not confirm the comment.") from None
            except (httpx.HTTPError, jwt.PyJWTError, ValueError, KeyError, TypeError):
                raise ServiceError("unavailable", "GitHub did not confirm the comment.") from None

        source = await self.store.source_row(account, message_id, private=True)
        if not source:
            raise not_found("weixin_message", message_id)
        if not account["credentials"] or not source["context"]:
            raise ServiceError("invalid_argument", "Pair the bot and choose a message with a reply context.")
        incoming = message_from_row(source)
        context = self.store.unseal(
            account["organization_id"],
            "channels.weixin_messages",
            "context",
            f"{channel_id}:{incoming.id}",
            source["context"],
        ).decode()
        connection = WeixinConnection(self.http, channel_id, self.store.weixin_credentials(account))
        try:
            return await connection.reply(incoming, text, context, new_object_id("wxmsg"))
        except LoginRequired:
            raise ServiceError("invalid_argument", "Weixin session expired. Pair the bot again.") from None
        except (httpx.HTTPError, ValueError, KeyError, TypeError):
            raise ServiceError("unavailable", "Weixin did not confirm the reply.") from None

    def channel_view(self, row: Record, state: str | None = None) -> ChannelAccount:
        default = "login_required" if row["platform"] == "weixin" and not row["account_id"] else "inactive"
        if row["platform"] == "github_app":
            state = "webhook" if row["webhook_configured"] else "webhook_required"
        return ChannelAccount(
            id=row["id"],
            platform=row["platform"],
            name=row["name"],
            account_id=row["account_id"],
            state=self.status.get(row["id"], state or default),
            conversation_kinds=(
                ADAPTERS[row["platform"]].kinds
                if row["platform"] in ADAPTERS
                else LEGACY_CONVERSATION_KINDS[row["platform"]]
            ),
        )


def definition() -> AppDefinition:
    router = app_router(APP_ID)
    webhooks = app_webhook_router(APP_ID)
    channels: ChannelsRuntime | None = None

    @asynccontextmanager
    async def open_channels(runtime: Runtime) -> AsyncIterator[None]:
        nonlocal channels
        store = Accounts(runtime.storage, runtime.keys)
        async with httpx.AsyncClient(timeout=15, follow_redirects=False, trust_env=False) as http:
            active = ChannelsRuntime(runtime, store, http)
            factories = [runtime.plugins.require(key) for key in (FACTORY_KEY, DELIVERY_FACTORY_KEY)]
            for factory in factories:
                assert isinstance(factory, ChannelToolFactory)
                factory.channels = active
            channels = active
            try:
                yield
            finally:
                for factory in factories:
                    factory.channels = None
                channels = None
                if active.supervisor is not None:
                    active.supervisor.cancel()
                    await asyncio.gather(active.supervisor, return_exceptions=True)
                await active.qq_scans.close()

    async def startup(runtime: Runtime, stack: AsyncExitStack) -> None:
        await stack.enter_async_context(open_channels(runtime))

    async def sweep_deliveries(_runtime: Runtime, organization_id: str) -> None:
        if channels is not None:
            channels.start_listener_supervisor()
            await channels.replies.expire(organization_id)
            await channels.deliveries.sweep(organization_id)

    def require_channels() -> ChannelsRuntime:
        if channels is None:
            raise ServiceError("unavailable", "Channels is unavailable.")
        return channels

    async def writable_scope(runtime: Runtime, actor: Actor, workspace_id: str) -> WorkspaceScope:
        async with short_session(runtime.storage) as session:
            return await workspace_scope(session, actor, workspace_id, "write")

    @router.get("/accounts", name="list_channel_accounts")
    async def list_channels(workspace_id: WorkspaceId) -> ChannelList:
        if channels is None:
            return ChannelList(configured=False, accounts=[])
        rows = await channels.store.query(
            """SELECT channel_accounts.id, channel_accounts.name, channel_accounts.app_id AS account_id,
                      channel_accounts.platform, g.webhook_secret IS NOT NULL AS webhook_configured
               FROM @channel_accounts LEFT JOIN @github_accounts g USING (id, workspace_id)
               WHERE workspace_id = ? ORDER BY channel_accounts.name, channel_accounts.id""",
            workspace_id,
        )
        states = await channels.store.listener_states(workspace_id)
        return ChannelList(
            configured=True,
            accounts=[channels.channel_view(row, states.get(row["id"])) for row in rows],
            qq_scan_available=True,
            connectors=[
                ConnectorDescription(key=item.key, label=item.label, label_zh=item.label_zh, fields=item.fields)
                for item in ADAPTERS.values()
            ],
        )

    @router.patch("/accounts/{channel_id}", name="rename_channel_account")
    async def rename_channel(
        channel_id: ChannelId, body: ChannelRename, runtime: CurrentRuntime, actor: Actor, workspace_id: WorkspaceId
    ) -> ChannelRename:
        await writable_scope(runtime, actor, workspace_id)
        active = require_channels()
        if not await active.store.rename(workspace_id, channel_id, body.name):
            raise not_found("channel", channel_id)
        return body

    @router.get("/conversations", name="list_channel_conversations")
    async def list_channel_conversations(
        workspace_id: WorkspaceId,
        limit: Annotated[int, Query(ge=1, le=200)] = 100,
        cursor: Annotated[str | None, Query(max_length=256)] = None,
    ) -> ConversationList:
        before = decode_conversation_cursor(cursor)
        if channels is None:
            return ConversationList(configured=False, conversations=[])
        return await list_conversations(channels.store, workspace_id, limit, before)

    @router.get("/conversations/messages", name="list_conversation_messages")
    async def list_conversation_messages(
        workspace_id: WorkspaceId,
        channel_id: ChannelId,
        kind: Annotated[str, Query(min_length=1, max_length=32)],
        conversation_id: Annotated[str, Query(min_length=1, max_length=512)],
        limit: Annotated[int, Query(ge=1, le=200)] = 100,
        before: Annotated[int | None, Query(gt=0, le=2**63 - 1)] = None,
        account_id: Annotated[str | None, Query(min_length=1, max_length=256)] = None,
    ) -> ConversationTranscript:
        return await conversation_messages(
            require_channels().store, workspace_id, channel_id, kind, conversation_id, limit, before, account_id
        )

    @router.post("/connectors/{platform}/accounts", status_code=201)
    async def add_connector(
        platform: str, body: ConnectorInput, runtime: CurrentRuntime, actor: Actor, workspace_id: WorkspaceId
    ) -> ChannelAccount:
        scope = await writable_scope(runtime, actor, workspace_id)
        adapter = ADAPTERS.get(platform)
        if adapter is None:
            raise not_found("connector", platform)
        active = require_channels()
        return active.channel_view(await save_account(active, scope, adapter, body, None))

    @router.patch("/connectors/{platform}/accounts/{channel_id}")
    async def edit_connector(
        platform: str,
        channel_id: ChannelId,
        body: ConnectorInput,
        runtime: CurrentRuntime,
        actor: Actor,
        workspace_id: WorkspaceId,
    ) -> ChannelAccount:
        scope = await writable_scope(runtime, actor, workspace_id)
        adapter = ADAPTERS.get(platform)
        if adapter is None:
            raise not_found("connector", platform)
        active = require_channels()
        return active.channel_view(await save_account(active, scope, adapter, body, channel_id))

    @router.delete("/connectors/{platform}/accounts/{channel_id}", status_code=204)
    async def delete_connector(
        platform: str, channel_id: ChannelId, runtime: CurrentRuntime, actor: Actor, workspace_id: WorkspaceId
    ) -> None:
        await writable_scope(runtime, actor, workspace_id)
        active = require_channels()
        rows = await active.store.query(
            "DELETE FROM @connector_accounts WHERE id = ? AND workspace_id = ? AND platform = ? RETURNING id",
            channel_id,
            workspace_id,
            platform,
        )
        if not rows:
            raise not_found("channel", channel_id)
        active.changed.set()

    @router.get("/routes", name="list_channel_routes")
    async def list_routes(workspace_id: WorkspaceId) -> dict:
        if channels is None:
            return {"configured": False, "routes": []}
        routes = await channels.store.routes(workspace_id)
        attention = {
            row["route_id"]: row["count"]
            for row in await channels.store.query(
                """SELECT route_id, count(*) AS count FROM @channel_deliveries
                   WHERE workspace_id = ? AND (status IN ('failed', 'unknown')
                       OR (status IN ('wake_queued', 'wake_submitted', 'queued', 'submitted') AND error IS NOT NULL))
                   GROUP BY route_id""",
                workspace_id,
            )
        }
        return {
            "configured": True,
            "routes": [
                {
                    **route.model_dump(exclude={"binding_id", "principal_id", "execution_verbs"}),
                    "attention": attention.get(route.id, 0),
                    "needs_authorization": route.principal_id is None and route.sender_identities is None,
                }
                for route in routes
            ],
        }

    @router.get("/route-identities", name="list_route_identities")
    async def route_identities(runtime: CurrentRuntime, actor: Actor, workspace_id: WorkspaceId) -> list[dict]:
        scope = await writable_scope(runtime, actor, workspace_id)
        return await list_identities(runtime, actor, scope)

    @router.get("/route-agents", name="list_route_agents")
    async def route_agents(
        runtime: CurrentRuntime,
        actor: Actor,
        workspace_id: WorkspaceId,
        cursor: str | None = None,
    ) -> dict:
        page = await agents.list_agents(
            runtime.storage,
            actor,
            workspace_id,
            labels=[],
            archived=False,
            limit=100,
            cursor=cursor,
        )
        return {
            "items": [{"id": agent.id, "name": agent.name} for agent in page.items if agent.default_revision_id],
            "next_cursor": page.next_cursor,
        }

    @router.get("/route-sources", name="list_route_sources")
    async def route_sources(workspace_id: WorkspaceId, channel_id: ChannelId, kind: str) -> list[dict[str, str]]:
        active = require_channels()
        rows = await active.store.query(
            """SELECT conversation.conversation_id AS id FROM @channel_conversations conversation
               JOIN @channel_accounts ON channel_accounts.id = conversation.channel_id
                AND channel_accounts.app_id = conversation.account_id AND channel_accounts.workspace_id = conversation.workspace_id
               WHERE conversation.workspace_id = ? AND conversation.channel_id = ? AND conversation.kind = ?
               ORDER BY conversation.latest_sequence DESC LIMIT 100""",
            workspace_id,
            channel_id,
            kind,
        )
        return [{"id": row["id"]} for row in rows]

    async def save_route(
        body: RouteInput,
        runtime: CurrentRuntime,
        actor: Actor,
        workspace_id: str,
        route_id: str,
        *,
        create: bool,
    ) -> dict:
        scope = await writable_scope(runtime, actor, workspace_id)
        active = require_channels()
        authorize(actor, scope, "run")
        if create and body.sender_identities is None:
            raise ServiceError(
                "invalid_argument", "Choose execution identities for this route.", {"field": "sender_identities"}
            )
        execution_verbs = (
            await authorize_identities(runtime, actor, scope, body.sender_identities.principals)
            if body.sender_identities is not None
            else {}
        )
        agent = await agents.get_agent(runtime.storage, actor, scope.workspace_id, body.agent_id)
        if agent.archived_at or not agent.default_revision_id:
            raise ServiceError("invalid_argument", "Choose a published Agent in this workspace.")
        if body.wake_agent_id:
            try:
                wake_agent = await agents.get_agent(runtime.storage, actor, scope.workspace_id, body.wake_agent_id)
            except ServiceError as error:
                if error.code != "not_found":
                    raise
                raise ServiceError(
                    "invalid_argument", "Choose a wake Agent in this workspace.", {"field": "wake_agent_id"}
                ) from error
            if wake_agent.archived_at or not wake_agent.default_revision_id:
                raise ServiceError("invalid_argument", "Choose a published wake Agent.", {"field": "wake_agent_id"})
        if body.fixed_thread_id:
            try:
                thread = await threads.get(runtime.storage, actor, scope.workspace_id, body.fixed_thread_id)
            except ServiceError as error:
                if error.code != "not_found":
                    raise
                raise ServiceError(
                    "invalid_argument", "Choose a Thread in this workspace.", {"field": "fixed_thread_id"}
                ) from error
            if thread.archived_at or thread.purpose != "conversation":
                raise ServiceError(
                    "invalid_argument", "Choose an active conversation Thread.", {"field": "fixed_thread_id"}
                )
        route = await active.store.save_route(
            scope.workspace_id, route_id, body, principal_id=actor.id, create=create, execution_verbs=execution_verbs
        )
        active.changed.set()
        return route.model_dump(exclude={"binding_id", "principal_id", "execution_verbs"})

    @router.post("/routes", name="add_channel_route", status_code=201)
    async def add_route(body: RouteInput, runtime: CurrentRuntime, actor: Actor, workspace_id: WorkspaceId) -> dict:
        return await save_route(body, runtime, actor, workspace_id, new_object_id("chroute"), create=True)

    @router.post("/routes/{route_id}/reset-conversations", name="reset_channel_conversations", status_code=204)
    async def reset_conversations(
        route_id: ChannelId, runtime: CurrentRuntime, actor: Actor, workspace_id: WorkspaceId
    ) -> None:
        scope = await writable_scope(runtime, actor, workspace_id)
        authorize(actor, scope, "run")
        await require_channels().store.reset_conversations(scope.workspace_id, route_id)

    @router.put("/routes/{route_id}", name="update_channel_route")
    async def edit_route(
        route_id: ChannelId,
        body: RouteInput,
        runtime: CurrentRuntime,
        actor: Actor,
        workspace_id: WorkspaceId,
    ) -> dict:
        return await save_route(body, runtime, actor, workspace_id, route_id, create=False)

    @router.delete("/routes/{route_id}", name="delete_channel_route", status_code=204)
    async def delete_route(
        route_id: ChannelId, runtime: CurrentRuntime, actor: Actor, workspace_id: WorkspaceId
    ) -> None:
        scope = await writable_scope(runtime, actor, workspace_id)
        active = require_channels()
        await active.store.delete_route(scope.workspace_id, route_id)
        active.changed.set()

    @webhooks.post("/github-app/{channel_id}", status_code=202, response_class=Response)
    async def github_webhook(channel_id: ChannelId, request: Request) -> Response:
        active = require_channels()
        signature = request.headers.get("x-hub-signature-256", "")
        if not signature.startswith("sha256="):
            return Response(status_code=401)
        try:
            length = int(request.headers.get("content-length", "0"))
        except ValueError:
            return Response(status_code=400)
        if length > GITHUB_WEBHOOK_LIMIT:
            return Response(status_code=413, headers={"Connection": "close"})
        raw = bytearray()
        async for chunk in request.stream():
            if len(raw) + len(chunk) > GITHUB_WEBHOOK_LIMIT:
                return Response(status_code=413, headers={"Connection": "close"})
            raw.extend(chunk)
        async with active.store.transaction() as db:
            result = await db.execute(
                """SELECT * FROM @github_accounts WHERE id = ? AND platform = 'github_app'
                   AND webhook_secret IS NOT NULL FOR SHARE""",
                (channel_id,),
            )
            account = result.mappings().first()
            if account is None:
                return Response(status_code=404)
            org, workspace = account["organization_id"], account["workspace_id"]
            secret = active.store.unseal(
                org, "channels.github_accounts", "webhook_secret", channel_id, account["webhook_secret"]
            )
            expected = "sha256=" + hmac.digest(secret, raw, "sha256").hex()
            if not hmac.compare_digest(signature.encode(), expected.encode()):
                return Response(status_code=401)
            target = await db.session.get(WorkspaceRow, workspace)
            if (
                target is None
                or target.archived_at is not None
                or not await is_app_enabled(
                    db.session, active.host, APP_ID, workspace_id=workspace, organization_id=org
                )
            ):
                return Response(status_code=404)
            binding = active.store.github_credentials(account)
            event = request.headers.get("x-github-event")
            try:
                payload = json.loads(raw.decode())
                if not event or not isinstance(payload, dict):
                    return Response(status_code=400)
                handled = event in GITHUB_WEBHOOK_EVENTS
                if handled or "installation" in payload:
                    installation = payload.get("installation")
                    if (
                        not isinstance(installation, dict)
                        or type(installation.get("id")) is not int
                        or str(installation["id"]) != binding.installation_id
                    ):
                        return Response(status_code=403)
                if not handled:
                    return Response(status_code=204)
                connection = GitHubConnection(active.http, channel_id, binding)
                message = connection.webhook_message(binding, event, payload)
            except (ValueError, TypeError, AttributeError, KeyError, RecursionError):
                return Response(status_code=400)
            if message is None:
                return Response(status_code=204)
            stored = await active.store.receive_webhook(db, account, message)
        return Response(status_code=202 if stored else 204)

    async def save_github(platform, body, runtime, actor, workspace_id, channel_id=None):
        scope = await writable_scope(runtime, actor, workspace_id)
        active = require_channels()
        if bool(body.token) != (platform == "github"):
            raise ServiceError("invalid_argument", "Credentials must match the GitHub channel type.")
        previous = None
        if channel_id:
            rows = await active.store.query(
                "SELECT * FROM @github_accounts WHERE id = ? AND workspace_id = ? AND platform = ?",
                channel_id,
                workspace_id,
                platform,
            )
            if not rows:
                raise not_found("github_channel", channel_id)
            previous = rows[0]
        else:
            channel_id = new_object_id("gh")
            if not body.name or not body.name.strip():
                raise ServiceError("invalid_argument", "Enter a channel name.")
        webhook_secret = previous["webhook_secret"] if previous else None
        if body.webhook_secret is not None:
            if platform != "github_app":
                raise ServiceError("invalid_argument", "Webhook secrets require a GitHub App.")
            webhook_secret = active.store.seal(
                scope.organization_id,
                "channels.github_accounts",
                "webhook_secret",
                channel_id,
                body.webhook_secret.get_secret_value().encode(),
            )
        if platform == "github_app" and not webhook_secret:
            raise ServiceError("invalid_argument", "Enter a GitHub App webhook secret.")
        fields = body.model_dump(exclude={"name", "webhook_secret"}, exclude_none=True)
        if previous and platform == "github_app":
            stored = active.store.github_credentials(previous)
            if (body.app_id is not None and body.app_id != stored.app_id) or (
                body.installation_id is not None and body.installation_id != stored.installation_id
            ):
                raise ServiceError("invalid_argument", "Use a new channel for a different GitHub identity.")
            fields = stored.model_dump(exclude={"login", "identity"}) | fields
        try:
            supplied = GitHubCredentials.model_validate(fields)
            binding = await GitHubConnection(active.http, channel_id, supplied).bind()
        except (httpx.HTTPError, jwt.PyJWTError, ValueError, KeyError, TypeError):
            raise ServiceError("invalid_argument", "Check the GitHub credentials and installation access.") from None
        if previous and previous["app_id"] != binding.identity:
            raise ServiceError("invalid_argument", "Use a new channel for a different GitHub identity.")
        payload = binding.model_dump(mode="json", exclude={"token", "private_key"}, exclude_none=True)
        if binding.token:
            payload["token"] = binding.token.get_secret_value()
        if binding.private_key:
            payload["private_key"] = binding.private_key.get_secret_value()
        credentials = active.store.seal(
            scope.organization_id,
            "channels.github_accounts",
            "credentials",
            channel_id,
            json.dumps(payload).encode(),
        )
        try:
            if previous:
                rows = await active.store.query(
                    """UPDATE @github_accounts SET credentials = ?, cursor = ?, webhook_secret = ?
                       WHERE id = ? AND workspace_id = ? AND credentials = ?
                       RETURNING id, name, app_id AS account_id, platform,
                                 webhook_secret IS NOT NULL AS webhook_configured""",
                    credentials,
                    stamp(),
                    webhook_secret,
                    channel_id,
                    workspace_id,
                    previous["credentials"],
                )
                if not rows:
                    raise ServiceError("conflict", "The GitHub account changed. Reopen the editor and retry.")
            else:
                rows = await active.store.query(
                    """INSERT INTO @github_accounts
                          (id, organization_id, workspace_id, name, platform, app_id, credentials, cursor, webhook_secret)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                       RETURNING id, name, app_id AS account_id, platform,
                                 webhook_secret IS NOT NULL AS webhook_configured""",
                    channel_id,
                    scope.organization_id,
                    workspace_id,
                    body.name.strip(),
                    platform,
                    binding.identity,
                    credentials,
                    stamp(),
                    webhook_secret,
                )
        except IntegrityError:
            raise ServiceError("conflict", "This GitHub identity is already connected in the workspace.") from None
        active.changed.set()
        return active.channel_view(rows[0])

    @router.get("/qq/accounts", name="list_qq_accounts")
    async def accounts(workspace_id: WorkspaceId) -> QQAccounts:
        if channels is None:
            return QQAccounts(configured=False, accounts=[])
        rows = await channels.store.query(
            "SELECT * FROM @qq_accounts WHERE workspace_id = ? ORDER BY name, id", workspace_id
        )
        states = await channels.store.listener_states(workspace_id)
        return QQAccounts(configured=True, accounts=[channels.view(row, states.get(row["id"])) for row in rows])

    async def create_qq(active: ChannelsRuntime, scope: WorkspaceScope, body: QQCreate) -> QQAccount:
        if body.app_id in active.qq_probes:
            raise ServiceError("conflict", "Wait for the QQ connection test to finish before saving.")
        channel_id = new_object_id("qq")
        secret = active.store.encrypt(scope.organization_id, channel_id, body)
        try:
            rows = await active.store.query(
                "INSERT INTO @qq_accounts VALUES (?, ?, ?, ?, ?, ?, ?) RETURNING *",
                channel_id,
                scope.organization_id,
                scope.workspace_id,
                body.name,
                body.app_id,
                secret,
                body.qq_intents,
            )
        except IntegrityError:
            raise ServiceError("conflict", "This QQ AppID is already registered.") from None
        active.changed.set()
        return active.view(rows[0])

    @router.post("/qq/accounts", name="add_qq_account", status_code=201)
    async def add(body: QQCreate, runtime: CurrentRuntime, actor: Actor, workspace_id: WorkspaceId) -> QQAccount:
        scope = await writable_scope(runtime, actor, workspace_id)
        return await create_qq(require_channels(), scope, body)

    async def test_qq(
        active: ChannelsRuntime, credentials: QQScanCredentials, scope: WorkspaceScope, channel_id: str | None
    ) -> dict[str, bool]:
        app_id = credentials.app_id
        if app_id in active.qq_probes:
            raise ServiceError("conflict", "A connection test for this QQ bot is already running.")
        active.qq_probes.add(app_id)
        try:
            if channel_id is not None and not await active.store.query(
                "SELECT id FROM @qq_accounts WHERE id = ? AND workspace_id = ?", channel_id, scope.workspace_id
            ):
                raise not_found("qq_channel", channel_id)
            registered = await active.store.query("SELECT id FROM @qq_accounts WHERE app_id = ?", app_id)
            if registered and registered[0]["id"] != channel_id:
                raise ServiceError("conflict", "This QQ AppID is already registered.")
            probe = QQConnection(
                active.http,
                "qq_test",
                QQCreate(name="Connection test", app_id=app_id, app_secret=credentials.app_secret),
            )
            if registered:
                await probe.verify_credentials()
                if (await active.store.listener_states(scope.workspace_id)).get(
                    channel_id, active.status.get(channel_id)
                ) != "connected":
                    raise ServiceError("unavailable", "The current QQ listener is disconnected.")
            else:
                await probe.test_connection()
        except httpx.HTTPStatusError as error:
            raise ServiceError(
                "unavailable", f"QQ rejected the connection test (HTTP {error.response.status_code})."
            ) from None
        except (httpx.HTTPError, WebSocketException, OSError, ValueError, KeyError, TypeError):
            raise ServiceError("unavailable", "QQ did not confirm the WebSocket connection.") from None
        finally:
            active.qq_probes.remove(app_id)
        return {"connected": True}

    @router.post("/qq/test", name="test_manual_qq_connection")
    async def test_manual_qq(
        body: QQScanCredentials,
        runtime: CurrentRuntime,
        actor: Actor,
        workspace_id: WorkspaceId,
        channel_id: ChannelId | None = None,
    ) -> dict[str, bool]:
        scope = await writable_scope(runtime, actor, workspace_id)
        return await test_qq(require_channels(), body, scope, channel_id)

    @router.post("/qq/pair/{login_id}/test", name="test_scanned_qq_connection")
    async def test_scanned_qq(
        login_id: LoginId,
        runtime: CurrentRuntime,
        actor: Actor,
        workspace_id: WorkspaceId,
        channel_id: ChannelId | None = None,
    ) -> dict[str, bool]:
        scope = await writable_scope(runtime, actor, workspace_id)
        active = require_channels()
        login = active.qq_scans.find((workspace_id, actor.id), login_id)
        if login is None:
            raise not_found("qq_pairing", login_id)
        credentials = login.credentials
        if credentials is None:
            raise ServiceError("conflict", "Scan the QQ code and authorize the bot before testing.")
        return await test_qq(active, credentials, scope, channel_id)

    @router.post("/qq/pair", name="start_qq_pairing")
    async def begin_qq_scan(
        runtime: CurrentRuntime,
        actor: Actor,
        workspace_id: WorkspaceId,
    ) -> QQScanStatus:
        await writable_scope(runtime, actor, workspace_id)
        active = require_channels()
        key = (workspace_id, actor.id)
        scans = active.qq_scans
        previous = scans.sessions.get(key)
        login = QQScan(active.http)
        scans.sessions[key] = login
        try:
            if previous is not None:
                await previous.close()
            await asyncio.wait_for(login.ready.wait(), timeout=15)
        except TimeoutError:
            await scans.cancel(key, login)
            raise ServiceError("unavailable", "Tencent did not provide a QQ pairing QR code.") from None
        if scans.find(key, login.login_id) is None:
            return QQScanStatus(status="expired", login_id=login.login_id)
        return login.status()

    @router.get("/qq/pair/{login_id}", name="read_qq_pairing")
    async def read_qq_scan(
        login_id: LoginId,
        runtime: CurrentRuntime,
        actor: Actor,
        workspace_id: WorkspaceId,
    ) -> QQScanStatus:
        await writable_scope(runtime, actor, workspace_id)
        scans = require_channels().qq_scans
        login = scans.find((workspace_id, actor.id), login_id)
        if login is None:
            return QQScanStatus(status="expired", login_id=login_id)
        return login.status()

    @router.post("/qq/pair/{login_id}", name="save_qq_pairing", status_code=201)
    async def save_qq_scan(
        login_id: LoginId,
        body: QQScanSave,
        runtime: CurrentRuntime,
        actor: Actor,
        workspace_id: WorkspaceId,
    ) -> QQAccount:
        scope = await writable_scope(runtime, actor, workspace_id)
        active = require_channels()
        key = (workspace_id, actor.id)
        scans = active.qq_scans
        login = scans.find(key, login_id)
        if login is None:
            raise not_found("qq_pairing", login_id)
        async with login.lock:
            if scans.find(key, login_id) is not login:
                raise not_found("qq_pairing", login_id)
            credentials = login.credentials
            if credentials is None:
                raise ServiceError("conflict", "Scan the QQ code and authorize the bot before saving.")
            if body.channel_id is None:
                if body.name is None:
                    raise ServiceError("invalid_argument", "A name is required to add a QQ channel.")
                account = await create_qq(
                    active,
                    scope,
                    QQCreate(name=body.name, app_id=credentials.app_id, app_secret=credentials.app_secret),
                )
            else:
                if body.name is not None:
                    raise ServiceError("invalid_argument", "A channel name cannot be changed.")
                account = await update_qq(
                    active,
                    scope,
                    body.channel_id,
                    QQEdit(app_id=credentials.app_id, app_secret=credentials.app_secret),
                )
            await scans.cancel(key, login)
            return account

    @router.delete("/qq/pair/{login_id}", name="cancel_qq_pairing", status_code=204)
    async def cancel_qq_scan(
        login_id: LoginId,
        runtime: CurrentRuntime,
        actor: Actor,
        workspace_id: WorkspaceId,
    ) -> None:
        await writable_scope(runtime, actor, workspace_id)
        scans = require_channels().qq_scans
        key = (workspace_id, actor.id)
        if (login := scans.find(key, login_id)) is not None:
            await scans.cancel(key, login)

    async def update_qq(active: ChannelsRuntime, scope: WorkspaceScope, channel_id: str, body: QQEdit) -> QQAccount:
        rows = await active.store.query(
            "SELECT * FROM @qq_accounts WHERE id = ? AND workspace_id = ?", channel_id, scope.workspace_id
        )
        if not rows:
            raise not_found("qq_channel", channel_id)
        current = rows[0]
        app_id = body.app_id or current["app_id"]
        if app_id in active.qq_probes:
            raise ServiceError("conflict", "Wait for the QQ connection test to finish before saving.")
        if body.app_secret is None:
            if app_id != current["app_id"]:
                raise ServiceError("invalid_argument", "An AppSecret is required when changing AppID.")
            return active.view(current)
        if not body.app_secret.get_secret_value().isascii():
            raise ServiceError("invalid_argument", "QQ AppSecret must be ASCII.")
        secret = active.store.encrypt(scope.organization_id, channel_id, QQSecret(app_secret=body.app_secret))
        try:
            updated = await active.store.query(
                """UPDATE @qq_accounts SET app_id = ?, app_secret = ?
                   WHERE id = ? AND workspace_id = ? AND app_secret = ? RETURNING *""",
                app_id,
                secret,
                channel_id,
                scope.workspace_id,
                current["app_secret"],
            )
        except IntegrityError:
            raise ServiceError("conflict", "This QQ AppID is already registered.") from None
        if not updated:
            raise ServiceError("conflict", "The channel changed. Reopen it before editing.")
        active.changed.set()
        return active.view(updated[0])

    @router.patch("/qq/accounts/{channel_id}", name="update_qq_account")
    async def update(
        channel_id: ChannelId, body: QQEdit, runtime: CurrentRuntime, actor: Actor, workspace_id: WorkspaceId
    ) -> QQAccount:
        scope = await writable_scope(runtime, actor, workspace_id)
        return await update_qq(require_channels(), scope, channel_id, body)

    @router.delete("/qq/accounts/{channel_id}", name="delete_qq_account", status_code=204)
    async def delete(channel_id: ChannelId, runtime: CurrentRuntime, actor: Actor, workspace_id: WorkspaceId) -> None:
        await writable_scope(runtime, actor, workspace_id)
        active = require_channels()
        rows = await active.store.query(
            "DELETE FROM @qq_accounts WHERE id = ? AND workspace_id = ? RETURNING id",
            channel_id,
            workspace_id,
        )
        if not rows:
            raise not_found("qq_channel", channel_id)
        active.changed.set()

    @router.get("/qq/accounts/{channel_id}/messages", name="list_qq_messages")
    async def messages(channel_id: ChannelId, workspace_id: WorkspaceId) -> list[ChannelMessage]:
        active = require_channels()
        rows = await active.store.query(
            """SELECT message.* FROM @qq_accounts account LEFT JOIN @channel_messages message
                 ON account.id = message.channel_id AND account.app_id = message.account_id
                AND account.workspace_id = message.workspace_id AND message.direction = 'incoming'
               WHERE account.id = ? AND account.workspace_id = ? ORDER BY message.sequence DESC LIMIT 50""",
            channel_id,
            workspace_id,
        )
        if not rows:
            raise not_found("qq_channel", channel_id)
        return [message_from_row(row) for row in rows if row["id"] is not None]

    @router.post("/qq/accounts/{channel_id}/reply", name="reply_to_qq_message")
    async def reply(
        channel_id: ChannelId,
        body: QQReply,
        runtime: CurrentRuntime,
        actor: Actor,
        workspace_id: WorkspaceId,
        message_id: Annotated[str, Query(min_length=1, max_length=1024)],
    ) -> dict[str, str]:
        scope = await writable_scope(runtime, actor, workspace_id)
        active = require_channels()
        rows = await active.store.query(
            """SELECT *, 'qq' AS platform FROM @qq_accounts WHERE id = ? AND workspace_id = ? AND organization_id = ?""",
            channel_id,
            workspace_id,
            scope.organization_id,
        )
        if not rows:
            raise not_found("qq_channel", channel_id)
        account = rows[0]
        source = await active.store.source_message(account, message_id)
        sent = await active.send_reply(account, message_id, body.text, rich=body.rich)
        if source is not None:
            await active.store.record_outbound(
                account,
                source.kind,
                source.conversation_id,
                outbound_text(body.text, body.rich),
                sent,
                reply_to_message_id=source.id,
            )
        return {"message_id": sent}

    async def weixin_account(active: ChannelsRuntime, channel_id: str, workspace_id: str) -> Record:
        rows = await active.store.query(
            "SELECT *, bot_id AS app_id, 'weixin' AS platform FROM @weixin_accounts WHERE id = ? AND workspace_id = ?",
            channel_id,
            workspace_id,
        )
        if not rows:
            raise not_found("weixin_channel", channel_id)
        return rows[0]

    @router.post("/weixin/accounts", name="add_weixin_channel", status_code=201)
    async def add_weixin(
        body: WeixinCreate, runtime: CurrentRuntime, actor: Actor, workspace_id: WorkspaceId
    ) -> ChannelAccount:
        scope = await writable_scope(runtime, actor, workspace_id)
        active = require_channels()
        channel_id = new_object_id("wx")
        rows = await active.store.query(
            """INSERT INTO @weixin_accounts (id, organization_id, workspace_id, name) VALUES (?, ?, ?, ?)
               RETURNING id, name, bot_id AS account_id, 'weixin' AS platform""",
            channel_id,
            scope.organization_id,
            workspace_id,
            body.name,
        )
        return active.channel_view(rows[0])

    @router.post("/weixin/pair", name="start_new_weixin_pairing")
    async def begin_new_weixin(runtime: CurrentRuntime, actor: Actor, workspace_id: WorkspaceId) -> PairingResult:
        return await begin_weixin(None, runtime, actor, workspace_id)

    @router.post("/weixin/accounts/{channel_id}/pair", name="start_weixin_pairing")
    async def begin_weixin(
        channel_id: ChannelId | None, runtime: CurrentRuntime, actor: Actor, workspace_id: WorkspaceId
    ) -> PairingResult:
        await writable_scope(runtime, actor, workspace_id)
        active = require_channels()
        expected = None
        if channel_id is not None:
            row = await weixin_account(active, channel_id, workspace_id)
            expected = row["credentials"]
        try:
            login, result = await start_pairing(active.http, expected)
        except (httpx.HTTPError, ValueError, KeyError, TypeError):
            raise ServiceError("unavailable", "Weixin could not start QR pairing.") from None
        key = channel_id or (workspace_id, actor.id, login.login_id)
        active.pairings[key] = login
        return result

    @router.post("/weixin/pair/status", name="poll_new_weixin_pairing")
    async def check_weixin_new(
        body: PairingPoll, runtime: CurrentRuntime, actor: Actor, workspace_id: WorkspaceId
    ) -> PairingResult:
        return await check_weixin(None, body, runtime, actor, workspace_id)

    @router.post("/weixin/accounts/{channel_id}/pair/status", name="poll_weixin_pairing")
    async def check_weixin(
        channel_id: ChannelId | None,
        body: PairingPoll,
        runtime: CurrentRuntime,
        actor: Actor,
        workspace_id: WorkspaceId,
    ) -> PairingResult:
        await writable_scope(runtime, actor, workspace_id)
        active = require_channels()
        key = channel_id or (workspace_id, actor.id, body.login_id)
        if channel_id is not None:
            await weixin_account(active, channel_id, workspace_id)
        login = active.pairings.get(key)
        if login is None or login.login_id != body.login_id:
            return PairingResult(status="expired")
        async with login.lock:
            if active.pairings.get(key) is not login or asyncio.get_running_loop().time() >= login.expires:
                return PairingResult(status="expired")
            if login.credentials is not None:
                return PairingResult(status="confirmed")
            try:
                result, credentials = await poll_pairing(active.http, login, body.verify_code)
            except (httpx.HTTPError, ValueError, KeyError, TypeError, AttributeError):
                raise ServiceError("unavailable", "Weixin could not check QR pairing.") from None
            if active.pairings.get(key) is not login or asyncio.get_running_loop().time() >= login.expires:
                return PairingResult(status="expired")
            if credentials is not None:
                login.credentials = credentials
            elif result.status in {"expired", "verify_code_blocked", "binded_redirect"}:
                active.pairings.pop(key, None)
            return result

    @router.post("/weixin/pair/save", name="save_new_weixin_pairing")
    async def save_weixin_new(
        body: PairingSave, runtime: CurrentRuntime, actor: Actor, workspace_id: WorkspaceId
    ) -> PairingResult:
        return await save_weixin(None, body, runtime, actor, workspace_id)

    @router.post("/weixin/accounts/{channel_id}/pair/save", name="save_weixin_pairing")
    async def save_weixin(
        channel_id: ChannelId | None,
        body: PairingSave,
        runtime: CurrentRuntime,
        actor: Actor,
        workspace_id: WorkspaceId,
    ) -> PairingResult:
        scope = await writable_scope(runtime, actor, workspace_id)
        active = require_channels()
        key = channel_id or (workspace_id, actor.id, body.login_id)
        if channel_id is not None:
            await weixin_account(active, channel_id, workspace_id)
        login = active.pairings.get(key)
        if login is None or login.login_id != body.login_id:
            return PairingResult(status="expired")
        async with login.lock:
            if active.pairings.get(key) is not login or asyncio.get_running_loop().time() >= login.expires:
                return PairingResult(status="expired")
            credentials = login.credentials
            if credentials is None:
                raise ServiceError("conflict", "Scan and authorize the Weixin bot before saving.")
            name = body.name.strip() if body.name else ""
            if channel_id is None and not name:
                raise ServiceError("invalid_argument", "Enter a channel name.")
            account_id = channel_id or new_object_id("wx")
            payload = credentials.model_dump(exclude={"token"})
            payload["token"] = credentials.token.get_secret_value()
            sealed = active.store.seal(
                scope.organization_id,
                "channels.weixin_accounts",
                "credentials",
                account_id,
                json.dumps(payload).encode(),
            )
            try:
                if channel_id is None:
                    updated = await active.store.query(
                        """INSERT INTO @weixin_accounts (id, organization_id, workspace_id, name, bot_id, credentials)
                           VALUES (?, ?, ?, ?, ?, ?) RETURNING id""",
                        account_id,
                        scope.organization_id,
                        workspace_id,
                        name,
                        credentials.bot_id,
                        sealed,
                    )
                else:
                    updated = await active.store.query(
                        """UPDATE @weixin_accounts SET cursor = CASE WHEN bot_id = ? THEN cursor ELSE '' END,
                               bot_id = ?, credentials = ?
                           WHERE id = ? AND workspace_id = ? AND credentials IS NOT DISTINCT FROM ? RETURNING id""",
                        credentials.bot_id,
                        credentials.bot_id,
                        sealed,
                        channel_id,
                        workspace_id,
                        login.expected,
                    )
            except IntegrityError:
                if active.pairings.get(key) is login:
                    active.pairings.pop(key)
                raise ServiceError("conflict", "This Weixin bot is already registered.") from None
            if active.pairings.get(key) is login:
                active.pairings.pop(key)
            if not updated:
                raise ServiceError("conflict", "The channel changed. Start pairing again.")
            active.changed.set()
            return PairingResult(status="confirmed")

    @router.delete("/weixin/pair/{login_id}", name="cancel_new_weixin_pairing", status_code=204)
    async def cancel_new_weixin(
        login_id: str, runtime: CurrentRuntime, actor: Actor, workspace_id: WorkspaceId
    ) -> None:
        await cancel_weixin(None, login_id, runtime, actor, workspace_id)

    @router.delete("/weixin/accounts/{channel_id}/pair/{login_id}", name="cancel_weixin_pairing", status_code=204)
    async def cancel_weixin(
        channel_id: ChannelId | None,
        login_id: str,
        runtime: CurrentRuntime,
        actor: Actor,
        workspace_id: WorkspaceId,
    ) -> None:
        await writable_scope(runtime, actor, workspace_id)
        active = require_channels()
        key = channel_id or (workspace_id, actor.id, login_id)
        if channel_id is not None:
            await weixin_account(active, channel_id, workspace_id)
        login = active.pairings.get(key)
        if login is not None and login.login_id == login_id:
            async with login.lock:
                if active.pairings.get(key) is login:
                    active.pairings.pop(key)

    @router.delete("/weixin/accounts/{channel_id}", name="delete_weixin_channel", status_code=204)
    async def delete_weixin(
        channel_id: ChannelId, runtime: CurrentRuntime, actor: Actor, workspace_id: WorkspaceId
    ) -> None:
        await writable_scope(runtime, actor, workspace_id)
        active = require_channels()
        rows = await active.store.query(
            "DELETE FROM @weixin_accounts WHERE id = ? AND workspace_id = ? RETURNING id", channel_id, workspace_id
        )
        if not rows:
            raise not_found("weixin_channel", channel_id)
        active.pairings.pop(channel_id, None)
        active.changed.set()

    @router.get("/weixin/accounts/{channel_id}/messages", name="list_weixin_messages")
    async def weixin_messages(channel_id: ChannelId, workspace_id: WorkspaceId) -> list[ChannelMessage]:
        active = require_channels()
        account = await weixin_account(active, channel_id, workspace_id)
        rows = await active.store.query(
            """SELECT * FROM @channel_messages WHERE workspace_id = ? AND channel_id = ? AND account_id = ?
                 AND direction = 'incoming' ORDER BY sequence DESC LIMIT 50""",
            workspace_id,
            channel_id,
            account["bot_id"],
        )
        return [message_from_row(row) for row in rows]

    @router.post("/weixin/accounts/{channel_id}/reply", name="reply_to_weixin_message")
    async def reply_weixin(
        channel_id: ChannelId,
        body: TextReply,
        runtime: CurrentRuntime,
        actor: Actor,
        workspace_id: WorkspaceId,
        message_id: Annotated[str, Query(min_length=1, max_length=1024)],
    ) -> dict[str, str]:
        await writable_scope(runtime, actor, workspace_id)
        active = require_channels()
        account = await weixin_account(active, channel_id, workspace_id)
        source = await active.store.source_message(account, message_id)
        sent = await active.send_reply(account, message_id, body.text)
        if source is not None:
            await active.store.record_outbound(
                account, source.kind, source.conversation_id, body.text, sent, reply_to_message_id=source.id
            )
        return {"message_id": sent}

    @router.post("/{platform}/accounts", status_code=201)
    async def add_github(
        platform: GitHubPlatform, body: GitHubBind, runtime: CurrentRuntime, actor: Actor, workspace_id: WorkspaceId
    ) -> ChannelAccount:
        return await save_github(platform, body, runtime, actor, workspace_id)

    @router.patch("/{platform}/accounts/{channel_id}")
    async def edit_github(
        platform: GitHubPlatform,
        channel_id: ChannelId,
        body: GitHubBind,
        runtime: CurrentRuntime,
        actor: Actor,
        workspace_id: WorkspaceId,
    ) -> ChannelAccount:
        return await save_github(platform, body, runtime, actor, workspace_id, channel_id)

    @router.delete("/{platform}/accounts/{channel_id}", status_code=204)
    async def delete_github(
        platform: GitHubPlatform,
        channel_id: ChannelId,
        runtime: CurrentRuntime,
        actor: Actor,
        workspace_id: WorkspaceId,
    ) -> None:
        await writable_scope(runtime, actor, workspace_id)
        active = require_channels()
        rows = await active.store.query(
            "DELETE FROM @github_accounts WHERE id = ? AND workspace_id = ? AND platform = ? RETURNING id",
            channel_id,
            workspace_id,
            platform,
        )
        if not rows:
            raise not_found("github_channel", channel_id)
        active.changed.set()

    return AppDefinition(
        app_id=APP_ID,
        name="Channels",
        factory_keys=frozenset({FACTORY_KEY, DELIVERY_FACTORY_KEY}),
        routers=(router,),
        webhook_routers=(webhooks,),
        startup=startup,
        sweeps=(OrganizationSweep("deliveries", every=1, timeout=DELIVERY_SWEEP_TIMEOUT, run=sweep_deliveries),),
        database=database,
        frontend=Frontend("a13n_channels", "static", entry="index.js", styles=("index.css",)),
    )
