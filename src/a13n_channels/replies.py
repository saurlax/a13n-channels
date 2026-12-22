"""Send ledger operations for replies that need the listener's connection."""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from hashlib import sha256

from a13n_service.infra.db import short_session
from a13n_service.infra.errors import ServiceError
from a13n_service.runs.runtime import Runtime
from a13n_service.runs.tables import RunRow
from a13n_service.tenancy.access import principal_for
from a13n_service.tenancy.authorize import ExecutionAuthority, WorkspaceScope, authorize
from sqlalchemy.exc import SQLAlchemyError

from a13n_channels.accounts import Accounts
from a13n_channels.channels.registry import ADAPTERS
from a13n_channels.database import APP_ID, Record
from a13n_channels.listeners import Lease
from a13n_channels.messages import message_from_row
from a13n_channels.routing import select_route

log = logging.getLogger(__name__)
REPLY_WAIT_SECONDS = 25
SOCKET_SEND_SECONDS = 10
POLL_SECONDS = 0.25


def needs_listener(account: Record) -> bool:
    adapter = ADAPTERS.get(account["platform"])
    return bool(adapter and adapter.reply_requires_listener)


def reply_generation(account: Record) -> str:
    return sha256(account["generation"].encode()).hexdigest()


class Replies:
    def __init__(self, store: Accounts, runtime: Runtime):
        self.store = store
        self.runtime = runtime

    async def request(
        self, job: Record, call_id: str, text: str, account: Record, run_id: str, run_attempt_id: str
    ) -> dict:
        await self.store.query(
            """INSERT INTO @channel_sends (delivery_id, call_id, text, status, generation, run_id, run_attempt_id, expires_at)
               SELECT id, ?, ?, 'queued', ?, ?, ?, clock_timestamp() + make_interval(secs => ?)
               FROM @channel_deliveries WHERE id = ? AND status IN ('queued', 'submitted') ON CONFLICT DO NOTHING""",
            call_id,
            text,
            reply_generation(account),
            run_id,
            run_attempt_id,
            REPLY_WAIT_SECONDS,
            job["id"],
        )
        try:
            async with asyncio.timeout(REPLY_WAIT_SECONDS):
                while True:
                    rows = await self.store.query(
                        "SELECT text, status, message_id, error FROM @channel_sends WHERE delivery_id = ? AND call_id = ?",
                        job["id"],
                        call_id,
                    )
                    if not rows:
                        raise ServiceError("invalid_argument", "The channel delivery is no longer active.")
                    reply = rows[0]
                    if reply["text"] != text:
                        raise ServiceError(
                            "invalid_argument", "The tool call ID was already used for a different reply."
                        )
                    if reply["status"] == "sent":
                        return {"status": "sent", "message_id": reply["message_id"]}
                    if reply["status"] not in {"queued", "sending"}:
                        result = {"status": reply["status"]}
                        if reply["error"]:
                            result["message"] = reply["error"]
                        return result
                    await asyncio.sleep(POLL_SECONDS)
        except (TimeoutError, asyncio.CancelledError) as error:
            cancelled = await self.store.query(
                """UPDATE @channel_sends SET status = 'failed'
                   WHERE delivery_id = ? AND call_id = ? AND status = 'queued'
                     AND run_id = ? AND run_attempt_id = ? RETURNING status""",
                job["id"],
                call_id,
                run_id,
                run_attempt_id,
            )
            if isinstance(error, asyncio.CancelledError):
                raise
            if cancelled:
                return {"status": "failed", "message": "The channel listener did not accept the reply in time."}
            rows = await self.store.query(
                "SELECT status, message_id FROM @channel_sends WHERE delivery_id = ? AND call_id = ?",
                job["id"],
                call_id,
            )
            if rows and rows[0]["status"] == "sent":
                return {"status": "sent", "message_id": rows[0]["message_id"]}
            if rows and rows[0]["status"] == "failed":
                return {"status": "failed"}
            return {"status": "unknown", "message": "The channel did not confirm the reply in time."}

    async def expire(self, organization_id: str) -> None:
        await self.store.query(
            """UPDATE @channel_sends AS send
               SET status = CASE send.status WHEN 'queued' THEN 'failed' ELSE 'unknown' END
               FROM @channel_deliveries delivery JOIN workspaces workspace ON workspace.id = delivery.workspace_id
               WHERE workspace.organization_id = ? AND send.delivery_id = delivery.id
                 AND send.status IN ('queued', 'sending') AND send.expires_at <= clock_timestamp()""",
            organization_id,
        )

    async def next_reply(self, account: Record) -> Record | None:
        rows = await self.store.query(
            """SELECT send.*, delivery.message_id AS source_message_id, delivery.binding_id,
                      delivery.channel_id, delivery.kind, delivery.execution_principal_id,
                      delivery.agent_id, delivery.status AS delivery_status
               FROM @channel_sends send JOIN @channel_deliveries delivery ON delivery.id = send.delivery_id
               WHERE delivery.channel_id = ? AND delivery.account_id = ? AND delivery.workspace_id = ?
                 AND send.status = 'queued' AND send.expires_at > clock_timestamp()
               ORDER BY send.expires_at, delivery.sequence, send.call_id LIMIT 1""",
            account["id"],
            account["app_id"],
            account["workspace_id"],
        )
        return rows[0] if rows else None

    async def claim(self, lease: Lease, reply: Record, error: str | None) -> bool:
        async with self.store.transaction() as db:
            if not await lease.owns(db):
                return False
            result = await db.execute(
                """UPDATE @channel_sends SET status = ?, claim_token = ?, error = ?,
                       expires_at = clock_timestamp() + make_interval(secs => ?)
                   WHERE delivery_id = ? AND call_id = ? AND status = 'queued'
                     AND expires_at > clock_timestamp() RETURNING status""",
                (
                    "failed" if error else "sending",
                    lease.token,
                    error,
                    SOCKET_SEND_SECONDS + 5,
                    reply["delivery_id"],
                    reply["call_id"],
                ),
            )
            return result.first() is not None

    async def authorize_reply(self, account: Record, reply: Record) -> None:
        if reply["generation"] != reply_generation(account):
            raise ServiceError("invalid_argument", "The channel credentials changed.")
        scope = WorkspaceScope(account["organization_id"], account["workspace_id"])
        rows = await self.store.query(
            """SELECT message.* FROM @channel_messages message
               JOIN @connector_accounts account ON account.id = message.channel_id
               JOIN workspaces workspace ON workspace.id = account.workspace_id
               JOIN organizations organization ON organization.id = workspace.organization_id
               WHERE account.id = ? AND account.app_id = ? AND account.credentials = ?
                 AND account.workspace_id = ? AND account.organization_id = organization.id
                 AND workspace.archived_at IS NULL
                 AND organization.settings #> '{app_plugins,enabled}' @> jsonb_build_array(CAST(? AS text))
                 AND message.workspace_id = account.workspace_id AND message.account_id = account.app_id
                 AND message.direction = 'incoming' AND message.external_message_id = ?""",
            account["id"],
            account["app_id"],
            account["generation"],
            scope.workspace_id,
            APP_ID,
            reply["source_message_id"],
        )
        if not rows:
            raise ServiceError("invalid_argument", "The channel account or source message is unavailable.")
        message = message_from_row(rows[0])
        route = select_route(
            await self.store.routes(scope.workspace_id),
            message.channel_id,
            message.kind,
            message.conversation_id,
            bot_mentioned=message.bot_mentioned,
            sender_id=message.sender_id,
        )
        principal = route.delivery_principal(reply, message.sender_id) if route else None
        if principal is None:
            raise ServiceError("forbidden", "The delivery route no longer authorizes this conversation.")
        async with short_session(self.runtime.storage) as session:
            authority = None
            if reply["call_id"] == "run-failure":
                if reply["delivery_status"] != "failed":
                    raise ServiceError("invalid_argument", "The delivery failure is no longer current.")
            else:
                run = await session.get(RunRow, reply["run_id"])
                if (
                    run is None
                    or run.status != "running"
                    or run.current_attempt_id != reply["run_attempt_id"]
                    or run.organization_id != scope.organization_id
                    or run.workspace_id != scope.workspace_id
                    or run.principal_id != principal
                    or run.agent_id != reply["agent_id"]
                    or reply["delivery_status"] not in {"queued", "submitted"}
                ):
                    raise ServiceError("forbidden", "The channel run is no longer active.")
                authority = ExecutionAuthority.model_validate(run.authority)
            actor = await principal_for(session, self.runtime.access, principal, confinement=scope)
            authorize(actor, scope, "read", authority=authority)
            authorize(actor, scope, "run", authority=authority)

    async def send_pending(
        self, lease: Lease, account: Record, ready: asyncio.Event, send: Callable[[str, str], Awaitable[str]]
    ) -> None:
        while True:
            await ready.wait()
            try:
                reply = await self.next_reply(account)
                if reply is None:
                    await asyncio.sleep(POLL_SECONDS)
                    continue
                rejection = None
                try:
                    await self.authorize_reply(account, reply)
                except ServiceError as error:
                    rejection = error.message
                if not ready.is_set() or not await self.claim(lease, reply, rejection):
                    await asyncio.sleep(POLL_SECONDS)
                    continue
                if rejection:
                    continue
                message_id = None
                detail = None
                try:
                    async with asyncio.timeout(SOCKET_SEND_SECONDS):
                        message_id = await send(reply["source_message_id"], reply["text"])
                    status = "sent"
                except ServiceError as error:
                    status = "unknown" if error.code == "unavailable" else "failed"
                    detail = error.message
                except TimeoutError:
                    status = "unknown"
                    detail = "The channel did not confirm the reply in time."
                await self.store.finish_send(
                    account,
                    reply["delivery_id"],
                    reply["call_id"],
                    status,
                    message_id,
                    reply["text"],
                    detail=detail,
                    claim_token=lease.token,
                )
            except SQLAlchemyError:
                log.warning("Could not dispatch replies for %s", lease.channel_id)
                await asyncio.sleep(POLL_SECONDS)

    async def with_listener(
        self,
        lease: Lease,
        account: Record,
        work: Awaitable[None],
        ready: asyncio.Event,
        send: Callable[[str, str], Awaitable[str]],
    ) -> None:
        async with asyncio.TaskGroup() as group:
            sender = group.create_task(self.send_pending(lease, account, ready, send))
            try:
                await work
            finally:
                sender.cancel()
