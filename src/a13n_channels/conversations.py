"""Workspace conversation summaries and sequence-paginated transcripts."""

import re
from datetime import UTC, datetime
from typing import Literal

from a13n_service.infra.errors import ServiceError, not_found
from pydantic import BaseModel

from a13n_channels.accounts import Accounts
from a13n_channels.messages import ChannelAttachment, attachments_json


class Conversation(BaseModel):
    channel_id: str
    account_id: str | None
    channel_name: str
    platform: str
    kind: str
    conversation_id: str
    conversation_name: str | None


class MessagePreview(BaseModel):
    id: str
    direction: Literal["incoming", "outgoing"]
    sender_id: str | None
    text: str
    timestamp: datetime
    attachments: tuple[ChannelAttachment, ...]


class TranscriptMessage(MessagePreview):
    message_id: str | None
    bot_mentioned: bool | None
    reply_to_message_id: str | None


class ConversationSummary(Conversation):
    latest_message: MessagePreview


class ConversationList(BaseModel):
    configured: bool
    conversations: list[ConversationSummary]
    has_more: bool = False
    next_cursor: str | None = None


class ConversationTranscript(BaseModel):
    conversation: Conversation
    messages: list[TranscriptMessage]
    has_more: bool
    next_before: str | None


def decode_conversation_cursor(cursor: str | None) -> tuple[datetime, int] | None:
    if cursor is None:
        return None
    match = re.fullmatch(
        r"([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6}Z)/([1-9][0-9]{0,18})", cursor
    )
    if match is not None:
        try:
            stamp, sequence = datetime.fromisoformat(match[1]), int(match[2])
            if sequence < 2**63:
                return stamp, sequence
        except ValueError:
            pass
    raise ServiceError("invalid_argument", "Invalid conversation cursor.")


async def list_conversations(
    store: Accounts, workspace_id: str, limit: int, before: tuple[datetime, int] | None = None
) -> ConversationList:
    boundary = " AND (conversation.latest_sent_at, conversation.latest_sequence) < (?, ?)" if before else ""
    rows = await store.query(
        f"""SELECT conversation.*, channel_accounts.name AS channel_name, channel_accounts.platform
           FROM @channel_conversations conversation JOIN @channel_accounts
             ON channel_accounts.id = conversation.channel_id AND channel_accounts.app_id = conversation.account_id
            AND channel_accounts.workspace_id = conversation.workspace_id
           WHERE conversation.workspace_id = ?{boundary}
           ORDER BY conversation.latest_sent_at DESC, conversation.latest_sequence DESC LIMIT ?""",
        workspace_id,
        *(before or ()),
        limit + 1,
    )
    page = rows[:limit]
    has_more = len(rows) > limit
    next_cursor = None
    if has_more:
        stamp = page[-1]["latest_sent_at"].astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")
        next_cursor = f"{stamp}/{page[-1]['latest_sequence']}"
    return ConversationList(
        configured=True,
        has_more=has_more,
        next_cursor=next_cursor,
        conversations=[
            ConversationSummary(
                channel_id=row["channel_id"],
                account_id=row["account_id"],
                channel_name=row["channel_name"],
                platform=row["platform"],
                kind=row["kind"],
                conversation_id=row["conversation_id"],
                conversation_name=row["name"],
                latest_message=MessagePreview(
                    id=row["latest_message_id"],
                    direction=row["latest_direction"],
                    sender_id=row["latest_sender_id"],
                    text=row["latest_text"][:500],
                    timestamp=row["latest_sent_at"].astimezone(UTC),
                    attachments=attachments_json.validate_json(row["latest_attachments"]),
                ),
            )
            for row in page
        ],
    )


async def conversation_messages(
    store: Accounts,
    workspace_id: str,
    channel_id: str,
    kind: str,
    conversation_id: str,
    limit: int,
    before: int | None,
    account_id: str | None = None,
) -> ConversationTranscript:
    rows = await store.query(
        """SELECT channel_accounts.name AS channel_name, channel_accounts.platform, channel_accounts.app_id,
                  conversation.name AS conversation_name, page.*
           FROM @channel_accounts
           LEFT JOIN @channel_conversations conversation
             ON conversation.workspace_id = channel_accounts.workspace_id
            AND conversation.channel_id = channel_accounts.id AND conversation.account_id = channel_accounts.app_id
            AND conversation.kind = ? AND conversation.conversation_id = ?
           LEFT JOIN LATERAL (
               SELECT id, external_message_id, direction, sender_id, text, sent_at, bot_mentioned,
                      attachments, reply_to_message_id, sequence
               FROM @channel_messages
               WHERE workspace_id = conversation.workspace_id AND channel_id = conversation.channel_id
                 AND account_id = conversation.account_id AND kind = conversation.kind
                 AND conversation_id = conversation.conversation_id
                 AND (CAST(? AS bigint) IS NULL OR sequence < ?)
               ORDER BY sequence DESC LIMIT ?
           ) page ON TRUE
           WHERE channel_accounts.workspace_id = ? AND channel_accounts.id = ?
             AND (CAST(? AS text) IS NULL OR channel_accounts.app_id = ?)
           ORDER BY page.sequence DESC""",
        kind,
        conversation_id,
        before,
        before,
        limit + 1,
        workspace_id,
        channel_id,
        account_id,
        account_id,
    )
    if not rows:
        raise not_found("channel", channel_id)
    account = rows[0]
    page = rows[:limit] if account["id"] is not None else []
    has_more = len(rows) > limit
    return ConversationTranscript(
        conversation=Conversation(
            channel_id=channel_id,
            account_id=account["app_id"],
            channel_name=account["channel_name"],
            platform=account["platform"],
            kind=kind,
            conversation_id=conversation_id,
            conversation_name=account["conversation_name"],
        ),
        messages=[
            TranscriptMessage(
                id=row["id"],
                message_id=row["external_message_id"],
                direction=row["direction"],
                sender_id=row["sender_id"],
                text=row["text"],
                timestamp=row["sent_at"].astimezone(UTC),
                bot_mentioned=row["bot_mentioned"],
                attachments=attachments_json.validate_json(row["attachments"]),
                reply_to_message_id=row["reply_to_message_id"],
            )
            for row in reversed(page)
        ],
        has_more=has_more,
        next_before=str(page[-1]["sequence"]) if has_more else None,
    )
