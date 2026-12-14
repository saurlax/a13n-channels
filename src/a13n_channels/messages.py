"""The channel message and text reply shapes exposed to Console."""

from datetime import UTC, datetime
from typing import Annotated

from pydantic import BaseModel, Field, JsonValue, TypeAdapter

from a13n_channels.database import Record

type ReplyText = Annotated[str, Field(min_length=1, max_length=2000, pattern=r"\S")]


class TextReply(BaseModel):
    text: ReplyText


class ChannelAttachment(BaseModel):
    kind: str
    media_type: str
    filename: str
    size: int | None = None
    width: int | None = None
    height: int | None = None


class ChannelMessage(BaseModel):
    id: str
    channel_id: str
    kind: str
    conversation_id: str
    sender_id: str
    text: str
    timestamp: str
    bot_mentioned: bool | None = None
    attachments: tuple[ChannelAttachment, ...] = ()
    structured: dict[str, JsonValue] = Field(default_factory=dict)


attachments_json = TypeAdapter(tuple[ChannelAttachment, ...])
structured_json = TypeAdapter(dict[str, JsonValue])
_PRIVATE_FIELDS = {
    "attachment_urls",
    "context",
    "context_token",
    "event_reply_id",
    "interaction_id",
    "qq_context",
    "reply_token",
    "session_webhook",
}


def conversation_title(*values: object) -> dict[str, JsonValue]:
    for value in values:
        if isinstance(value, str) and value.strip():
            return {"conversation_name": value.strip()}
    return {}


def parse_timestamp(value: str) -> datetime:
    try:
        stamp = datetime.fromisoformat(value)
        return stamp.astimezone(UTC) if stamp.tzinfo is not None else stamp.replace(tzinfo=UTC)
    except (ValueError, OverflowError):
        return datetime.fromtimestamp(0, UTC)


def safe_structure(value: JsonValue) -> JsonValue:
    if isinstance(value, dict):
        return {key: safe_structure(item) for key, item in value.items() if key.casefold() not in _PRIVATE_FIELDS}
    if isinstance(value, list):
        return [safe_structure(item) for item in value]
    return value


def message_from_row(row: Record) -> ChannelMessage:
    return ChannelMessage(
        id=row["external_message_id"],
        channel_id=row["channel_id"],
        kind=row["kind"],
        conversation_id=row["conversation_id"],
        sender_id=row["sender_id"],
        text=row["text"],
        timestamp=row["sent_at"].astimezone(UTC).isoformat(),
        bot_mentioned=row["bot_mentioned"],
        attachments=attachments_json.validate_json(row["attachments"]),
        structured=structured_json.validate_json(row["structured"]),
    )
