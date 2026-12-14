"""Convert pre-unification PostgreSQL and SQLite history to the unified layout."""

from collections.abc import Callable, Iterable, Mapping

from a13n_service.infra.ids import new_object_id
from pydantic import ValidationError
from sqlalchemy import Connection, text

from a13n_channels.messages import (
    ChannelMessage,
    attachments_json,
    conversation_title,
    parse_timestamp,
    safe_structure,
    structured_json,
)

LEGACY_PLATFORMS = ("qq", "weixin", "github", "connector")
LEGACY_REPLY_TEXT = """CASE WHEN qq.id IS NOT NULL AND send.text ~ '^[0-9a-f]{64}$'
                           THEN '[QQ rich or quoted reply]' ELSE send.text END"""


def legacy_message_columns(platform: str) -> tuple[str, ...]:
    columns = ("channel_id", "account_id", "message_id", "payload")
    if platform == "qq":
        return (*columns, "reply_sequence")
    if platform in {"weixin", "connector"}:
        return (*columns, "context")
    return columns


def prepare_legacy_history(connection: Connection) -> None:
    connection.execute(
        text("""
        CREATE TEMP TABLE channels_history_import (
            id text NOT NULL, workspace_id text NOT NULL, channel_id text NOT NULL, account_id text NOT NULL,
            kind text NOT NULL, conversation_id text NOT NULL, external_message_id text NOT NULL,
            sender_id text NOT NULL, text text NOT NULL, bot_mentioned boolean, attachments text NOT NULL,
            structured text NOT NULL, sent_at timestamptz NOT NULL, legacy_sequence bigint NOT NULL,
            name text, context text, reply_sequence integer NOT NULL,
            PRIMARY KEY (channel_id, account_id, external_message_id)
        ) ON COMMIT DROP
    """)
    )


def stage_legacy_messages(connection: Connection, platform: str, rows: Iterable[Mapping]) -> int:
    staged = []
    for row in rows:
        # Validate the public shape and extract the old QQ envelope separately.
        try:
            payload = structured_json.validate_json(row["payload"])
            message = ChannelMessage.model_validate(payload)
        except ValidationError:
            raise ValueError(f"Invalid message payload in legacy {platform} history.") from None
        structured = safe_structure(message.structured)
        encrypted = payload.get("qq_context") if platform == "qq" else row.get("context")
        staged.append(
            {
                "id": new_object_id("chmsg"),
                "workspace_id": row["workspace_id"],
                "channel_id": row["channel_id"],
                "account_id": row["account_id"],
                "kind": message.kind,
                "conversation_id": message.conversation_id,
                "external_message_id": row["message_id"],
                "sender_id": message.sender_id,
                "text": message.text,
                "bot_mentioned": message.bot_mentioned,
                "attachments": attachments_json.dump_json(message.attachments).decode(),
                "structured": structured_json.dump_json(structured).decode(),
                "sent_at": parse_timestamp(message.timestamp),
                "legacy_sequence": row["legacy_sequence"],
                "name": conversation_title(
                    message.structured.get("conversation_name"), message.structured.get("title")
                ).get("conversation_name"),
                "context": encrypted,
                "reply_sequence": row.get("reply_sequence", 0),
            }
        )
    if staged:
        columns = ", ".join(staged[0])
        values = ", ".join(f":{key}" for key in staged[0])
        connection.execute(text(f"INSERT INTO channels_history_import ({columns}) VALUES ({values})"), staged)
    return len(staged)


def finish_legacy_history(connection: Connection, name: Callable[[str], str]) -> None:
    messages = name("channel_messages")
    conversations = name("channel_conversations")
    contexts = name("channel_message_contexts")
    deliveries = name("channel_deliveries")
    sends = name("channel_sends")
    qq_accounts = name("qq_accounts")
    connection.execute(
        text(f"""
        INSERT INTO {messages}
            (id, workspace_id, channel_id, account_id, kind, conversation_id, direction,
             external_message_id, reply_to_message_id, sender_id, text, bot_mentioned, attachments,
             structured, sent_at, delivery_id, call_id)
        SELECT id, workspace_id, channel_id, account_id, kind, conversation_id, direction,
               external_message_id, reply_to_message_id, sender_id, text, bot_mentioned, attachments,
               structured, sent_at, delivery_id, call_id
        FROM (
            SELECT id, workspace_id, channel_id, account_id, kind, conversation_id, 'incoming' AS direction,
                   external_message_id, NULL AS reply_to_message_id, sender_id, text, bot_mentioned, attachments,
                   structured, sent_at, NULL AS delivery_id, NULL AS call_id, legacy_sequence
            FROM channels_history_import
            UNION ALL
            SELECT concat('chmsg_', replace(CAST(gen_random_uuid() AS text), '-', '')),
                   delivery.workspace_id, delivery.channel_id, delivery.account_id, delivery.kind,
                   delivery.conversation_id, 'outgoing', send.message_id, delivery.message_id,
                   NULL, {LEGACY_REPLY_TEXT},
                   NULL, '[]', '{{}}', COALESCE(source.sent_at, CURRENT_TIMESTAMP),
                   send.delivery_id, send.call_id, delivery.sequence
            FROM {sends} send JOIN {deliveries} delivery ON delivery.id = send.delivery_id
            LEFT JOIN {qq_accounts} qq ON qq.id = delivery.channel_id AND qq.workspace_id = delivery.workspace_id
            LEFT JOIN channels_history_import source
                ON source.channel_id = delivery.channel_id AND source.account_id = delivery.account_id
               AND source.external_message_id = delivery.message_id AND source.workspace_id = delivery.workspace_id
               AND source.kind = delivery.kind AND source.conversation_id = delivery.conversation_id
            WHERE send.status = 'sent'
        ) history
        ORDER BY sent_at, direction, legacy_sequence, channel_id, account_id, external_message_id, call_id
    """)
    )
    connection.execute(
        text(f"""
        INSERT INTO {contexts} (message_id, context, reply_sequence)
        SELECT id, context, reply_sequence FROM channels_history_import
        WHERE context IS NOT NULL OR reply_sequence <> 0
    """)
    )
    connection.execute(
        text(f"""
        WITH latest AS (
            SELECT DISTINCT ON (channel_id, account_id, kind, conversation_id) *
            FROM {messages}
            ORDER BY channel_id, account_id, kind, conversation_id, sent_at DESC, sequence DESC
        ), named AS (
            SELECT DISTINCT ON (message.channel_id, message.account_id, message.kind, message.conversation_id)
                message.channel_id, message.account_id, message.kind, message.conversation_id, source.name
            FROM channels_history_import source JOIN {messages} message ON message.id = source.id
            WHERE source.name IS NOT NULL
            ORDER BY message.channel_id, message.account_id, message.kind, message.conversation_id, message.sequence DESC
        )
        INSERT INTO {conversations}
            (channel_id, account_id, kind, conversation_id, workspace_id, name, latest_sequence,
             latest_message_id, latest_direction, latest_sender_id, latest_text, latest_attachments, latest_sent_at)
        SELECT latest.channel_id, latest.account_id, latest.kind, latest.conversation_id, latest.workspace_id, named.name,
               latest.sequence, latest.id, latest.direction, latest.sender_id, latest.text, latest.attachments, latest.sent_at
        FROM latest LEFT JOIN named USING (channel_id, account_id, kind, conversation_id)
    """)
    )
