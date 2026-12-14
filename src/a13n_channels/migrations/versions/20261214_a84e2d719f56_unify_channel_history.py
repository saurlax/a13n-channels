"""Unify incoming and outgoing channel history.

Revision ID: a84e2d719f56
Revises: b87158095592
"""

import sqlalchemy as sa
from a13n_service.app_database import migration_name
from alembic import op

from a13n_channels.legacy_history import (
    LEGACY_PLATFORMS,
    LEGACY_REPLY_TEXT,
    finish_legacy_history,
    legacy_message_columns,
    prepare_legacy_history,
    stage_legacy_messages,
)

revision = "a84e2d719f56"
down_revision = "b87158095592"
branch_labels = None
depends_on = None


def required(*columns: str) -> list[sa.Column]:
    return [sa.Column(column, sa.Text(), nullable=False) for column in columns]


def primary_key(table: str, *columns: str) -> sa.PrimaryKeyConstraint:
    return sa.PrimaryKeyConstraint(*columns, name=op.f(migration_name(f"{table}__pk")))


def replace_delete_function(*, unified: bool) -> None:
    function = migration_name("delete_channel_data")
    deliveries = migration_name("channel_deliveries")
    threads = migration_name("channel_threads")
    cleanup = ""
    if unified:
        cleanup = f"""
            DELETE FROM public.{migration_name("channel_conversations")} WHERE channel_id = OLD.id;
            DELETE FROM public.{migration_name("channel_messages")} WHERE channel_id = OLD.id;
        """
    op.execute(f"""
        CREATE OR REPLACE FUNCTION public.{function}() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            DELETE FROM public.{deliveries} WHERE channel_id = OLD.id;
            DELETE FROM public.{threads} WHERE channel_id = OLD.id;
            {cleanup}
            RETURN OLD;
        END;
        $$
    """)


def upgrade() -> None:
    # Freeze the input rows through the copy and table replacement.
    sources = [
        *(f"{platform}_accounts" for platform in LEGACY_PLATFORMS),
        *(f"{platform}_messages" for platform in LEGACY_PLATFORMS),
        "channel_deliveries",
        "channel_sends",
    ]
    op.execute(f"LOCK TABLE {', '.join(map(migration_name, sources))} IN SHARE ROW EXCLUSIVE MODE")
    messages = migration_name("channel_messages")
    conversations = migration_name("channel_conversations")
    contexts = migration_name("channel_message_contexts")
    op.create_table(
        messages,
        *required("id", "workspace_id", "channel_id", "account_id", "kind", "conversation_id", "direction"),
        *(sa.Column(field, sa.Text()) for field in ("external_message_id", "reply_to_message_id", "sender_id")),
        *required("text"),
        sa.Column("bot_mentioned", sa.Boolean()),
        sa.Column("attachments", sa.Text(), server_default="[]", nullable=False),
        sa.Column("structured", sa.Text(), server_default="{}", nullable=False),
        sa.Column("sent_at", sa.DateTime(timezone=True), nullable=False),
        *(sa.Column(field, sa.Text()) for field in ("delivery_id", "call_id")),
        sa.Column("sequence", sa.BigInteger(), sa.Identity(), nullable=False),
        primary_key("channel_messages", "id"),
    )
    op.create_table(
        conversations,
        *required("channel_id", "account_id", "kind", "conversation_id", "workspace_id"),
        sa.Column("name", sa.Text()),
        sa.Column("latest_sequence", sa.BigInteger(), nullable=False),
        *required("latest_message_id", "latest_direction"),
        sa.Column("latest_sender_id", sa.Text()),
        *required("latest_text"),
        sa.Column("latest_attachments", sa.Text(), server_default="[]", nullable=False),
        sa.Column("latest_sent_at", sa.DateTime(timezone=True), nullable=False),
        primary_key("channel_conversations", "channel_id", "account_id", "kind", "conversation_id"),
        sa.ForeignKeyConstraint(
            ["latest_message_id"],
            [messages + ".id"],
            name=op.f(migration_name("channel_conversations__fk_latest_message_id")),
        ),
    )
    op.create_table(
        contexts,
        *required("message_id"),
        sa.Column("context", sa.Text()),
        sa.Column("reply_sequence", sa.Integer(), server_default="0", nullable=False),
        primary_key("channel_message_contexts", "message_id"),
        sa.ForeignKeyConstraint(
            ["message_id"],
            [messages + ".id"],
            ondelete="CASCADE",
            name=op.f(migration_name("channel_message_contexts__fk_message_id")),
        ),
    )
    op.create_index(
        migration_name("messages_conversation"),
        messages,
        ["workspace_id", "channel_id", "account_id", "kind", "conversation_id", "sequence"],
    )
    op.create_index(migration_name("messages_channel"), messages, ["channel_id"])
    op.create_index(
        migration_name("messages_incoming_unique"),
        messages,
        ["channel_id", "account_id", "external_message_id"],
        unique=True,
        postgresql_where=sa.text("direction = 'incoming'"),
    )
    op.create_index(
        migration_name("messages_delivery_send_unique"),
        messages,
        ["delivery_id", "call_id"],
        unique=True,
        postgresql_where=sa.text("delivery_id IS NOT NULL AND call_id IS NOT NULL"),
    )
    op.create_index(
        migration_name("conversations_workspace"), conversations, ["workspace_id", "latest_sent_at", "latest_sequence"]
    )
    op.create_index(migration_name("conversations_channel"), conversations, ["channel_id"])
    op.create_index(migration_name("conversations_latest_message"), conversations, ["latest_message_id"], unique=True)

    connection = op.get_bind()
    prepare_legacy_history(connection)
    for platform in LEGACY_PLATFORMS:
        old_messages = migration_name(f"{platform}_messages")
        accounts = migration_name(f"{platform}_accounts")
        columns = ", ".join(f"message.{field}" for field in legacy_message_columns(platform))
        query = sa.text(f"""
            SELECT {columns}, message.sequence AS legacy_sequence, account.workspace_id
            FROM {old_messages} message JOIN {accounts} account ON account.id = message.channel_id
        """).execution_options(yield_per=500)
        with connection.execute(query) as result:
            for batch in result.mappings().partitions(500):
                stage_legacy_messages(connection, platform, batch)
    finish_legacy_history(connection, migration_name)
    replace_delete_function(unified=True)
    for platform in LEGACY_PLATFORMS:
        op.drop_table(migration_name(f"{platform}_messages"))


def downgrade() -> None:
    messages = migration_name("channel_messages")
    conversations = migration_name("channel_conversations")
    contexts = migration_name("channel_message_contexts")
    sends = migration_name("channel_sends")
    deliveries = migration_name("channel_deliveries")
    qq_accounts = migration_name("qq_accounts")
    accounts = ", ".join(migration_name(f"{platform}_accounts") for platform in LEGACY_PLATFORMS)
    op.execute(f"""
        LOCK TABLE {accounts}, {deliveries}, {sends}, {messages}, {conversations}, {contexts}
        IN SHARE ROW EXCLUSIVE MODE
    """)
    unrecoverable = op.get_bind().scalar(
        sa.text(f"""
        SELECT EXISTS (
            SELECT 1 FROM {messages} message
            LEFT JOIN {sends} send ON send.delivery_id = message.delivery_id AND send.call_id = message.call_id
                 AND send.status = 'sent'
            LEFT JOIN {deliveries} delivery ON delivery.id = send.delivery_id
                 AND (delivery.workspace_id, delivery.channel_id, delivery.account_id,
                      delivery.kind, delivery.conversation_id, delivery.message_id)
                   = (message.workspace_id, message.channel_id, message.account_id,
                      message.kind, message.conversation_id, message.reply_to_message_id)
            LEFT JOIN {qq_accounts} qq ON qq.id = delivery.channel_id AND qq.workspace_id = delivery.workspace_id
            LEFT JOIN {messages} source
                ON source.direction = 'incoming' AND source.workspace_id = delivery.workspace_id
               AND source.channel_id = delivery.channel_id AND source.account_id = delivery.account_id
               AND source.kind = delivery.kind AND source.conversation_id = delivery.conversation_id
               AND source.external_message_id = delivery.message_id
            WHERE message.direction = 'outgoing'
              AND (send.delivery_id IS NULL OR source.id IS NULL OR message.sent_at IS DISTINCT FROM source.sent_at
                   OR ({LEGACY_REPLY_TEXT}) IS DISTINCT FROM message.text
                   OR send.message_id IS DISTINCT FROM message.external_message_id)
        )
    """)
    )
    if unrecoverable:
        raise RuntimeError(
            "Cannot downgrade Channels because some outgoing messages cannot be reconstructed "
            "with their original content and acknowledgment timestamps."
        )
    for platform in LEGACY_PLATFORMS:
        local = f"{platform}_messages"
        legacy = migration_name(local)
        accounts = migration_name(f"{platform}_accounts")
        extras = []
        if platform == "qq":
            extras.append(sa.Column("reply_sequence", sa.Integer(), nullable=False, server_default="0"))
        if platform in {"weixin", "connector"}:
            extras.append(sa.Column("context", sa.Text()))
        op.create_table(
            legacy,
            *required("channel_id", "account_id", "message_id", "payload"),
            *extras,
            sa.Column("sequence", sa.BigInteger(), sa.Identity(), nullable=False),
            sa.ForeignKeyConstraint(
                ["channel_id"],
                [accounts + ".id"],
                ondelete="CASCADE",
                name=op.f(migration_name(f"{local}__fk_channel_id")),
            ),
            primary_key(local, "channel_id", "account_id", "message_id"),
        )
        columns = ", ".join(legacy_message_columns(platform))
        payload_context = ""
        extra_values = ""
        if platform == "qq":
            payload_context = "|| CASE WHEN private.context IS NULL THEN '{}' ELSE jsonb_build_object('qq_context', private.context) END"
            extra_values = ", COALESCE(private.reply_sequence, 0)"
        elif platform in {"weixin", "connector"}:
            extra_values = ", private.context"
        op.execute(f"""
            INSERT INTO {legacy} ({columns})
            SELECT message.channel_id, message.account_id, message.external_message_id, CAST((
                jsonb_build_object(
                    'id', message.external_message_id, 'channel_id', message.channel_id,
                    'kind', message.kind, 'conversation_id', message.conversation_id,
                    'sender_id', message.sender_id, 'text', message.text, 'bot_mentioned', message.bot_mentioned,
                    'timestamp', to_char(message.sent_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
                    'attachments', CAST(message.attachments AS jsonb), 'structured', CAST(message.structured AS jsonb)
                ) {payload_context}
            ) AS text) {extra_values}
            FROM {messages} message JOIN {accounts} account
                ON account.id = message.channel_id AND account.workspace_id = message.workspace_id
            LEFT JOIN {contexts} private ON private.message_id = message.id
            WHERE message.direction = 'incoming'
            ORDER BY message.sequence
        """)
    replace_delete_function(unified=False)
    op.drop_table(contexts)
    op.drop_table(conversations)
    op.drop_table(messages)
