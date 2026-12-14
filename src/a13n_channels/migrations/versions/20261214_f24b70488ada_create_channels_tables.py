"""create Channels tables

Revision ID: f24b70488ada
Revises:
"""

import sqlalchemy as sa
from a13n_service.app_database import migration_name
from alembic import op

revision = "f24b70488ada"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        migration_name("channel_deliveries"),
        sa.Column("id", sa.Text(), nullable=False),
        sa.Column("workspace_id", sa.Text(), nullable=False),
        sa.Column("route_id", sa.Text(), nullable=False),
        sa.Column("binding_id", sa.Text(), nullable=False),
        sa.Column("agent_id", sa.Text(), nullable=False),
        sa.Column("channel_id", sa.Text(), nullable=False),
        sa.Column("account_id", sa.Text(), nullable=False),
        sa.Column("kind", sa.Text(), nullable=False),
        sa.Column("conversation_id", sa.Text(), nullable=False),
        sa.Column("message_id", sa.Text(), nullable=False),
        sa.Column("status", sa.Text(), server_default="queued", nullable=False),
        sa.Column("thread_id", sa.Text(), nullable=True),
        sa.Column("entry_id", sa.Text(), nullable=True),
        sa.Column("run_id", sa.Text(), nullable=True),
        sa.Column("next_at", sa.Double(), server_default="0", nullable=False),
        sa.Column("error", sa.Text(), nullable=True),
        sa.Column("destination", sa.Text(), nullable=False),
        sa.Column("mqtt_reply_topic", sa.Text(), nullable=True),
        sa.Column("tool_key", sa.Text(), nullable=True),
        sa.Column("tool_request", sa.Text(), nullable=True),
        sa.Column("sequence", sa.BigInteger(), sa.Identity(always=False), nullable=False),
        sa.PrimaryKeyConstraint("id", name=op.f(migration_name("channel_deliveries__pk"))),
    )
    op.create_index(
        migration_name("delivery_destination"),
        migration_name("channel_deliveries"),
        ["destination", "status"],
        unique=False,
    )
    op.create_index(
        migration_name("delivery_due"), migration_name("channel_deliveries"), ["status", "next_at"], unique=False
    )
    op.create_index(migration_name("delivery_route"), migration_name("channel_deliveries"), ["route_id"], unique=False)
    op.create_index(
        migration_name("delivery_source"),
        migration_name("channel_deliveries"),
        ["channel_id", "account_id", "kind", "conversation_id", "status"],
        unique=False,
    )
    op.create_index(
        migration_name("delivery_tool_key"), migration_name("channel_deliveries"), ["tool_key"], unique=True
    )
    op.create_table(
        migration_name("channel_routes"),
        sa.Column("id", sa.Text(), nullable=False),
        sa.Column("workspace_id", sa.Text(), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("agent_id", sa.Text(), nullable=False),
        sa.Column("enabled", sa.Integer(), nullable=False),
        sa.Column("sources", sa.Text(), nullable=False),
        sa.Column("binding_id", sa.Text(), nullable=False),
        sa.Column("principal_id", sa.Text(), nullable=True),
        sa.PrimaryKeyConstraint("id", name=op.f(migration_name("channel_routes__pk"))),
    )
    op.create_index(
        migration_name("routes_workspace"), migration_name("channel_routes"), ["workspace_id"], unique=False
    )
    op.create_table(
        migration_name("channel_threads"),
        sa.Column("binding_id", sa.Text(), nullable=False),
        sa.Column("channel_id", sa.Text(), nullable=False),
        sa.Column("account_id", sa.Text(), nullable=False),
        sa.Column("kind", sa.Text(), nullable=False),
        sa.Column("conversation_id", sa.Text(), nullable=False),
        sa.Column("thread_id", sa.Text(), nullable=False),
        sa.PrimaryKeyConstraint(
            "binding_id",
            "channel_id",
            "account_id",
            "kind",
            "conversation_id",
            name=op.f(migration_name("channel_threads__pk")),
        ),
    )
    op.create_table(
        migration_name("connector_accounts"),
        sa.Column("id", sa.Text(), nullable=False),
        sa.Column("organization_id", sa.Text(), nullable=False),
        sa.Column("workspace_id", sa.Text(), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("platform", sa.Text(), nullable=False),
        sa.Column("app_id", sa.Text(), nullable=False),
        sa.Column("credentials", sa.Text(), nullable=False),
        sa.Column("cursor", sa.Text(), server_default="", nullable=False),
        sa.PrimaryKeyConstraint("id", name=op.f(migration_name("connector_accounts__pk"))),
        sa.UniqueConstraint("platform", "app_id", name=op.f(migration_name("connector_accounts__uq_platform_app_id"))),
    )
    op.create_table(
        migration_name("github_accounts"),
        sa.Column("id", sa.Text(), nullable=False),
        sa.Column("organization_id", sa.Text(), nullable=False),
        sa.Column("workspace_id", sa.Text(), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("platform", sa.Text(), nullable=False),
        sa.Column("app_id", sa.Text(), nullable=False),
        sa.Column("credentials", sa.Text(), nullable=False),
        sa.Column("cursor", sa.Text(), nullable=False),
        sa.PrimaryKeyConstraint("id", name=op.f(migration_name("github_accounts__pk"))),
        sa.UniqueConstraint(
            "workspace_id",
            "platform",
            "app_id",
            name=op.f(migration_name("github_accounts__uq_workspace_id_platform_app_id")),
        ),
    )
    op.create_table(
        migration_name("qq_accounts"),
        sa.Column("id", sa.Text(), nullable=False),
        sa.Column("organization_id", sa.Text(), nullable=False),
        sa.Column("workspace_id", sa.Text(), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("app_id", sa.Text(), nullable=False),
        sa.Column("app_secret", sa.Text(), nullable=False),
        sa.Column("intents", sa.Integer(), nullable=False),
        sa.PrimaryKeyConstraint("id", name=op.f(migration_name("qq_accounts__pk"))),
        sa.UniqueConstraint("app_id", name=op.f(migration_name("qq_accounts__uq_app_id"))),
    )
    op.create_table(
        migration_name("weixin_accounts"),
        sa.Column("id", sa.Text(), nullable=False),
        sa.Column("organization_id", sa.Text(), nullable=False),
        sa.Column("workspace_id", sa.Text(), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("bot_id", sa.Text(), nullable=True),
        sa.Column("credentials", sa.Text(), nullable=True),
        sa.Column("cursor", sa.Text(), server_default="", nullable=False),
        sa.PrimaryKeyConstraint("id", name=op.f(migration_name("weixin_accounts__pk"))),
        sa.UniqueConstraint("bot_id", name=op.f(migration_name("weixin_accounts__uq_bot_id"))),
    )
    op.create_table(
        migration_name("channel_route_context_resets"),
        sa.Column("route_id", sa.Text(), nullable=False),
        sa.Column("generation", sa.Integer(), nullable=False),
        sa.ForeignKeyConstraint(
            ["route_id"],
            [migration_name("channel_routes") + ".id"],
            name=op.f(migration_name("channel_route_context_resets__fk_route_id")),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("route_id", name=op.f(migration_name("channel_route_context_resets__pk"))),
    )
    op.create_table(
        migration_name("channel_sends"),
        sa.Column("delivery_id", sa.Text(), nullable=False),
        sa.Column("call_id", sa.Text(), nullable=False),
        sa.Column("text", sa.Text(), nullable=False),
        sa.Column("status", sa.Text(), nullable=False),
        sa.Column("message_id", sa.Text(), nullable=True),
        sa.ForeignKeyConstraint(
            ["delivery_id"],
            [migration_name("channel_deliveries") + ".id"],
            name=op.f(migration_name("channel_sends__fk_delivery_id")),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("delivery_id", "call_id", name=op.f(migration_name("channel_sends__pk"))),
    )
    op.create_table(
        migration_name("connector_messages"),
        sa.Column("channel_id", sa.Text(), nullable=False),
        sa.Column("account_id", sa.Text(), nullable=False),
        sa.Column("message_id", sa.Text(), nullable=False),
        sa.Column("payload", sa.Text(), nullable=False),
        sa.Column("context", sa.Text(), nullable=True),
        sa.Column("sequence", sa.BigInteger(), sa.Identity(always=False), nullable=False),
        sa.ForeignKeyConstraint(
            ["channel_id"],
            [migration_name("connector_accounts") + ".id"],
            name=op.f(migration_name("connector_messages__fk_channel_id")),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint(
            "channel_id", "account_id", "message_id", name=op.f(migration_name("connector_messages__pk"))
        ),
    )
    op.create_table(
        migration_name("github_messages"),
        sa.Column("channel_id", sa.Text(), nullable=False),
        sa.Column("account_id", sa.Text(), nullable=False),
        sa.Column("message_id", sa.Text(), nullable=False),
        sa.Column("payload", sa.Text(), nullable=False),
        sa.Column("sequence", sa.BigInteger(), sa.Identity(always=False), nullable=False),
        sa.ForeignKeyConstraint(
            ["channel_id"],
            [migration_name("github_accounts") + ".id"],
            name=op.f(migration_name("github_messages__fk_channel_id")),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint(
            "channel_id", "account_id", "message_id", name=op.f(migration_name("github_messages__pk"))
        ),
    )
    op.create_table(
        migration_name("qq_messages"),
        sa.Column("channel_id", sa.Text(), nullable=False),
        sa.Column("account_id", sa.Text(), nullable=False),
        sa.Column("message_id", sa.Text(), nullable=False),
        sa.Column("payload", sa.Text(), nullable=False),
        sa.Column("reply_sequence", sa.Integer(), server_default="0", nullable=False),
        sa.Column("sequence", sa.BigInteger(), sa.Identity(always=False), nullable=False),
        sa.ForeignKeyConstraint(
            ["channel_id"],
            [migration_name("qq_accounts") + ".id"],
            name=op.f(migration_name("qq_messages__fk_channel_id")),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("channel_id", "account_id", "message_id", name=op.f(migration_name("qq_messages__pk"))),
    )
    op.create_table(
        migration_name("weixin_messages"),
        sa.Column("channel_id", sa.Text(), nullable=False),
        sa.Column("account_id", sa.Text(), nullable=False),
        sa.Column("message_id", sa.Text(), nullable=False),
        sa.Column("payload", sa.Text(), nullable=False),
        sa.Column("context", sa.Text(), nullable=True),
        sa.Column("sequence", sa.BigInteger(), sa.Identity(always=False), nullable=False),
        sa.ForeignKeyConstraint(
            ["channel_id"],
            [migration_name("weixin_accounts") + ".id"],
            name=op.f(migration_name("weixin_messages__fk_channel_id")),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint(
            "channel_id", "account_id", "message_id", name=op.f(migration_name("weixin_messages__pk"))
        ),
    )

    delete_channel_data = migration_name("delete_channel_data")
    delivery_table = migration_name("channel_deliveries")
    thread_table = migration_name("channel_threads")
    op.execute(f"""
        CREATE FUNCTION public.{delete_channel_data}() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            DELETE FROM public.{delivery_table} WHERE channel_id = OLD.id;
            DELETE FROM public.{thread_table} WHERE channel_id = OLD.id;
            RETURN OLD;
        END;
        $$
    """)
    for platform in ("qq", "weixin", "github", "connector"):
        accounts = migration_name(f"{platform}_accounts")
        trigger = migration_name(f"{platform}_delete_channel_data")
        op.execute(f"""
            CREATE TRIGGER {trigger} AFTER DELETE ON public.{accounts}
            FOR EACH ROW EXECUTE FUNCTION public.{delete_channel_data}()
        """)


def downgrade() -> None:
    for platform in ("qq", "weixin", "github", "connector"):
        accounts = migration_name(f"{platform}_accounts")
        trigger = migration_name(f"{platform}_delete_channel_data")
        op.execute(f"DROP TRIGGER {trigger} ON public.{accounts}")
    op.execute(f"DROP FUNCTION public.{migration_name('delete_channel_data')}()")
    op.drop_table(migration_name("weixin_messages"))
    op.drop_table(migration_name("qq_messages"))
    op.drop_table(migration_name("github_messages"))
    op.drop_table(migration_name("connector_messages"))
    op.drop_table(migration_name("channel_sends"))
    op.drop_table(migration_name("channel_route_context_resets"))
    op.drop_table(migration_name("weixin_accounts"))
    op.drop_table(migration_name("qq_accounts"))
    op.drop_table(migration_name("github_accounts"))
    op.drop_table(migration_name("connector_accounts"))
    op.drop_table(migration_name("channel_threads"))
    op.drop_index(migration_name("routes_workspace"), table_name=migration_name("channel_routes"))
    op.drop_table(migration_name("channel_routes"))
    op.drop_index(migration_name("delivery_tool_key"), table_name=migration_name("channel_deliveries"))
    op.drop_index(migration_name("delivery_source"), table_name=migration_name("channel_deliveries"))
    op.drop_index(migration_name("delivery_route"), table_name=migration_name("channel_deliveries"))
    op.drop_index(migration_name("delivery_due"), table_name=migration_name("channel_deliveries"))
    op.drop_index(migration_name("delivery_destination"), table_name=migration_name("channel_deliveries"))
    op.drop_table(migration_name("channel_deliveries"))
