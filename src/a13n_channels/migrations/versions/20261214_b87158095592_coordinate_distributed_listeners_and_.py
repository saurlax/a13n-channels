"""coordinate distributed listeners and replies

Revision ID: b87158095592
Revises: eff1f2b86e97
"""

import sqlalchemy as sa
from a13n_service.app_database import migration_name
from alembic import op

revision = "b87158095592"
down_revision = "eff1f2b86e97"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # The upgrade runs after draining the previous release. Its pending sends have no claim.
    op.execute(f"UPDATE {migration_name('channel_sends')} SET status = 'unknown' WHERE status = 'sending'")
    op.execute(f"UPDATE {migration_name('channel_deliveries')} SET status = 'unknown' WHERE status = 'sending'")
    op.create_table(
        migration_name("listener_leases"),
        sa.Column("channel_id", sa.Text(), nullable=False),
        sa.Column("token", sa.Text(), nullable=False),
        sa.Column("status", sa.Text(), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("channel_id", name=op.f(migration_name("listener_leases__pk"))),
    )
    op.add_column(migration_name("channel_sends"), sa.Column("generation", sa.Text(), nullable=True))
    op.add_column(migration_name("channel_sends"), sa.Column("run_id", sa.Text(), nullable=True))
    op.add_column(migration_name("channel_sends"), sa.Column("run_attempt_id", sa.Text(), nullable=True))
    op.add_column(migration_name("channel_sends"), sa.Column("claim_token", sa.Text(), nullable=True))
    op.add_column(migration_name("channel_sends"), sa.Column("error", sa.Text(), nullable=True))
    op.add_column(migration_name("channel_sends"), sa.Column("expires_at", sa.DateTime(timezone=True), nullable=True))
    op.create_index(
        migration_name("send_expiry"), migration_name("channel_sends"), ["status", "expires_at"], unique=False
    )


def downgrade() -> None:
    op.execute(f"UPDATE {migration_name('channel_sends')} SET status = 'unknown' WHERE status = 'sending'")
    op.execute(f"UPDATE {migration_name('channel_sends')} SET status = 'failed' WHERE status = 'queued'")
    op.drop_index(migration_name("send_expiry"), table_name=migration_name("channel_sends"))
    op.drop_column(migration_name("channel_sends"), "expires_at")
    op.drop_column(migration_name("channel_sends"), "error")
    op.drop_column(migration_name("channel_sends"), "claim_token")
    op.drop_column(migration_name("channel_sends"), "run_attempt_id")
    op.drop_column(migration_name("channel_sends"), "run_id")
    op.drop_column(migration_name("channel_sends"), "generation")
    op.drop_table(migration_name("listener_leases"))
