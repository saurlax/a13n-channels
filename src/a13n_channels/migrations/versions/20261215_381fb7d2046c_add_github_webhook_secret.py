"""Store the encrypted GitHub App webhook secret."""

import sqlalchemy as sa
from a13n_service.app_database import migration_name
from alembic import op

revision = "381fb7d2046c"
down_revision = "a84e2d719f56"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(migration_name("github_accounts"), sa.Column("webhook_secret", sa.Text(), nullable=True))


def downgrade() -> None:
    op.drop_column(migration_name("github_accounts"), "webhook_secret")
