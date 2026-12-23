"""Pin the selected execution identity for explicitly mapped deliveries."""

import sqlalchemy as sa
from a13n_service.app_database import migration_name
from alembic import op

revision = "f13c6805ab92"
down_revision = "381fb7d2046c"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(migration_name("channel_deliveries"), sa.Column("execution_principal_id", sa.Text()))


def downgrade() -> None:
    op.drop_column(migration_name("channel_deliveries"), "execution_principal_id")
