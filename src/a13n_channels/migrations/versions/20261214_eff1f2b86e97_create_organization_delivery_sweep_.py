"""create organization delivery sweep leases

Revision ID: eff1f2b86e97
Revises: f24b70488ada
"""

import sqlalchemy as sa
from a13n_service.app_database import migration_name
from alembic import op

revision = "eff1f2b86e97"
down_revision = "f24b70488ada"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        migration_name("delivery_sweeps"),
        sa.Column("organization_id", sa.Text(), nullable=False),
        sa.Column("token", sa.Text(), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("organization_id", name=op.f(migration_name("delivery_sweeps__pk"))),
    )


def downgrade() -> None:
    op.drop_table(migration_name("delivery_sweeps"))
