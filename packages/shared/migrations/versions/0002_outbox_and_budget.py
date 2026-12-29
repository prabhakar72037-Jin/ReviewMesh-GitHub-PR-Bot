"""Durable webhook handoff and per-run budget accounting."""

import sqlalchemy as sa
from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "webhook_outbox",
        sa.Column("delivery_id", sa.String(36), primary_key=True),
        sa.Column("fields", sa.JSON(), nullable=False),
    )
    op.add_column(
        "review_runs",
        sa.Column("reserved_tokens", sa.Integer(), nullable=False, server_default="0"),
    )
    op.add_column(
        "review_runs",
        sa.Column(
            "reserved_usd", sa.Numeric(12, 6), nullable=False, server_default="0"
        ),
    )


def downgrade():
    op.drop_column("review_runs", "reserved_usd")
    op.drop_column("review_runs", "reserved_tokens")
    op.drop_table("webhook_outbox")
