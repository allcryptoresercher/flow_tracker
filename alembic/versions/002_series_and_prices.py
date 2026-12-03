"""Price columns, notification events, series and range state."""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "002_series_prices"
down_revision: Union[str, None] = "001_initial"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column("watches", sa.Column("notify_events", postgresql.JSONB(), nullable=True))
    op.add_column("buckets", sa.Column("high", sa.Float(), nullable=True))
    op.add_column("buckets", sa.Column("low", sa.Float(), nullable=True))
    op.add_column("buckets", sa.Column("close", sa.Float(), nullable=True))
    op.create_table(
        "series_state",
        sa.Column("watch_id", sa.Integer(), sa.ForeignKey("watches.id", ondelete="CASCADE"), primary_key=True),
        sa.Column("tf", sa.String(8), primary_key=True),
        sa.Column("direction", sa.String(16), nullable=True),
        sa.Column("started_at", sa.Float(), nullable=False, server_default="0"),
        sa.Column("last_signal_at", sa.Float(), nullable=False, server_default="0"),
        sa.Column("signals", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("start_price", sa.Float(), nullable=False, server_default="0"),
        sa.Column("message_id", sa.Integer(), nullable=True),
        sa.Column("message_at", sa.Float(), nullable=False, server_default="0"),
        sa.Column("last_new_message_at", sa.Float(), nullable=False, server_default="0"),
        sa.Column("prev_direction", sa.String(16), nullable=True),
        sa.Column("prev_sec", sa.Float(), nullable=False, server_default="0"),
        sa.Column("prev_signals", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("prev_price_pct", sa.Float(), nullable=True),
    )
    op.create_table(
        "range_state",
        sa.Column("watch_id", sa.Integer(), sa.ForeignKey("watches.id", ondelete="CASCADE"), primary_key=True),
        sa.Column("tf", sa.String(8), primary_key=True),
        sa.Column("kind", sa.String(16), nullable=True),
        sa.Column("started_at", sa.Float(), nullable=False, server_default="0"),
        sa.Column("low", sa.Float(), nullable=False, server_default="0"),
        sa.Column("high", sa.Float(), nullable=False, server_default="0"),
        sa.Column("confirm_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("pending", sa.String(16), nullable=True),
        sa.Column("message_id", sa.Integer(), nullable=True),
        sa.Column("message_at", sa.Float(), nullable=False, server_default="0"),
        sa.Column("windows_seen", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("price_ready", sa.Boolean(), nullable=False, server_default=sa.false()),
    )


def downgrade() -> None:
    op.drop_table("range_state")
    op.drop_table("series_state")
    op.drop_column("buckets", "close")
    op.drop_column("buckets", "low")
    op.drop_column("buckets", "high")
    op.drop_column("watches", "notify_events")
