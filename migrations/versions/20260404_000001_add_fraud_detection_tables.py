"""Add fraud detection tables: detected_betlogs, detected_players, game_exceptions.

Revision ID: 20260404_000001
Revises: 20260330_000001
Create Date: 2026-04-04
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision: str = "20260404_000001"
down_revision: Union[str, None] = "20260330_000001"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # Idempotent: initial revision uses Base.metadata.create_all(), which already
    # creates these ORM tables on fresh databases.
    # -- detected_betlogs --
    op.create_table(
        "detected_betlogs",
        sa.Column("id", sa.BigInteger, primary_key=True, autoincrement=True),
        sa.Column("detection_id", sa.String(64), nullable=False),
        sa.Column("detected_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("player_1", sa.String(100), nullable=False),
        sa.Column("player_2", sa.String(100), nullable=False),
        sa.Column("bet_time", sa.DateTime(timezone=True), nullable=False),
        sa.Column("game_provider", sa.String(100), nullable=False),
        sa.Column("game_category", sa.String(100), nullable=False),
        sa.Column("game_name", sa.String(200), nullable=False),
        sa.Column("bet_id", sa.String(100), nullable=False),
        sa.Column("match_id", sa.String(100), nullable=True),
        sa.Column("player_1_result", sa.String(20), nullable=False),
        sa.Column("player_2_result", sa.String(20), nullable=False),
        sa.Column("stake_amount", sa.Numeric(18, 2), nullable=False),
        sa.Column("player_1_payout", sa.Numeric(18, 2), nullable=False),
        sa.Column("player_2_payout", sa.Numeric(18, 2), nullable=False),
        sa.Column("detection_rule", sa.String(100), nullable=False),
        sa.Column("description", sa.Text, nullable=True),
        sa.Column("description_generated_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("token_usage", JSONB, nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.UniqueConstraint("detection_id", name="uq_detected_betlogs_detection_id"),
        schema="core",
        if_not_exists=True,
    )
    op.create_index(
        "ix_detected_betlogs_detection_id",
        "detected_betlogs",
        ["detection_id"],
        schema="core",
        if_not_exists=True,
    )
    op.create_index(
        "ix_detected_betlogs_detected_at",
        "detected_betlogs",
        ["detected_at"],
        schema="core",
        if_not_exists=True,
    )
    op.create_index(
        "ix_detected_betlogs_player_1",
        "detected_betlogs",
        ["player_1"],
        schema="core",
        if_not_exists=True,
    )
    op.create_index(
        "ix_detected_betlogs_player_2",
        "detected_betlogs",
        ["player_2"],
        schema="core",
        if_not_exists=True,
    )
    op.create_index(
        "ix_detected_betlogs_bet_time",
        "detected_betlogs",
        ["bet_time"],
        schema="core",
        if_not_exists=True,
    )
    op.create_index(
        "ix_detected_betlogs_game_provider",
        "detected_betlogs",
        ["game_provider"],
        schema="core",
        if_not_exists=True,
    )
    op.create_index(
        "ix_detected_betlogs_game_category",
        "detected_betlogs",
        ["game_category"],
        schema="core",
        if_not_exists=True,
    )
    op.create_index(
        "ix_detected_betlogs_players",
        "detected_betlogs",
        ["player_1", "player_2"],
        schema="core",
        if_not_exists=True,
    )
    op.create_index(
        "ix_detected_betlogs_bet_time_id",
        "detected_betlogs",
        ["bet_time", "id"],
        schema="core",
        if_not_exists=True,
    )
    op.create_index(
        "ix_detected_betlogs_detected_at_id",
        "detected_betlogs",
        ["detected_at", "id"],
        schema="core",
        if_not_exists=True,
    )

    # -- detected_players --
    op.create_table(
        "detected_players",
        sa.Column("id", sa.BigInteger, primary_key=True, autoincrement=True),
        sa.Column("player_account", sa.String(100), nullable=False),
        sa.Column("detection_level", sa.Integer, nullable=False),
        sa.Column("detection_level_label", sa.String(20), nullable=False),
        sa.Column("risk_level", sa.String(10), nullable=False),
        sa.Column("total_stake_amount", sa.Numeric(18, 2), nullable=False, server_default="0"),
        sa.Column("total_net_win", sa.Numeric(18, 2), nullable=False, server_default="0"),
        sa.Column("has_bonus_orders", sa.Boolean, nullable=False, server_default="false"),
        sa.Column("bonus_order_count", sa.Integer, nullable=False, server_default="0"),
        sa.Column("pending_withdrawal_amount", sa.Numeric(18, 2), nullable=False, server_default="0"),
        sa.Column("success_withdrawal_amount", sa.Numeric(18, 2), nullable=False, server_default="0"),
        sa.Column("ip_shared_with_detected", sa.Boolean, nullable=False, server_default="false"),
        sa.Column("shared_ip_accounts", sa.Text, nullable=True),
        sa.Column("detection_count", sa.Integer, nullable=False, server_default="0"),
        sa.Column("first_detected_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_detected_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("classified_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("is_blacklisted", sa.Boolean, nullable=False, server_default="false"),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.UniqueConstraint("player_account", name="uq_detected_players_player_account"),
        schema="core",
        if_not_exists=True,
    )
    op.create_index(
        "ix_detected_players_player_account",
        "detected_players",
        ["player_account"],
        schema="core",
        if_not_exists=True,
    )
    op.create_index(
        "ix_detected_players_detection_level",
        "detected_players",
        ["detection_level"],
        schema="core",
        if_not_exists=True,
    )
    op.create_index(
        "ix_detected_players_detection_level_label",
        "detected_players",
        ["detection_level_label"],
        schema="core",
        if_not_exists=True,
    )
    op.create_index(
        "ix_detected_players_risk_level",
        "detected_players",
        ["risk_level"],
        schema="core",
        if_not_exists=True,
    )
    op.create_index(
        "ix_detected_players_is_blacklisted",
        "detected_players",
        ["is_blacklisted"],
        schema="core",
        if_not_exists=True,
    )
    op.create_index(
        "ix_detected_players_level_risk",
        "detected_players",
        ["detection_level", "risk_level"],
        schema="core",
        if_not_exists=True,
    )
    op.create_index(
        "ix_detected_players_classified_at_id",
        "detected_players",
        ["classified_at", "id"],
        schema="core",
        if_not_exists=True,
    )

    # -- game_exceptions --
    op.create_table(
        "game_exceptions",
        sa.Column("id", sa.BigInteger, primary_key=True, autoincrement=True),
        sa.Column("game_name", sa.String(200), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.UniqueConstraint("game_name", name="uq_game_exceptions_game_name"),
        schema="core",
        if_not_exists=True,
    )
    op.create_index(
        "ix_game_exceptions_game_name",
        "game_exceptions",
        ["game_name"],
        schema="core",
        if_not_exists=True,
    )


def downgrade() -> None:
    op.drop_table("game_exceptions", schema="core", if_exists=True)
    op.drop_table("detected_players", schema="core", if_exists=True)
    op.drop_table("detected_betlogs", schema="core", if_exists=True)
