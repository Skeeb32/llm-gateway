"""Create gateway schema"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "audit_events",
        sa.Column("id", sa.String(), nullable=False),
        sa.Column("actor", sa.String(), nullable=False),
        sa.Column("action", sa.String(), nullable=False),
        sa.Column("target", sa.String(), nullable=False),
        sa.Column("request_id", sa.String(), nullable=False),
        sa.Column("details", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        op.f("ix_audit_events_request_id"), "audit_events", ["request_id"], unique=False
    )
    op.create_table(
        "providers",
        sa.Column("name", sa.String(), nullable=False),
        sa.Column("enabled", sa.Boolean(), nullable=False),
        sa.PrimaryKeyConstraint("name"),
    )
    op.create_table(
        "teams",
        sa.Column("id", sa.String(), nullable=False),
        sa.Column("name", sa.String(), nullable=False),
        sa.Column("enabled", sa.Boolean(), nullable=False),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("policy", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("limits", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("daily", sa.BigInteger(), nullable=False),
        sa.Column("monthly", sa.BigInteger(), nullable=False),
        sa.Column("daily_tokens", sa.BigInteger(), nullable=True),
        sa.Column("monthly_tokens", sa.BigInteger(), nullable=True),
        sa.Column("threshold", sa.Integer(), nullable=False),
        sa.CheckConstraint("daily >= 0 AND monthly >= 0"),
        sa.CheckConstraint("daily_tokens >= 0 AND monthly_tokens >= 0"),
        sa.CheckConstraint("threshold BETWEEN 1 AND 100"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_table(
        "api_keys",
        sa.Column("id", sa.String(), nullable=False),
        sa.Column("team_id", sa.String(), nullable=False),
        sa.Column("digest", sa.String(), nullable=False),
        sa.Column("enabled", sa.Boolean(), nullable=False),
        sa.ForeignKeyConstraint(
            ["team_id"],
            ["teams.id"],
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("digest"),
    )
    op.create_index(op.f("ix_api_keys_team_id"), "api_keys", ["team_id"], unique=False)
    op.create_table(
        "balances",
        sa.Column("team_id", sa.String(), nullable=False),
        sa.Column("period", sa.String(), nullable=False),
        sa.Column("starts_on", sa.Date(), nullable=False),
        sa.Column("held", sa.BigInteger(), nullable=False),
        sa.Column("spent", sa.BigInteger(), nullable=False),
        sa.Column("tokens_held", sa.BigInteger(), nullable=False),
        sa.Column("tokens_spent", sa.BigInteger(), nullable=False),
        sa.CheckConstraint("period IN ('daily', 'monthly')"),
        sa.CheckConstraint("held >= 0 AND spent >= 0 AND tokens_held >= 0 AND tokens_spent >= 0"),
        sa.ForeignKeyConstraint(
            ["team_id"],
            ["teams.id"],
        ),
        sa.PrimaryKeyConstraint("team_id", "period", "starts_on"),
    )
    op.create_table(
        "budget_alerts",
        sa.Column("id", sa.String(), nullable=False),
        sa.Column("team_id", sa.String(), nullable=False),
        sa.Column("kind", sa.String(), nullable=False),
        sa.Column("details", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["team_id"],
            ["teams.id"],
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(op.f("ix_budget_alerts_team_id"), "budget_alerts", ["team_id"], unique=False)
    op.create_table(
        "requests",
        sa.Column("id", sa.String(), nullable=False),
        sa.Column("team_id", sa.String(), nullable=False),
        sa.Column("key_id", sa.String(), nullable=True),
        sa.Column("key", sa.String(), nullable=True),
        sa.Column("fingerprint", sa.String(), nullable=False),
        sa.Column("outcome", sa.String(), nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["key_id"],
            ["api_keys.id"],
        ),
        sa.ForeignKeyConstraint(
            ["team_id"],
            ["teams.id"],
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("team_id", "id"),
        sa.UniqueConstraint("team_id", "key", name="uq_team_claim"),
    )
    op.create_index("ix_request_recovery", "requests", ["outcome", "updated_at"], unique=False)
    op.create_index(op.f("ix_requests_key_id"), "requests", ["key_id"], unique=False)
    op.create_table(
        "attempts",
        sa.Column("id", sa.String(), nullable=False),
        sa.Column("team_id", sa.String(), nullable=False),
        sa.Column("request_id", sa.String(), nullable=False),
        sa.Column("provider", sa.String(), nullable=False),
        sa.Column("model", sa.String(), nullable=False),
        sa.Column("policy_version", sa.Integer(), nullable=False),
        sa.Column("rate", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("estimate", sa.BigInteger(), nullable=False),
        sa.Column("hold", sa.BigInteger(), nullable=False),
        sa.Column("tokens", sa.BigInteger(), nullable=False),
        sa.Column("cost", sa.BigInteger(), nullable=True),
        sa.Column("reconciled", sa.BigInteger(), nullable=True),
        sa.Column("prompt", sa.BigInteger(), nullable=True),
        sa.Column("completion", sa.BigInteger(), nullable=True),
        sa.Column("state", sa.String(), nullable=False),
        sa.Column("outcome", sa.String(), nullable=False),
        sa.Column("duration_ms", sa.BigInteger(), nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint("state IN ('reserved', 'dispatched', 'unknown', 'settled')"),
        sa.CheckConstraint("cost >= 0 AND reconciled >= 0 AND prompt >= 0 AND completion >= 0"),
        sa.CheckConstraint("estimate >= 0 AND hold >= 0 AND tokens >= 0"),
        sa.ForeignKeyConstraint(
            ["provider"],
            ["providers.name"],
        ),
        sa.ForeignKeyConstraint(
            ["team_id", "request_id"],
            ["requests.team_id", "requests.id"],
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_attempt_state", "attempts", ["state", "updated_at"], unique=False)
    op.create_index("ix_attempt_team_usage", "attempts", ["team_id", "created_at"], unique=False)
    op.create_index(op.f("ix_attempts_request_id"), "attempts", ["request_id"], unique=False)
    op.create_index(
        "uq_request_active_attempt",
        "attempts",
        ["request_id"],
        unique=True,
        postgresql_where=sa.text("state <> 'settled'"),
    )
    op.create_table(
        "ledger_entries",
        sa.Column("operation_id", sa.String(), nullable=False),
        sa.Column("attempt_id", sa.String(), nullable=False),
        sa.Column("event", sa.String(), nullable=False),
        sa.Column("spent", sa.BigInteger(), nullable=False),
        sa.Column("held", sa.BigInteger(), nullable=False),
        sa.Column("tokens_spent", sa.BigInteger(), nullable=False),
        sa.Column("tokens_held", sa.BigInteger(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["attempt_id"],
            ["attempts.id"],
        ),
        sa.PrimaryKeyConstraint("operation_id"),
    )
    op.create_index(
        op.f("ix_ledger_entries_attempt_id"), "ledger_entries", ["attempt_id"], unique=False
    )

    op.execute("""
        CREATE FUNCTION gateway_append_only() RETURNS trigger AS $$
        BEGIN
            RAISE EXCEPTION 'Gateway events are append only';
        END;
        $$ LANGUAGE plpgsql
    """)
    for table in ("ledger_entries", "budget_alerts", "audit_events"):
        op.execute(
            f"CREATE TRIGGER preserve_events BEFORE UPDATE OR DELETE OR TRUNCATE "
            f"ON {table} FOR EACH STATEMENT EXECUTE FUNCTION gateway_append_only()"
        )
    op.execute("""
        CREATE VIEW gateway_budget AS
        SELECT team_id, period, starts_on, spent, held,
               CASE period WHEN 'daily' THEN daily ELSE monthly END AS budget,
               tokens_spent, tokens_held,
               CASE period WHEN 'daily' THEN daily_tokens ELSE monthly_tokens END AS token_limit
        FROM balances JOIN teams ON teams.id = balances.team_id
        WHERE starts_on = CASE period WHEN 'daily' THEN (now() AT TIME ZONE 'UTC')::date
                                     ELSE date_trunc('month', now() AT TIME ZONE 'UTC')::date END
    """)
    op.execute("""
        CREATE VIEW gateway_usage AS
        SELECT (created_at AT TIME ZONE 'UTC')::date AS day, team_id, provider, model,
               count(*) AS attempts, sum(prompt) AS prompt_tokens,
               sum(completion) AS completion_tokens, sum(cost) AS charge,
               count(*) FILTER (WHERE state = 'unknown') AS unresolved
        FROM attempts GROUP BY 1, 2, 3, 4
    """)


def downgrade() -> None:
    op.execute("DROP VIEW gateway_usage")
    op.execute("DROP VIEW gateway_budget")
    op.drop_index(op.f("ix_ledger_entries_attempt_id"), table_name="ledger_entries")
    op.drop_table("ledger_entries")
    op.drop_index(
        "uq_request_active_attempt",
        table_name="attempts",
        postgresql_where=sa.text("state <> 'settled'"),
    )
    op.drop_index(op.f("ix_attempts_request_id"), table_name="attempts")
    op.drop_index("ix_attempt_team_usage", table_name="attempts")
    op.drop_index("ix_attempt_state", table_name="attempts")
    op.drop_table("attempts")
    op.drop_index(op.f("ix_requests_key_id"), table_name="requests")
    op.drop_index("ix_request_recovery", table_name="requests")
    op.drop_table("requests")
    op.drop_index(op.f("ix_budget_alerts_team_id"), table_name="budget_alerts")
    op.drop_table("budget_alerts")
    op.drop_table("balances")
    op.drop_index(op.f("ix_api_keys_team_id"), table_name="api_keys")
    op.drop_table("api_keys")
    op.drop_table("teams")
    op.drop_table("providers")
    op.drop_index(op.f("ix_audit_events_request_id"), table_name="audit_events")
    op.drop_table("audit_events")
    op.execute("DROP FUNCTION gateway_append_only()")
