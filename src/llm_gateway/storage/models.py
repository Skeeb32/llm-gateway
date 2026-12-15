"""Relational schema. All posted monetary amounts are integer USD microdollars."""

from datetime import date, datetime
from typing import Any
from uuid import uuid4

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class Team(Base):
    __tablename__ = "teams"
    __table_args__ = (
        CheckConstraint("daily >= 0 AND monthly >= 0"),
        CheckConstraint("daily_tokens >= 0 AND monthly_tokens >= 0"),
        CheckConstraint("threshold BETWEEN 1 AND 100"),
    )

    id: Mapped[str] = mapped_column(primary_key=True)
    name: Mapped[str]
    enabled: Mapped[bool] = mapped_column(default=True)
    version: Mapped[int] = mapped_column(default=1)
    policy: Mapped[dict[str, Any]] = mapped_column(JSONB)
    limits: Mapped[dict[str, Any]] = mapped_column(JSONB)
    daily: Mapped[int] = mapped_column(BigInteger)
    monthly: Mapped[int] = mapped_column(BigInteger)
    daily_tokens: Mapped[int | None] = mapped_column(BigInteger)
    monthly_tokens: Mapped[int | None] = mapped_column(BigInteger)
    threshold: Mapped[int] = mapped_column(default=80)


class Key(Base):
    __tablename__ = "api_keys"

    id: Mapped[str] = mapped_column(primary_key=True)
    team_id: Mapped[str] = mapped_column(ForeignKey("teams.id"), index=True)
    digest: Mapped[str] = mapped_column(unique=True)
    enabled: Mapped[bool] = mapped_column(default=True)


class Provider(Base):
    __tablename__ = "providers"

    name: Mapped[str] = mapped_column(primary_key=True)
    enabled: Mapped[bool] = mapped_column(default=True)


class Created:
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class Timestamped(Created):
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class Audit(Created, Base):
    __tablename__ = "audit_events"

    id: Mapped[str] = mapped_column(primary_key=True, default=lambda: uuid4().hex)
    actor: Mapped[str]
    action: Mapped[str]
    target: Mapped[str]
    request_id: Mapped[str] = mapped_column(index=True)
    details: Mapped[dict[str, Any]] = mapped_column(JSONB)


class Request(Timestamped, Base):
    __tablename__ = "requests"
    __table_args__ = (
        UniqueConstraint("team_id", "key", name="uq_team_claim"),
        UniqueConstraint("team_id", "id"),
        Index("ix_request_recovery", "outcome", "updated_at"),
    )

    id: Mapped[str] = mapped_column(primary_key=True)
    team_id: Mapped[str] = mapped_column(ForeignKey("teams.id"))
    key_id: Mapped[str | None] = mapped_column(ForeignKey("api_keys.id"), index=True)
    key: Mapped[str | None]
    fingerprint: Mapped[str]
    outcome: Mapped[str] = mapped_column(default="pending")


class Attempt(Timestamped, Base):
    __tablename__ = "attempts"
    __table_args__ = (
        ForeignKeyConstraint(["team_id", "request_id"], ["requests.team_id", "requests.id"]),
        Index("ix_attempt_team_usage", "team_id", "created_at"),
        Index("ix_attempt_state", "state", "updated_at"),
        Index(
            "uq_request_active_attempt",
            "request_id",
            unique=True,
            postgresql_where=text("state <> 'settled'"),
        ),
        CheckConstraint("state IN ('reserved', 'dispatched', 'unknown', 'settled')"),
        CheckConstraint("estimate >= 0 AND hold >= 0 AND tokens >= 0"),
        CheckConstraint("cost >= 0 AND reconciled >= 0 AND prompt >= 0 AND completion >= 0"),
    )

    id: Mapped[str] = mapped_column(primary_key=True)
    team_id: Mapped[str]
    request_id: Mapped[str] = mapped_column(index=True)
    provider: Mapped[str] = mapped_column(ForeignKey("providers.name"))
    model: Mapped[str]
    policy_version: Mapped[int]
    rate: Mapped[dict[str, Any]] = mapped_column(JSONB)
    estimate: Mapped[int] = mapped_column(BigInteger)
    hold: Mapped[int] = mapped_column(BigInteger)
    tokens: Mapped[int] = mapped_column(BigInteger)
    cost: Mapped[int | None] = mapped_column(BigInteger)
    reconciled: Mapped[int | None] = mapped_column(BigInteger)
    prompt: Mapped[int | None] = mapped_column(BigInteger)
    completion: Mapped[int | None] = mapped_column(BigInteger)
    state: Mapped[str] = mapped_column(default="reserved")
    outcome: Mapped[str] = mapped_column(default="pending")
    duration_ms: Mapped[int] = mapped_column(BigInteger, default=0)


class Balance(Base):
    __tablename__ = "balances"
    __table_args__ = (
        CheckConstraint("period IN ('daily', 'monthly')"),
        CheckConstraint("held >= 0 AND spent >= 0 AND tokens_held >= 0 AND tokens_spent >= 0"),
    )

    team_id: Mapped[str] = mapped_column(ForeignKey("teams.id"), primary_key=True)
    period: Mapped[str] = mapped_column(primary_key=True)
    starts_on: Mapped[date] = mapped_column(primary_key=True)
    held: Mapped[int] = mapped_column(BigInteger, default=0)
    spent: Mapped[int] = mapped_column(BigInteger, default=0)
    tokens_held: Mapped[int] = mapped_column(BigInteger, default=0)
    tokens_spent: Mapped[int] = mapped_column(BigInteger, default=0)


class Entry(Created, Base):
    """One immutable posting. Each delta applies to both original UTC windows."""

    __tablename__ = "ledger_entries"

    operation_id: Mapped[str] = mapped_column(primary_key=True)
    attempt_id: Mapped[str] = mapped_column(ForeignKey("attempts.id"), index=True)
    event: Mapped[str]
    spent: Mapped[int] = mapped_column(BigInteger, default=0)
    held: Mapped[int] = mapped_column(BigInteger, default=0)
    tokens_spent: Mapped[int] = mapped_column(BigInteger, default=0)
    tokens_held: Mapped[int] = mapped_column(BigInteger, default=0)


class Alert(Created, Base):
    __tablename__ = "budget_alerts"

    id: Mapped[str] = mapped_column(primary_key=True)
    team_id: Mapped[str] = mapped_column(ForeignKey("teams.id"), index=True)
    kind: Mapped[str]
    details: Mapped[dict[str, Any]] = mapped_column(JSONB)
