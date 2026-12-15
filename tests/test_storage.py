"""Exercise real PostgreSQL constraints and transactions in a fresh per-test schema."""

import asyncio
import os
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, func, select, text, update
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.schema import CreateSchema, DropSchema

from llm_gateway.storage import (
    Alert,
    Attempt,
    Audit,
    Balance,
    Entry,
    Key,
    Ledger,
    Provider,
    Refused,
    Request,
    Team,
)

pytestmark = pytest.mark.integration


@pytest.fixture
def database(monkeypatch):
    url = os.environ.get("TEST_DATABASE_URL")
    if not url:
        pytest.skip("set TEST_DATABASE_URL to a disposable PostgreSQL instance")
    schema = "ledger_test_" + uuid4().hex
    parent = create_engine(url)
    # Only clean up the schema created by this exact test.
    with parent.begin() as conn:
        conn.execute(CreateSchema(schema))
    try:
        scoped = make_url(url).update_query_dict({"options": f"-csearch_path={schema}"})
        monkeypatch.setenv("DATABASE_URL", scoped.render_as_string(hide_password=False))
        command.upgrade(Config("alembic.ini"), "head")
        yield scoped
    finally:
        with parent.begin() as conn:
            conn.execute(DropSchema(schema, cascade=True))
        parent.dispose()


class Clock:
    now = datetime(2030, 1, 31, 23, 59, 59, tzinfo=UTC)

    def __call__(self):
        return self.now


@pytest.fixture
async def ledger(database):
    engine = create_async_engine(database)
    sessions = async_sessionmaker(engine)
    try:
        async with sessions.begin() as session:
            session.add_all(
                Team(id=name, name=name, policy={}, limits={}, daily=100, monthly=100, threshold=60)
                for name in ("a", "b")
            )
            session.add(Provider(name="primary"))
            await session.flush()
            session.add(Key(id="key", team_id="a", digest="digest"))
        yield Ledger(sessions, clock=Clock())
    finally:
        await engine.dispose()


async def reserve(ledger, request="r", attempt="one", *, tokens=50):
    await ledger.reserve(
        "a", request, attempt, "primary", "text", 1, {"version": "v1"}, 15, 70, tokens
    )


@pytest.mark.parametrize("binding", ["daily", "monthly"])
async def test_one_winner_across_sessions_and_idempotent_settlement(ledger, binding):
    async with ledger.sessions.begin() as session:
        team = await session.get(Team, "a")
        if binding == "daily":
            team.monthly = 1000
        else:
            team.daily = 1000
    barrier = asyncio.Barrier(2)
    calls = []

    async def worker(worker_id):
        request_id = f"r{worker_id}"
        independent = Ledger(ledger.sessions, clock=ledger.clock)
        await independent.claim("a", request_id, None, "payload")
        await barrier.wait()
        try:
            await reserve(independent, request_id, worker_id)
        except Refused as exc:
            await independent.finish(request_id, exc.code)
            return exc.code
        await independent.dispatch(worker_id)
        calls.append(worker_id)
        return "sent"

    assert sorted(await asyncio.gather(worker("x"), worker("y"))) == ["budget_exceeded", "sent"]
    assert len(calls) == 1
    balances = await ledger.balances("a")
    assert all(b["held"] == 70 and b["tokens_held"] == 50 for b in balances.values())
    attempt = calls[0]
    await asyncio.gather(
        *(ledger.settle(attempt, 45, 10, 5, "success", 20, operation_id="bill") for _ in range(2))
    )
    await ledger.finish(f"r{attempt}", "success")
    balances = await ledger.balances("a")
    assert balances[binding]["available"] == 55
    for result in balances.values():
        assert result["spent"] == 45 and result["held"] == 0
        assert result["tokens_spent"] == 15 and result["tokens_held"] == 0
    async with ledger.sessions() as session:
        assert await session.scalar(select(func.count()).select_from(Attempt)) == 1
        assert await session.scalar(select(func.count()).select_from(Alert)) == 1
        assert await session.scalar(select(func.sum(Entry.spent))) == 45
        assert await session.scalar(select(func.sum(Entry.held))) == 0
    with pytest.raises(Refused, match="settlement_conflict"):
        await ledger.settle(attempt, 46, 10, 5, "success", 20, operation_id="bill")


async def test_key_race_scope_conflict_and_expiry(ledger):
    async def claim(request):
        try:
            await ledger.claim("a", request, "keyhash", "f")
        except Refused as exc:
            assert exc.status == 409 and exc.code == "duplicate_in_progress"
            return exc.request_id, "denied"
        return request, "winner"

    a, b = await asyncio.gather(claim("r1"), claim("r2"))
    assert {a[1], b[1]} == {"winner", "denied"}
    assert a[0] == b[0]
    await ledger.claim("b", "other", "keyhash", "f")
    with pytest.raises(Refused, match="idempotency_conflict"):
        await ledger.claim("a", "conflict", "keyhash", "different")
    await ledger.finish(a[0], "done")
    with pytest.raises(Refused, match="duplicate_completed"):
        await ledger.claim("a", "again", "keyhash", "f")
    ledger.clock.now += timedelta(days=1)
    await ledger.claim("a", "expired", "keyhash", "f")
    async with ledger.sessions() as session:
        assert (await session.get(Request, a[0])).key is None


async def test_dispatched_crash_cross_month_stays_unresolved(ledger):
    await ledger.claim("a", "r", "kh", "f")
    await reserve(ledger)
    await ledger.dispatch("one")
    ledger.clock.now += timedelta(days=3)
    restarted = Ledger(ledger.sessions, clock=ledger.clock)
    assert await restarted.recover(stale_seconds=60) == 1
    assert await restarted.recover(stale_seconds=60) == 0
    with pytest.raises(Refused, match="duplicate_unresolved"):
        await restarted.claim("a", "again", "kh", "f")
    async with ledger.sessions() as session:
        rows = list(await session.scalars(select(Balance)))
        assert len(rows) == 2 and all(row.held == 70 and row.starts_on.month == 1 for row in rows)
    for _ in range(2):
        await restarted.settle("one", 45, 10, 5, "reconciled", 0, operation_id="invoice-1")
    async with ledger.sessions() as session:
        rows = list(await session.scalars(select(Balance)))
        assert len(rows) == 2 and all(row.held == 0 and row.spent == 45 for row in rows)
        assert (await session.get(Attempt, "one")).reconciled == 45
        assert await session.scalar(select(func.count()).select_from(Audit)) == 1
    assert all(b["available"] == 100 for b in (await restarted.balances("a")).values())
    with pytest.raises(Refused, match="duplicate_completed"):
        await restarted.claim("a", "new", "kh", "f")


async def test_unsent_recovery_releases_and_blocks_late_dispatch(ledger):
    await ledger.claim("a", "r", "key", "f")
    await reserve(ledger)
    ledger.clock.now += timedelta(seconds=80)
    assert await ledger.recover(60) == 1
    assert (await ledger.balances("a"))["daily"]["available"] == 100
    with pytest.raises(Refused, match="attempt_not_available"):
        await ledger.dispatch("one")


@pytest.mark.parametrize(
    ("record", "code"),
    [(Key, "key_revoked"), (Team, "team_disabled"), (Provider, "provider_disabled")],
)
async def test_control_revocation_between_reservation_and_dispatch(ledger, record, code):
    await ledger.claim("a", "r", None, "f", key_id="key")
    await reserve(ledger)
    async with ledger.sessions.begin() as session:
        await session.execute(update(record).values(enabled=False))
    with pytest.raises(Refused, match=code):
        await ledger.dispatch("one")
    await ledger.finish("r", code)
    assert (await ledger.balances("a"))["monthly"]["available"] == 100


async def test_tenant_scope_and_token_caps(ledger):
    with pytest.raises(Refused, match="key_revoked"):
        await ledger.claim("b", "spoof", None, "f", key_id="key")
    await ledger.claim("b", "not-yours", None, "f")
    with pytest.raises(Refused, match="request_not_found"):
        await reserve(ledger, "not-yours")
    await ledger.claim("a", "r", None, "f")
    async with ledger.sessions.begin() as session:
        team = await session.get(Team, "a")
        team.monthly_tokens = 49
    with pytest.raises(Refused, match="token_budget_exceeded"):
        await reserve(ledger)
    assert all(b["held"] == 0 for b in (await ledger.balances("a")).values())
    async with ledger.sessions() as session:
        assert await session.scalar(select(func.count()).select_from(Alert)) == 0
    await reserve(ledger, tokens=49)


async def test_unbilled_retry_and_overrun(ledger):
    await ledger.claim("a", "r", None, "f")
    await reserve(ledger)
    await ledger.dispatch("one")
    await ledger.settle("one", 0, 0, 0, "rejected", 1)
    await reserve(ledger, attempt="two")
    await ledger.dispatch("two")
    await ledger.settle("two", 110, 10, 5, "success", 10)
    await ledger.finish("r", "success")
    current = await ledger.balances("a")
    assert current["daily"]["spent"] == 110
    assert current["daily"]["available"] == 0
    with pytest.raises(Refused, match="team_disabled"):
        await ledger.claim("a", "another", None, "f")
    async with ledger.sessions() as session:
        kinds = list(await session.scalars(select(Alert.kind)))
        assert kinds.count("budget_threshold") == 2
        assert kinds.count("reservation_overrun") == 1


async def test_append_only_and_operation_collision_roll_back(ledger):
    await ledger.claim("a", "r", None, "f")
    await reserve(ledger)
    await ledger.dispatch("one")
    await ledger.settle("one", 0, 0, 0, "rejected", 1, operation_id="key")
    await reserve(ledger, attempt="two")
    await ledger.dispatch("two")
    with pytest.raises(Refused, match="operation_conflict"):
        await ledger.settle("two", 20, 1, 1, "success", 1, operation_id="key")
    with pytest.raises(DBAPIError, match="append only"):
        async with ledger.sessions.begin() as session:
            await session.execute(text("UPDATE ledger_entries SET spent = 0"))
    assert (await ledger.balances("a"))["monthly"]["held"] == 70
    await ledger.settle("two", None, None, None, "unknown", 1)
    await ledger.finish("r", "unknown")
    assert (await ledger.balances("a"))["monthly"]["held"] == 70
