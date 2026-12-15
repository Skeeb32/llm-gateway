"""Short, independent PostgreSQL transactions for idempotency and budget enforcement."""

from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .models import Alert, Attempt, Audit, Balance, Entry, Key, Provider, Request, Team


class Refused(Exception):
    def __init__(self, code: str, status: int, request_id: str | None = None) -> None:
        super().__init__(code)
        self.code, self.status, self.request_id = code, status, request_id


def _windows(timestamp: datetime) -> dict[str, date]:
    today = timestamp.astimezone(UTC).date()
    return {"daily": today, "monthly": today.replace(day=1)}


class Ledger:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self.sessions = sessions
        self.clock = clock

    async def _now(self, session: AsyncSession) -> datetime:
        if self.clock:
            return self.clock().astimezone(UTC)
        stamp: datetime = (await session.execute(select(func.clock_timestamp()))).scalar_one()
        return stamp.astimezone(UTC)

    @staticmethod
    async def _team(session: AsyncSession, team_id: str) -> Team:
        # Serialize budget mutations for a single team, never across teams.
        team = await session.get(Team, team_id, with_for_update={"key_share": True})
        if team is None:
            raise Refused("team_not_found", 404)
        return team

    @staticmethod
    async def _request(session: AsyncSession, team_id: str, request_id: str) -> Request:
        request = await session.scalar(
            select(Request)
            .where(Request.team_id == team_id, Request.id == request_id)
            .with_for_update()
        )
        if request is None:
            raise Refused("request_not_found", 404)
        return request

    @staticmethod
    async def _authorize(
        session: AsyncSession,
        team: Team,
        key_id: str | None,
        provider: str | None = None,
        policy_version: int | None = None,
    ) -> None:
        if not team.enabled:
            raise Refused("team_disabled", 403)
        if policy_version is not None and team.version != policy_version:
            raise Refused("policy_changed", 409)
        if key_id is not None:
            key = await session.get(Key, key_id, with_for_update={"read": True})
            if key is None or key.team_id != team.id or not key.enabled:
                raise Refused("key_revoked", 401)
        if provider is not None:
            route = await session.get(Provider, provider, with_for_update={"read": True})
            if route is None or not route.enabled:
                raise Refused("provider_disabled", 503)

    async def claim(
        self,
        team_id: str,
        request_id: str,
        key: str | None,
        fingerprint: str,
        *,
        key_id: str | None = None,
    ) -> None:
        """Store only a keyed digest of the client key and of the normalized input."""
        async with self.sessions.begin() as session:
            team = await self._team(session, team_id)
            await self._authorize(session, team, key_id)
            now = await self._now(session)
            if key is not None:
                prior = await session.scalar(
                    select(Request)
                    .where(Request.team_id == team_id, Request.key == key)
                    .with_for_update()
                )
                if prior is not None:
                    active = await self._active(session, prior.id)
                    if (
                        prior.outcome == "pending"
                        or active
                        or prior.updated_at + timedelta(days=1) > now
                    ):
                        if prior.fingerprint != fingerprint:
                            raise Refused("idempotency_conflict", 409, prior.id)
                        if active and active.state == "unknown":
                            reason = "unresolved"
                        elif prior.outcome == "pending":
                            reason = "in_progress"
                        else:
                            reason = "completed"
                        raise Refused(f"duplicate_{reason}", 409, prior.id)
                    # Preserve usage and audit history. Only recycle the key after resolution.
                    prior.key = None
                    await session.flush()
            session.add(
                Request(
                    team_id=team_id,
                    id=request_id,
                    key=key,
                    fingerprint=fingerprint,
                    key_id=key_id,
                    created_at=now,
                    updated_at=now,
                )
            )

    @staticmethod
    async def _active(session: AsyncSession, request_id: str) -> Attempt | None:
        active: Attempt | None = await session.scalar(
            select(Attempt)
            .where(Attempt.request_id == request_id, Attempt.state != "settled")
            .with_for_update()
        )

        return active

    @staticmethod
    async def _periods(
        session: AsyncSession,
        team_id: str,
        at: datetime,
        *,
        create: bool,
    ) -> list[Balance]:
        windows = _windows(at)
        if create:
            await session.execute(
                insert(Balance)
                .values(
                    [
                        {"team_id": team_id, "period": period, "starts_on": start}
                        for period, start in windows.items()
                    ]
                )
                .on_conflict_do_nothing()
            )
        rows = await session.scalars(
            select(Balance)
            .where(
                Balance.team_id == team_id,
                ((Balance.period == "daily") & (Balance.starts_on == windows["daily"]))
                | ((Balance.period == "monthly") & (Balance.starts_on == windows["monthly"])),
            )
            .order_by(Balance.period)
            .with_for_update()
        )
        return list(rows)

    @staticmethod
    def _caps(team: Team, period: str) -> tuple[int, int | None]:
        if period == "daily":
            return team.daily, team.daily_tokens
        return team.monthly, team.monthly_tokens

    async def _check_alert(self, session: AsyncSession, team: Team, row: Balance) -> None:
        limit, _ = self._caps(team, row.period)
        exposure = row.spent + row.held
        if not exposure or exposure * 100 < team.threshold * limit:
            return
        await session.execute(
            insert(Alert)
            .values(
                id=f"threshold:{team.id}:{row.period}:{row.starts_on}:{team.threshold}",
                team_id=team.id,
                kind="budget_threshold",
                details={
                    "period": row.period,
                    "starts_on": row.starts_on.isoformat(),
                    "threshold": team.threshold,
                    "exposure": exposure,
                    "limit": limit,
                },
            )
            .on_conflict_do_nothing()
        )

    async def reserve(
        self,
        team_id: str,
        request_id: str,
        attempt_id: str,
        provider: str,
        model: str,
        policy_version: int,
        rate: dict[str, Any],
        estimate: int,
        hold: int,
        tokens: int,
    ) -> None:
        """Atomically admit both windows or roll back everything, including first use."""
        if min(estimate, hold, tokens) < 0:
            raise Refused("invalid_reservation", 400)
        async with self.sessions.begin() as session:
            team = await self._team(session, team_id)
            request = await self._request(session, team_id, request_id)
            await self._authorize(session, team, request.key_id, provider, policy_version)
            if request.outcome != "pending" or await self._active(session, request_id):
                raise Refused("request_not_available", 409)
            now = await self._now(session)
            rows = await self._periods(session, team_id, now, create=True)
            if len(rows) != 2:
                raise RuntimeError("missing budget period")
            for row in rows:
                limit, token_limit = self._caps(team, row.period)
                if row.spent + row.held + hold > limit:
                    raise Refused("budget_exceeded", 403)
                if (
                    token_limit is not None
                    and row.tokens_spent + row.tokens_held + tokens > token_limit
                ):
                    raise Refused("token_budget_exceeded", 403)
                row.held += hold
                row.tokens_held += tokens
                await self._check_alert(session, team, row)
            request.updated_at = now
            session.add(
                Attempt(
                    id=attempt_id,
                    team_id=team_id,
                    request_id=request_id,
                    provider=provider,
                    model=model,
                    policy_version=policy_version,
                    rate=rate,
                    estimate=estimate,
                    hold=hold,
                    tokens=tokens,
                    created_at=now,
                    updated_at=now,
                )
            )
            await session.flush()
            session.add(
                Entry(
                    operation_id=f"reserve:{attempt_id}",
                    attempt_id=attempt_id,
                    event="reserve",
                    held=hold,
                    tokens_held=tokens,
                    created_at=now,
                )
            )

    async def _locked(
        self, session: AsyncSession, attempt_id: str
    ) -> tuple[Team, Request, Attempt]:
        # Discover immutable identifiers, then always lock team -> request -> attempt.
        row = (
            await session.execute(
                select(Attempt.team_id, Attempt.request_id).where(Attempt.id == attempt_id)
            )
        ).one_or_none()
        if row is None:
            raise Refused("attempt_not_found", 404)
        team = await self._team(session, row.team_id)
        request = await self._request(session, row.team_id, row.request_id)
        attempt = await session.get(Attempt, attempt_id, with_for_update=True)
        if attempt is None:
            raise Refused("attempt_not_found", 404)
        return team, request, attempt

    async def dispatch(self, attempt_id: str) -> None:
        """This commit is the point beyond which a worker crash implies possible billing."""
        async with self.sessions.begin() as session:
            team, request, attempt = await self._locked(session, attempt_id)
            if attempt.state != "reserved" or request.outcome != "pending":
                raise Refused("attempt_not_available", 409)
            await self._authorize(
                session, team, request.key_id, attempt.provider, attempt.policy_version
            )
            now = await self._now(session)
            attempt.state = "dispatched"
            request.updated_at = attempt.updated_at = now
            session.add(
                Entry(
                    operation_id=f"dispatch:{attempt_id}",
                    attempt_id=attempt_id,
                    event="dispatch",
                    created_at=now,
                )
            )

    async def settle(
        self,
        attempt_id: str,
        cost: int | None,
        prompt: int | None,
        completion: int | None,
        outcome: str,
        duration_ms: int,
        *,
        operation_id: str | None = None,
        actor: str = "operator",
    ) -> None:
        if any(
            value is not None and value < 0 for value in (cost, prompt, completion, duration_ms)
        ):
            raise Refused("invalid_settlement", 400)
        async with self.sessions.begin() as session:
            team, request, attempt = await self._locked(session, attempt_id)
            now = await self._now(session)
            if attempt.state == "settled":
                if cost is not None and attempt.cost != cost:
                    raise Refused("settlement_conflict", 409)
                return
            if attempt.state == "reserved" and (cost != 0 or prompt or completion):
                raise Refused("attempt_not_dispatched", 409)
            if cost is None and attempt.state == "unknown":
                return
            await self._post(
                session,
                team,
                request,
                attempt,
                now,
                cost,
                prompt,
                completion,
                outcome,
                duration_ms,
                operation_id,
                actor,
            )

    async def _post(
        self,
        session: AsyncSession,
        team: Team,
        request: Request,
        attempt: Attempt,
        now: datetime,
        cost: int | None,
        prompt: int | None,
        completion: int | None,
        outcome: str,
        duration_ms: int,
        operation_id: str | None = None,
        actor: str = "operator",
    ) -> None:
        request.updated_at = attempt.updated_at = now
        attempt.duration_ms = max(attempt.duration_ms, duration_ms)
        attempt.outcome = outcome
        if prompt is not None:
            attempt.prompt = prompt
        if completion is not None:
            attempt.completion = completion
        if cost is None:
            attempt.state = "unknown"
            session.add(
                Entry(
                    operation_id=f"unknown:{attempt.id}",
                    attempt_id=attempt.id,
                    event="unknown",
                    created_at=now,
                )
            )
            return

        reconciling = attempt.state == "unknown"
        if reconciling:
            attempt.reconciled = cost
            session.add(
                Audit(
                    actor=actor,
                    action="reconcile",
                    target=attempt.id,
                    request_id=request.id,
                    details={"cost": cost},
                    created_at=now,
                )
            )
        attempt.state = "settled"
        attempt.cost = cost

        # Incomplete usage with a known nonzero cost consumes the conservative token bound.
        if attempt.prompt is not None and attempt.completion is not None:
            billed_tokens = attempt.prompt + attempt.completion
        elif cost == 0 and not attempt.prompt and not attempt.completion:
            billed_tokens = 0
        else:
            billed_tokens = max(attempt.tokens, (attempt.prompt or 0) + (attempt.completion or 0))
        rows = await self._periods(session, team.id, attempt.created_at, create=False)
        if len(rows) != 2:
            raise RuntimeError("missing original reservation period")
        for row in rows:
            row.spent += cost
            row.held -= attempt.hold
            row.tokens_spent += billed_tokens
            row.tokens_held -= attempt.tokens
            await self._check_alert(session, team, row)

        if cost > attempt.hold or billed_tokens > attempt.tokens:
            # Never discard an actual liability to keep the book balance under a configured cap.
            team.enabled = False
            team.version += 1
            session.add(
                Alert(
                    id=f"overrun:{attempt.id}",
                    team_id=team.id,
                    kind="reservation_overrun",
                    details={
                        "attempt_id": attempt.id,
                        "cost": cost,
                        "hold": attempt.hold,
                        "tokens": billed_tokens,
                        "bound": attempt.tokens,
                    },
                    created_at=now,
                )
            )

        posting_id = f"external:{operation_id}" if operation_id else f"settle:{attempt.id}"
        posted = await session.scalar(
            insert(Entry)
            .values(
                operation_id=posting_id,
                attempt_id=attempt.id,
                event="reconcile" if reconciling else "settle",
                spent=cost,
                held=-attempt.hold,
                tokens_spent=billed_tokens,
                tokens_held=-attempt.tokens,
                created_at=now,
            )
            .on_conflict_do_nothing()
            .returning(Entry.operation_id)
        )
        if posted is None:
            raise Refused("operation_conflict", 409)

    async def _close(
        self, session: AsyncSession, team: Team, request: Request, now: datetime, outcome: str
    ) -> None:
        if request.outcome != "pending":
            return
        active = await self._active(session, request.id)
        if active is not None:
            if active.state == "reserved":
                await self._post(session, team, request, active, now, 0, 0, 0, "unsent", 0)
            elif active.state == "dispatched":
                await self._post(
                    session, team, request, active, now, None, None, None, "outcome_unknown", 0
                )
        request.outcome = outcome
        request.updated_at = now

    async def finish(self, request_id: str, outcome: str) -> None:
        async with self.sessions.begin() as session:
            team_id = await session.scalar(select(Request.team_id).where(Request.id == request_id))
            if team_id is None:
                raise Refused("request_not_found", 404)
            team = await self._team(session, team_id)
            request = await self._request(session, team_id, request_id)
            await self._close(session, team, request, await self._now(session), outcome)

    async def recover(self, stale_seconds: int) -> int:
        """Close up to 500 abandoned requests without replaying any generation."""
        if stale_seconds < 0:
            raise ValueError("negative recovery interval")
        async with self.sessions() as session:
            cutoff = await self._now(session) - timedelta(seconds=stale_seconds)
            pending = (
                await session.execute(
                    select(Request.team_id, Request.id)
                    .where(Request.outcome == "pending", Request.updated_at < cutoff)
                    .order_by(Request.updated_at)
                    .limit(500)
                )
            ).all()
        recovered = 0
        for team_id, request_id in pending:
            async with self.sessions.begin() as session:
                team = await self._team(session, team_id)
                request = await self._request(session, team_id, request_id)
                if request.outcome == "pending" and request.updated_at < cutoff:
                    await self._close(session, team, request, await self._now(session), "abandoned")
                    recovered += 1
        return recovered

    async def balances(self, team_id: str) -> dict[str, dict[str, int | None]]:
        async with self.sessions.begin() as session:
            team = await self._team(session, team_id)
            rows = await self._periods(session, team_id, await self._now(session), create=False)
            by_period = {row.period: row for row in rows}
            result: dict[str, dict[str, int | None]] = {}
            for period in ("daily", "monthly"):
                limit, token_limit = self._caps(team, period)
                row = by_period.get(period)
                held = row.held if row else 0
                spent = row.spent if row else 0
                result[period] = {
                    "spent": spent,
                    "held": held,
                    "limit": limit,
                    "available": max(0, limit - held - spent),
                    "tokens_spent": row.tokens_spent if row else 0,
                    "tokens_held": row.tokens_held if row else 0,
                    "token_limit": token_limit,
                }
            return result
