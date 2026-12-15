import asyncio
import hmac
import secrets
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, Depends, FastAPI, Request, Response
from fastapi.exceptions import RequestValidationError
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, Field
from sqlalchemy import select, text

from . import telemetry as obs
from .config import Policy, Settings
from .controls import Limit
from .pipeline import ChatResponse
from .providers import ChatRequest
from .runtime import Failure, Runtime, failure
from .storage import Attempt, Audit, Key, Provider, Team


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    global rt
    rt = Runtime(Settings(**{}))
    try:
        async with rt.sessions.begin() as db:
            for name in rt.routes:
                if not await db.get(Provider, name):
                    db.add(Provider(name=name))
        yield
    finally:
        await rt.close()


rt: Runtime
app = FastAPI(title="LLM Gateway", lifespan=lifespan)


def bearer(r: Request) -> str:
    v = r.headers.get("authorization", "")
    return v[7:] if v.startswith("Bearer ") and v.isascii() else ""


def admin(r: Request) -> None:
    k = rt.settings.admin_key
    if not k or not hmac.compare_digest(bearer(r), k.get_secret_value()):
        raise Failure("unauthorized", 401)


@app.exception_handler(RequestValidationError)
async def invalid(r: Request, e: Exception) -> Response:
    return failure(Failure("invalid_input", 400), r.state.id)


@app.exception_handler(Failure)
async def failed(r: Request, e: Exception) -> Response:
    return failure(e, r.state.id)


@app.middleware("http")
async def context(r: Request, call_next: Any) -> Response:
    r.state.id = uuid4().hex
    with obs.span(rt.tracer, "gateway", request_id=r.state.id):
        try:
            if r.method in ("POST", "PUT", "PATCH"):
                size = 0
                parts = []
                async for chunk in r.stream():
                    size += len(chunk)
                    if size > rt.settings.max_body:
                        raise Failure("body_too_large", 413)
                    parts.append(chunk)
                r._body = b"".join(parts)
            response: Response = await call_next(r)
        except Exception as e:
            response = failure(e, r.state.id)
        response.headers.setdefault("X-Request-ID", r.state.id)
        response.headers["X-Trace-ID"] = obs.trace_id()
        return response


@app.get("/health")
@app.get("/health/live")
async def live() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/health/ready")
async def ready() -> dict[str, str]:
    async with asyncio.timeout(4):
        await rt.redis.ping()  # type: ignore[misc]
        async with rt.sessions() as db:
            if await db.scalar(text("select version_num from alembic_version")) != "0001":
                raise Failure("schema")
    return await live()


@app.get("/metrics")
async def metrics(r: Request) -> Response:
    k = rt.settings.metrics_key
    if not k or not hmac.compare_digest(bearer(r), k.get_secret_value()):
        raise Failure("unauthorized", 401)
    for name in rt.routes:
        obs.health.labels(name).set(int(await rt.limits.eligible(name)))
    async with rt.sessions() as db:
        for period, value in await db.execute(
            text(
                "select period,max((spent+held)::float/nullif(budget,0)) from gateway_budget group by period"
            )
        ):
            obs.budget.labels(period).set(value or 0)
        obs.pending.set(
            await db.scalar(
                text(
                    "select coalesce(extract(epoch from now()-min(created_at)),0) from attempts where state='unknown'"
                )
            )
        )
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/v1/models")
async def models(r: Request) -> dict[str, Any]:
    t = await rt.tenant(bearer(r))
    return {
        "object": "list",
        "data": [{"id": m, "object": "model", "owned_by": "gateway"} for m in await rt.aliases(t)],
    }


@app.post("/v1/chat/completions")
async def chat(r: Request, body: ChatRequest) -> Response:
    return ChatResponse(
        rt, await rt.tenant(bearer(r)), body, r.state.id, r.headers.get("idempotency-key")
    )


router = APIRouter(prefix="/admin/v1", dependencies=[Depends(admin)])


class Spec(BaseModel):
    name: str = Field(min_length=1, max_length=128)
    policy: Policy
    daily: int = Field(ge=0)
    monthly: int = Field(ge=0)
    limits: Limit = Limit()
    enabled: bool = True
    daily_tokens: int | None = Field(None, ge=0)
    monthly_tokens: int | None = Field(None, ge=0)
    threshold: int = Field(80, ge=1, le=100)


def audit(r: Request, target: str) -> Audit:
    return Audit(
        actor="admin",
        action=r.method + " " + r.scope["route"].path,
        target=target,
        request_id=r.state.id,
        details={},
    )


@router.post("/teams")
@router.put("/teams/{tid}")
async def save(r: Request, spec: Spec, tid: str = "", version: int = 0) -> dict[str, Any]:
    try:
        rt.settings.validate_policy(spec.policy)
    except ValueError as e:
        raise Failure("invalid_policy", 400) from e
    async with rt.sessions.begin() as db:
        if tid:
            t = await db.get(Team, tid, with_for_update=True)
            if not t or version != t.version:
                raise Failure("version_conflict", 409)
            for key, v in spec.model_dump().items():
                setattr(t, key, v)
            t.version += 1
        else:
            t = Team(id=uuid4().hex, version=1, **spec.model_dump())
            db.add(t)
        db.add(audit(r, t.id))
        return {"id": t.id, "version": t.version}


@router.get("/teams", response_model=None)
async def teams() -> list[Any]:
    async with rt.sessions() as db:
        return list(await db.scalars(select(Team).limit(200)))


@router.post("/teams/{tid}/keys")
async def issue(r: Request, tid: str) -> dict[str, str]:
    kid = uuid4().hex
    token = kid + "." + secrets.token_urlsafe(32)
    async with rt.sessions.begin() as db:
        if not await db.get(Team, tid):
            raise Failure("unknown_team", 404)
        db.add(Key(id=kid, team_id=tid, digest=rt.settings.digest("key:" + token)))
        db.add(audit(r, kid))
    return {"id": kid, "key": token}


@router.delete("/teams/{tid}/keys/{kid}")
async def revoke(r: Request, tid: str, kid: str) -> dict[str, bool]:
    async with rt.sessions.begin() as db:
        k = await db.get(Key, kid)
        if not k or k.team_id != tid:
            raise Failure("unknown_key", 404)
        k.enabled = False
        db.add(audit(r, kid))
    return {"enabled": False}


@router.get("/teams/{tid}/usage", response_model=None)
async def usage(tid: str) -> dict[str, Any]:
    async with rt.sessions() as db:
        a = list(
            await db.scalars(
                select(Attempt)
                .where(Attempt.team_id == tid)
                .order_by(Attempt.created_at.desc())
                .limit(100)
            )
        )
    return {"balances": await rt.db.balances(tid), "attempts": a}


@router.get("/providers")
async def health() -> list[Any]:
    return list(await asyncio.gather(*(rt.health_report(n) for n in rt.routes)))


@router.put("/providers/{name}")
async def toggle(r: Request, name: str, enabled: bool) -> dict[str, bool]:
    async with rt.sessions.begin() as db:
        p = await db.get(Provider, name, with_for_update=True)
        if not p:
            raise Failure("unknown_provider", 404)
        p.enabled = enabled
        db.add(audit(r, name))
    return {"enabled": enabled}


app.include_router(router)
