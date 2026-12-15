"""Generate local-only credentials on first boot."""

import hmac
import os
import pathlib
import secrets

from sqlalchemy import create_engine, text


def secret(path: str) -> str:
    f = pathlib.Path(path)
    if not f.exists():
        f.write_text(secrets.token_hex(32))
    return f.read_text()


secret_key = secret("/run/keys/secret")
pw = secret("/run/dashboard/password")
pathlib.Path("/run/metrics/token").write_text(
    hmac.digest(secret_key.encode(), b"fixture-metrics", "sha256").hex()
)
with create_engine(os.environ["DATABASE_URL"]).begin() as db:
    if not db.scalar(text("select 1 from pg_roles where rolname='dashboards'")):
        assert pw.isalnum()
        db.execute(text(f"CREATE ROLE dashboards LOGIN PASSWORD '{pw}'"))
    db.execute(text("grant select on gateway_budget,gateway_usage to dashboards"))
secret("/run/dashboard/admin")
