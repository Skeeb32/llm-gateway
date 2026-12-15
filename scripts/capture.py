"""Capture only approved fixture results for the public routing explorer."""

import json
import os
import time

from demo import admin, base, client, fixtures, mode, send, team


def capture(case):
    client.post(fixtures + "/reset").raise_for_status()
    tid, headers = team("lowest_cost" if case == "cost" else "ordered", case == "local")
    if case in ("fallback", "local"):
        mode("openai", "throttle")
    if case == "local":
        mode("anthropic", "throttle")
    if case == "timeout":
        mode("openai", "stall")
    start = time.monotonic()
    response = send(headers)
    elapsed = round((time.monotonic() - start) * 1000)
    report = (
        client.get(base + "/admin/v1/teams/" + tid + "/usage", headers=admin)
        .raise_for_status()
        .json()
    )
    attempts = [
        {k: a[k] for k in ("provider", "state", "cost", "outcome", "duration_ms")}
        for a in reversed(report["attempts"])
    ]
    balance = report["balances"]["daily"]
    expected = {
        "primary": ["openai"],
        "fallback": ["openai", "anthropic"],
        "local": ["openai", "anthropic", "ollama"],
        "cost": ["anthropic"],
        "timeout": ["openai"],
    }
    assert [a["provider"] for a in attempts] == expected[case]
    assert response.status_code == (504 if case == "timeout" else 200)
    assert (balance["held"] > 0) == (case == "timeout")
    return {
        "status": response.status_code,
        "ms": elapsed,
        "attempts": attempts,
        "trace": response.headers["x-trace-id"],
        "usage": response.json().get("usage"),
        "balances": {k: balance[k] for k in ("spent", "held")},
    }


if __name__ == "__main__":
    if (
        os.getenv("DEMO") != "true"
        or fixtures != "http://127.0.0.1:8091"
        or base != "http://127.0.0.1:8000"
    ):
        raise SystemExit("Requires isolated loopback fixtures")
    try:
        records = {}
        for name in ["primary", "cost", "fallback", "local", "timeout"]:
            records[name] = capture(name)
            if name in ("fallback", "local"):
                time.sleep(1.2)
        print(json.dumps(records))
    finally:
        client.post(fixtures + "/reset")
