"""Run from inside the isolated Compose network or with the local test environment."""

import asyncio
import os
import statistics
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import httpx
from redis.asyncio import Redis

from llm_gateway.controls import Controls

base = os.getenv("GW_URL", "http://gateway:8000")
replica = os.getenv("GW_REPLICA", "http://replica:8000")
fixtures = os.environ["FIXTURE_URL"]
admin = {"Authorization": "Bearer " + os.environ["GW_ADMIN"]}
client = httpx.Client(timeout=22, trust_env=False)


async def expected_fastest():
    # Read the same shared sample set as the router. A repeated demo can be warm.
    redis = Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
    try:
        controls = Controls(redis)
        routes = ["openai", "anthropic"]
        p95 = await controls.latencies(routes, "chat-standard:False:1:2")
        return min(routes, key=p95.__getitem__) if len(p95) == 2 else routes[0]
    finally:
        await redis.aclose()


def post(path, data):
    return (
        client.post(base + "/admin/v1/" + path, json=data, headers=admin).raise_for_status().json()
    )


def team(mode="ordered", local=False, budget=1000000):
    routes = ["openai"] if mode == "required_provider" else ["openai", "anthropic"]
    if local:
        routes.append("ollama")
    tid = post(
        "teams",
        dict(
            name="Demo " + mode,
            daily=budget,
            monthly=budget,
            policy=dict(mode=mode, routes=routes, allow_local=local),
        ),
    )["id"]
    key = post(f"teams/{tid}/keys", {})["key"]
    return tid, {"Authorization": "Bearer " + key}


def send(headers, host=base, stream=False):
    return client.post(
        host + "/v1/chat/completions",
        headers=headers,
        json={
            "model": "chat-standard",
            "messages": [{"role": "user", "content": "hello!"}],
            "max_completion_tokens": 40,
            "stream": stream,
        },
    )


def mode(provider, value):
    client.post(fixtures + "/control/" + provider, json={"mode": value}).raise_for_status()


def show(case, t, expected, status=200):
    tid, h = t
    res = send(h)
    rid = res.headers["x-request-id"]
    a = (
        client.get(base + "/admin/v1/teams/" + tid + "/usage", headers=admin)
        .raise_for_status()
        .json()["attempts"]
    )
    rows = [x for x in a if x["request_id"] == rid]
    actual = res.headers.get("x-gateway-provider", "-")
    print(
        case,
        expected,
        actual,
        res.status_code,
        len(rows),
        [x["state"] for x in rows],
        rid,
        "http://localhost:3000/api/datasources/proxy/uid/tempo/api/traces/"
        + res.headers["x-trace-id"],
    )
    assert res.status_code == status and actual == expected, res.text
    return rows


if __name__ == "__main__":
    client.post(fixtures + "/reset").raise_for_status()
    c = team("required_provider")
    if "key" in sys.argv:
        print(c[1]["Authorization"][7:])
    elif "smoke" in sys.argv:
        assert send(c[1]).status_code == 200
        assert "data: [DONE]" in send(c[1], replica, True).text
        print("JSON and SSE passed on two replicas")
    elif "load" in sys.argv:
        time.sleep(5.2)
        assert send(c[1]).status_code == 200  # One recovery probe before concurrent traffic

        def bench(i):
            r = send(c[1], [base, replica][i % 2])
            return r.status_code, r.elapsed.total_seconds()

        with ThreadPoolExecutor(4) as pool:
            results = list(pool.map(bench, range(40)))
        values = sorted(v for _, v in results)
        print(
            "concurrency 4, p50",
            statistics.median(values),
            "p95",
            values[37],
            "errors",
            sum(s != 200 for s, _ in results),
        )
        assert all(s == 200 for s, _ in results)
        spent = (
            client.get(base + "/admin/v1/teams/" + c[0] + "/usage", headers=admin)
            .raise_for_status()
            .json()["balances"]["daily"]
        )
        assert spent["spent"] == 41 * 15 and spent["held"] == 0, spent
    else:
        time.sleep(5.2)
        try:
            print("case expected actual status attempts settlements request trace")
            show("A", team("lowest_cost"), "anthropic")
            show("B", team("lowest_latency"), asyncio.run(expected_fastest()))
            show("C", c, "openai")
            mode("openai", "throttle")
            assert len(show("fallback", team(), "anthropic")) == 2
            mode("anthropic", "throttle")
            show("D", team(local=True), "ollama")
            client.post(fixtures + "/reset")
            time.sleep(1.2)
            mode("openai", "slow")
            race = team("required_provider", budget=100)
            with ThreadPoolExecutor(2) as pool:
                codes = sorted(
                    r.status_code for r in pool.map(lambda url: send(race[1], url), [base, replica])
                )
            assert codes == [200, 403], codes
            print("budget race", codes)
            mode("openai", "stall")
            assert show("unknown", team(), "-", 504)[0]["state"] == "unknown"
        finally:
            client.post(fixtures + "/reset")
