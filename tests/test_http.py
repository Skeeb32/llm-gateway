import os
import time
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest

pytestmark = pytest.mark.e2e


@pytest.fixture
def env():
    if "GW_ADMIN" not in os.environ:
        pytest.skip("use make test-e2e")
    urls = [os.environ[k] for k in ("GW_URL", "GW_REPLICA")]
    upstream = os.environ["FIXTURE_URL"]
    admin = {"Authorization": "Bearer " + os.environ["GW_ADMIN"]}
    with httpx.Client(timeout=20) as c:
        c.post(upstream + "/reset").raise_for_status()
        t = (
            c.post(
                urls[0] + "/admin/v1/teams",
                headers=admin,
                json={
                    "name": "HTTP tests",
                    "daily": 100000,
                    "monthly": 100000,
                    "policy": {"routes": ["openai", "anthropic"]},
                },
            )
            .raise_for_status()
            .json()["id"]
        )
        path = urls[0] + "/admin/v1/teams/" + t
        key = c.post(path + "/keys", headers=admin).raise_for_status().json()["key"]
        h = {"Authorization": "Bearer " + key}
        body = {
            "model": "chat-standard",
            "messages": [{"role": "user", "content": "private-marker"}],
        }
        try:
            yield c, urls, upstream, h, body, path, admin
        finally:
            c.post(upstream + "/reset")


def test_duplicate_and_revocation(env):
    c, urls, u, h, b, path, admin = env
    assert c.get(urls[0] + "/v1/models").status_code == 401
    assert c.get(path + "/usage", headers=h).status_code == 401
    h["Idempotency-Key"] = "same"

    def call(url):
        return c.post(url + "/v1/chat/completions", headers=h, json=b)

    with ThreadPoolExecutor(2) as pool:
        assert sorted(r.status_code for r in pool.map(call, urls)) == [200, 409]
    assert sum(c.get(u + "/counts").json().values()) == 1
    b["max_tokens"] = 15
    assert call(urls[1]).json()["error"]["code"] == "idempotency_conflict"
    assert "private-marker" not in c.get(path + "/usage", headers=admin).text
    c.delete(
        path + "/keys/" + h["Authorization"].split()[1].split(".")[0], headers=admin
    ).raise_for_status()
    assert call(urls[1]).status_code == 401


def test_cut_stream(env):
    c, urls, u, h, b, path, admin = env
    c.post(u + "/control/openai", json={"mode": "cut"}).raise_for_status()
    res = c.post(urls[0] + "/v1/chat/completions", headers=h, json={**b, "stream": True})
    assert "delta" in res.text and "error" in res.text and "[DONE]" not in res.text
    assert c.get(u + "/counts").json()["anthropic"] == 0
    assert c.get(path + "/usage", headers=admin).json()["balances"]["daily"]["held"] > 0


def test_unknown_never_replayed(env):
    c, urls, u, h, b, path, admin = env
    time.sleep(5.2)
    c.post(u + "/control/openai", json={"mode": "stall"}).raise_for_status()
    h["Idempotency-Key"] = "timed-out"
    responses = [c.post(url + "/v1/chat/completions", headers=h, json=b) for url in urls]
    assert [r.status_code for r in responses] == [504, 409]
    assert responses[1].json()["error"]["code"] == "duplicate_unresolved"
    assert sum(c.get(u + "/counts").json().values()) == 1


def test_disconnect_keeps_hold(env):
    c, urls, u, h, b, path, admin = env
    time.sleep(5.2)
    c.post(u + "/control/openai", json={"mode": "stream_slow"}).raise_for_status()
    with c.stream(
        "POST", urls[0] + "/v1/chat/completions", headers=h, json={**b, "stream": True}
    ) as stream:
        assert "delta" in next(stream.iter_lines())
    for _ in range(30):
        report = c.get(path + "/usage", headers=admin).raise_for_status().json()
        if report["attempts"][0]["state"] == "unknown":
            break
        time.sleep(0.1)
    assert report["attempts"][0]["state"] == "unknown"
    assert report["balances"]["daily"]["held"] > 0
    assert sum(c.get(u + "/counts").json().values()) == 1


def test_oversize_and_redacted_validation(env):
    c, urls, u, h, b, *_ = env
    endpoint = urls[0] + "/v1/chat/completions"
    res = c.post(endpoint, json={**b, "unexpected": "private-marker"}, headers=h)
    assert res.status_code == 400 and "private-marker" not in res.text
    res = c.post(
        endpoint,
        content=iter([b" " * 200000, b" " * 100000]),
        headers={**h, "Content-Type": "application/json"},
    )
    assert res.status_code == 413
    assert sum(c.get(u + "/counts").json().values()) == 0
