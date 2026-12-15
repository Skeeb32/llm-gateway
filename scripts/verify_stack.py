"""Exercise dashboard sources and verify the trace backend receives a real request."""

import time

import httpx

with httpx.Client(timeout=5, trust_env=False) as client:
    trace = client.get("http://gateway:8000/health/ready").headers["x-trace-id"]
    for _ in range(40):
        try:
            targets = (
                client.get(
                    "http://prometheus:9090/api/v1/query", params={"query": 'up{job="gateway"}'}
                )
                .raise_for_status()
                .json()["data"]["result"]
            )
            assert len(targets) == 2 and all(t["value"][1] == "1" for t in targets)
            client.get("http://grafana:3000/api/health").raise_for_status()
            client.get("http://tempo:3200/api/traces/" + trace).raise_for_status()
            print("Verified Grafana health, two scrape targets and trace", trace)
            break
        except (httpx.HTTPError, AssertionError) as exc:
            print("Waiting for telemetry", str(exc))
            time.sleep(2)
    else:
        raise SystemExit("telemetry did not converge")
