# Shared capacity

Each team has RPM, RPH, TPM and concurrent-request limits. Defaults are 60, 1000, 100000 and 8. Optional burst_rpm, burst_rph and burst_tpm set bucket capacities. One atomic Lua operation checks the request buckets and obtains the concurrency lease. Redis server time controls refill. A token debit precedes each potential generation. Unused known tokens are refunded once. Request admission remains counted even if a later budget check fails.

429 responses identify the blocking dimension and include remaining capacity and reset information. A request larger than the full bucket needs a smaller cap or a policy change. Required state outages fail closed. REDIS_SOFT_FAIL_OPEN permits latency ranking to fall back to configured order if its sampling read fails. Hard checks still require Redis.

Provision memory for per-attempt records, isolate this workload from evictable caches and monitor Redis latency. Scale gateways horizontally while keeping one shared namespace per environment.
