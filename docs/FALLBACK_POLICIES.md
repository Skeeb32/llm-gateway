# Retry and stream contract

Attempts include the first dispatch. Each eligible route is tried at most once, up to three routes, within one request deadline. Backoff uses jitter. A documented pre-generation throttle cools down the affected route. An unsent connect failure can advance the chain. Authentication failures, invalid inputs and refusals stop it.

An ambiguous write, lost response, incomplete frame or timeout after dispatch can mean a billable generation. Keep the same team and `Idempotency-Key` when checking duplicates. A 409 returns the prior request ID for an identical claim. A changed payload conflicts. Resolved claims can be recycled after 24 hours. Unresolved work retains protection. Keys are optional, so automatic client retries without keys can duplicate work.

The first SSE chunk commits the response. Subsequent failures terminate with a sanitized error if writable. A missing success marker means incomplete delivery. Never append another model's answer. A client disconnect cancels upstream reads without proving billing stopped.
