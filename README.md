# gateforge

[![CI](https://github.com/vishals-3/gateforge/actions/workflows/ci.yml/badge.svg)](https://github.com/vishals-3/gateforge/actions/workflows/ci.yml)

An API-gateway data-plane core in header-only C++17 — the policy layer
underneath Envoy/Kong/APISIX-style gateways, built from the algorithms:

- **Routing**: segment trie, static > `:param` > `*wildcard` precedence with
  backtracking (a static dead-end doesn't shadow a param route), 404 vs 405
- **Rate limiting**: GCRA (one timestamp/key, exact burst + retry-after),
  hierarchical global/tenant/api-key quotas with all-or-nothing commit
  (a tenant rejection doesn't burn global quota)
- **Circuit breaker**: failure-ratio over a sliding window, minimum-sample
  guard, half-open with a bounded probe budget
- **Retry budget**: Finagle-style cap so retries add at most ~20% load,
  idempotent requests only
- **Load balancing**: power-of-two-choices scored by EWMA latency x
  outstanding, least-outstanding, consistent hashing (128 vnodes), outlier
  ejection after consecutive failures
- Time is injected (int64 ms): every policy is deterministic in tests,
  no sleeping. Single-threaded per core/event-loop, like Envoy workers.

## Measured (this repo's bench, single thread)

| component | result |
|---|---|
| router, 1,001 routes | ~2.3M matches/s |
| GCRA limiter, 10k keys | ~7.0M decisions/s |
| GCRA accuracy, offered 1,000/s vs 100/s limit, burst 10, 10s | 1,009 allowed (ideal ~1,010) |
| P2C vs a 50x-slower endpoint | slow endpoint gets 199/20,000 picks (~1% vs 10% uniform) |
| full gateway pipeline in-process | ~2.0M req/s |

The pipeline number is policy overhead only (no sockets/TLS/upstream I/O).
A first version scored 74k req/s because the breaker evicted its window
with `vector::erase(begin)` and recounted failures per request; deque +
running count fixed it — see ARCHITECTURE.md.

## Tests

`ctest`: routing precedence/backtracking/404-405, GCRA burst + exact
retry-after + per-key isolation, hierarchical no-burn-on-reject, breaker
min-sample/ratio/half-open probes, retry-budget cap, ejection, consistent-
hash stability, end-to-end 200-with-retry / 429 / no-retry-on-POST.
CI runs Release + ASan/UBSan.

## Honest limits

No HTTP/socket layer, auth, or config plane — this is the policy core a
gateway embeds. Limiter state is in-memory per instance (distributed
limiting needs a shared store or token leasing); GCRA keys are never
evicted; breaker windows are per-gateway, not per-endpoint.
