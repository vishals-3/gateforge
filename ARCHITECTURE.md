# Architecture

One header, five composable policies, injected clock. `Gateway::handle`
runs route -> hierarchical limit -> breaker -> LB pick -> upstream ->
record, retrying idempotent failures within the retry budget.

Design choices worth defending in review:
- **GCRA over token bucket**: identical shaping, but state is one double
  (theoretical arrival time) per key and retry-after falls out exactly.
- **Peek/commit split** in the limiter is what makes hierarchy safe:
  checking levels sequentially and committing as you go leaks quota from
  upper levels on lower-level rejections.
- **Breaker min-sample + ratio**, not consecutive-failure count: a
  low-traffic route shouldn't trip on 3 unlucky requests, and a
  high-traffic route at 40% failures is sick even if successes interleave.
- **P2C score = EWMA latency x (outstanding+1)**: pure latency herds onto
  the fastest endpoint until it collapses; the outstanding term is the
  backpressure. Two choices get most of least-loaded's benefit at O(1).
- **Retry budget as a load cap**, not a per-request count: per-request
  "retry 3x" is how a partial outage becomes a retry storm.
- Perf bug found by bench: breaker window in a vector with erase(begin)
  + recount made the pipeline 74k req/s; deque + running failure count
  made it ~2.0M. Policy code on the hot path must be O(1) amortised.
