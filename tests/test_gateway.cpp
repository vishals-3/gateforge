#include "gateforge/gateway.hpp"
#include <cassert>
#include <cstdio>
using namespace gateforge;
int main() {
  // Routing precedence + backtracking + 404/405
  Router r;
  r.add("GET", "/users/:id", "getUser");
  r.add("GET", "/users/me", "me");
  r.add("POST", "/users/:id", "updateUser");
  r.add("GET", "/files/*path", "files");
  r.add("GET", "/a/b/c", "abc");
  r.add("GET", "/a/:x/d", "axd");
  assert(r.match("GET", "/users/me").handler == "me");
  auto m = r.match("GET", "/users/42");
  assert(m.found && m.params.at("id") == "42");
  assert(r.match("GET", "/files/a/b.txt").params.at("path") == "a/b.txt");
  assert(r.match("GET", "/a/b/d").handler == "axd");  // static dead-end backtracks
  assert(!r.match("DELETE", "/users/42").found);
  assert(r.match("DELETE", "/users/42").path_exists);   // 405
  assert(!r.match("GET", "/nope").path_exists);         // 404

  // GCRA: burst then sustained rate, exact retry-after
  GcraLimiter g(10, 3);  // 10/s, burst 3
  assert(g.allow("k", 0) && g.allow("k", 0) && g.allow("k", 0));
  assert(!g.allow("k", 0));
  assert(g.retry_after_ms("k", 0) == 100);
  assert(g.allow("k", 100) && !g.allow("k", 100));
  assert(g.allow("other", 0));  // per-key isolation

  // Hierarchical: tenant rejection must not burn global quota
  HierarchicalLimiter h;
  h.add_level("global", 1000, 2);
  h.add_level("tenant", 1, 1);
  h.add_level("key", 1000, 100);
  assert(!h.allow({"", "t1", "k1"}, 0));
  assert(h.allow({"", "t1", "k1"}, 0).value() == "tenant");
  assert(!h.allow({"", "t2", "k2"}, 0));  // global still had its 2nd slot

  // Circuit breaker: min sample, ratio trip, half-open probes, re-trip
  CircuitBreaker cb(CircuitBreaker::Config{0.5, 4, 10000, 1000, 2});
  for (int i = 0; i < 3; ++i) { assert(cb.allow(0)); cb.record(false, 0); }
  assert(cb.state() == BreakerState::Closed);  // below min_requests
  assert(cb.allow(0)); cb.record(false, 0);
  assert(cb.state() == BreakerState::Open);
  assert(!cb.allow(500));
  assert(cb.allow(1000) && cb.allow(1000) && !cb.allow(1000));  // probe budget
  cb.record(true, 1000); cb.record(true, 1000);
  assert(cb.state() == BreakerState::Closed);

  // Retry budget: floor, then ratio cap
  RetryBudget rb(0.2, 2, 10000);
  for (int i = 0; i < 100; ++i) rb.on_request(0);
  int retries = 0;
  while (rb.try_retry(0)) ++retries;
  assert(retries == 20);

  // Load balancer: ejection, least-outstanding, consistent hash stability
  LoadBalancer lb(LoadBalancer::Policy::LeastOutstanding);
  lb.add("a"); lb.add("b");
  int i1 = lb.pick(0), i2 = lb.pick(0);
  assert(i1 != i2);
  lb.complete(i1, true, 5, 0); lb.complete(i2, true, 5, 0);
  for (int i = 0; i < 5; ++i) lb.complete(0, false, 5, 0);
  assert(lb.pick(0) == 1);  // a ejected after 5 consecutive failures
  LoadBalancer ch(LoadBalancer::Policy::ConsistentHash);
  ch.add("a"); ch.add("b"); ch.add("c");
  int first = ch.pick(0, "tenant-7");
  ch.complete(first, true, 1, 0);
  assert(ch.pick(0, "tenant-7") == first);

  // Gateway end-to-end: 429, retry-on-idempotent, no retry on POST
  Gateway gw;
  gw.router().add("GET", "/v1/items/:id", "items");
  gw.router().add("POST", "/v1/items", "create");
  gw.limiter().add_level("global", 10000, 10000);
  gw.limiter().add_level("tenant", 1, 1);
  gw.limiter().add_level("key", 10000, 10000);
  gw.lb().add("up1"); gw.lb().add("up2");
  int calls = 0;
  auto flaky = [&](const std::string&) { return UpstreamResult{++calls > 1, 3}; };
  auto resp = gw.handle({"GET", "/v1/items/9", "t1", "k", true}, 0, flaky);
  assert(resp.status == 200 && resp.attempts == 2);
  resp = gw.handle({"GET", "/v1/items/9", "t1", "k", true}, 0, flaky);
  assert(resp.status == 429 && resp.limited_by == "tenant");
  calls = 0;
  auto down = [&](const std::string&) { ++calls; return UpstreamResult{false, 3}; };
  resp = gw.handle({"POST", "/v1/items", "t2", "k", false}, 0, down);
  assert(resp.status == 503 && calls == 1);
  assert(gw.handle({"GET", "/missing", "t3", "k", true}, 0, down).status == 404);
  puts("all gateforge tests passed");
}
