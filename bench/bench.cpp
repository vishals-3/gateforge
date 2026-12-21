#include "gateforge/gateway.hpp"
#include <chrono>
#include <cstdio>
using namespace gateforge;
using Clock = std::chrono::steady_clock;
static double secs(Clock::time_point a, Clock::time_point b) {
  return std::chrono::duration<double>(b - a).count();
}
int main() {
  Router r;
  for (int i = 0; i < 1000; ++i)
    r.add("GET", "/svc" + std::to_string(i) + "/items/:id", "h");
  r.add("GET", "/users/me", "me");
  const int N = 2000000;
  auto t0 = Clock::now();
  long hits = 0;
  for (int i = 0; i < N; ++i)
    hits += r.match("GET", "/svc" + std::to_string(i % 1000) + "/items/42").found;
  auto t1 = Clock::now();
  printf("router: %.0f matches/s (%ld hits, 1001 routes)\n", N / secs(t0, t1), hits);

  GcraLimiter g(1e9, 1e9);
  t0 = Clock::now();
  long ok = 0;
  for (int i = 0; i < N; ++i) ok += g.allow("key" + std::to_string(i % 10000), i);
  t1 = Clock::now();
  printf("gcra: %.0f decisions/s (%ld allowed, 10k keys)\n", N / secs(t0, t1), ok);

  // Limiter accuracy: 100/s sustained, burst 10, offered 1000/s for 10s.
  GcraLimiter acc(100, 10);
  long allowed = 0;
  for (Ms t = 0; t < 10000; ++t) allowed += acc.allow("k", t);
  printf("gcra accuracy: offered 10000 in 10s @100/s burst10 -> allowed %ld (ideal ~1010)\n",
         allowed);

  LoadBalancer lb(LoadBalancer::Policy::PowerOfTwo);
  for (int i = 0; i < 10; ++i) lb.add("up" + std::to_string(i));
  // up0 is 50x slower; P2C should starve it.
  for (int i = 0; i < 20000; ++i) {
    int idx = lb.pick(i);
    lb.complete(idx, true, idx == 0 ? 500 : 10, i);
  }
  printf("p2c picks: slow up0=%ld, others avg=%.0f (of 20000)\n",
         lb.endpoints()[0].picked,
         (20000 - lb.endpoints()[0].picked) / 9.0);

  Gateway gw;
  gw.router().add("GET", "/v1/items/:id", "items");
  gw.limiter().add_level("global", 1e9, 1e9);
  gw.limiter().add_level("tenant", 1e9, 1e9);
  gw.limiter().add_level("key", 1e9, 1e9);
  gw.lb().add("a"); gw.lb().add("b"); gw.lb().add("c");
  auto up = [](const std::string&) { return UpstreamResult{true, 2}; };
  t0 = Clock::now();
  long good = 0;
  for (int i = 0; i < 500000; ++i)
    good += gw.handle({"GET", "/v1/items/1", "t", "k", true}, i, up).status == 200;
  t1 = Clock::now();
  printf("gateway pipeline: %.0f req/s in-process (%ld ok)\n", 500000 / secs(t0, t1), good);
}
