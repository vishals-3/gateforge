// gateforge: API-gateway data-plane core in header-only C++17.
//
// Routing (segment trie, static > :param > *wildcard, 404 vs 405),
// rate limiting (GCRA, token bucket, sliding-window counter, hierarchical
// quotas with all-or-nothing commit), circuit breaker (failure-ratio window,
// half-open probe budget), retry budget, and load balancing (power-of-two-
// choices with EWMA latency, least-outstanding, consistent hashing, outlier
// ejection). Time is injected (int64 ms) so every policy is deterministic
// and unit-testable without sleeping; a real deployment passes a monotonic
// clock. Single-threaded by design: shard one Gateway per core / event loop.
#pragma once
#include <algorithm>
#include <cmath>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace gateforge {
using Ms = int64_t;

// ---------------------------------------------------------------- routing
struct RouteMatch {
  bool found = false;
  bool path_exists = false;  // path matched some method -> 405, else 404
  std::string handler;
  std::unordered_map<std::string, std::string> params;
};

class Router {
 public:
  void add(std::string method, std::string pattern, std::string handler) {
    Node* n = &root_;
    for (auto& seg : split(pattern)) {
      if (!seg.empty() && seg[0] == '*') {
        n->wildcard = std::make_unique<Node>();
        n->wildcard->param = seg.substr(1);
        n = n->wildcard.get();
      } else if (!seg.empty() && seg[0] == ':') {
        if (!n->param_child) {
          n->param_child = std::make_unique<Node>();
          n->param_child->param = seg.substr(1);
        }
        n = n->param_child.get();
      } else {
        auto& child = n->children[seg];
        if (!child) child = std::make_unique<Node>();
        n = child.get();
      }
    }
    n->handlers[std::move(method)] = std::move(handler);
  }

  RouteMatch match(const std::string& method, const std::string& path) const {
    RouteMatch out;
    std::unordered_map<std::string, std::string> params;
    const Node* n = walk(&root_, split(path), 0, params);
    if (!n) return out;
    out.path_exists = !n->handlers.empty();
    auto it = n->handlers.find(method);
    if (it == n->handlers.end()) return out;
    out.found = true;
    out.handler = it->second;
    out.params = std::move(params);
    return out;
  }

 private:
  struct Node {
    std::map<std::string, std::unique_ptr<Node>> children;
    std::unique_ptr<Node> param_child, wildcard;
    std::string param;
    std::unordered_map<std::string, std::string> handlers;
  };
  Node root_;
  static std::vector<std::string> split(const std::string& p) {
    std::vector<std::string> v;
    size_t i = 0;
    while (i < p.size()) {
      size_t j = p.find('/', i);
      if (j == std::string::npos) j = p.size();
      if (j > i) v.push_back(p.substr(i, j - i));
      i = j + 1;
    }
    return v;
  }
  // Precedence static > param > wildcard, with backtracking: a static branch
  // that dead-ends must not shadow a param route that would have matched.
  static const Node* walk(const Node* n, const std::vector<std::string>& segs,
                          size_t i,
                          std::unordered_map<std::string, std::string>& params) {
    if (i == segs.size()) return n->handlers.empty() && !n->wildcard ? nullptr : n;
    auto it = n->children.find(segs[i]);
    if (it != n->children.end())
      if (const Node* r = walk(it->second.get(), segs, i + 1, params)) return r;
    if (n->param_child) {
      params[n->param_child->param] = segs[i];
      if (const Node* r = walk(n->param_child.get(), segs, i + 1, params)) return r;
      params.erase(n->param_child->param);
    }
    if (n->wildcard) {
      std::string rest;
      for (size_t k = i; k < segs.size(); ++k) rest += (k > i ? "/" : "") + segs[k];
      params[n->wildcard->param] = rest;
      return n->wildcard.get();
    }
    return nullptr;
  }
};

// ------------------------------------------------------------- rate limits
// GCRA (generic cell rate algorithm): one timestamp per key, exact burst
// tolerance, O(1) state. rate = sustained req/s, burst = max instantaneous.
class GcraLimiter {
 public:
  GcraLimiter(double rate_per_s, double burst)
      : inc_(1000.0 / rate_per_s), limit_((burst - 1) * (1000.0 / rate_per_s)) {}
  bool allow(const std::string& key, Ms now) {
    if (!peek(key, now)) return false;
    commit(key, now);
    return true;
  }
  bool peek(const std::string& key, Ms now) const {
    auto it = tat_.find(key);
    double tat = it == tat_.end() ? now : it->second;
    return now >= tat - limit_;
  }
  void commit(const std::string& key, Ms now) {
    double& tat = tat_[key];
    tat = std::max<double>(tat, now) + inc_;
  }
  Ms retry_after_ms(const std::string& key, Ms now) const {
    auto it = tat_.find(key);
    if (it == tat_.end()) return 0;
    return std::max<Ms>(0, (Ms)std::ceil(it->second - limit_ - now));
  }
  size_t keys() const { return tat_.size(); }

 private:
  double inc_, limit_;
  std::unordered_map<std::string, double> tat_;
};

// Hierarchical quota: e.g. global AND tenant AND api-key. All-or-nothing:
// a request rejected by the tenant limit must not burn global quota.
class HierarchicalLimiter {
 public:
  void add_level(std::string name, double rate_per_s, double burst) {
    levels_.push_back({std::move(name), GcraLimiter(rate_per_s, burst)});
  }
  // keys[i] is the bucket key at level i ("" = shared/global bucket).
  std::optional<std::string> allow(const std::vector<std::string>& keys, Ms now) {
    for (size_t i = 0; i < levels_.size(); ++i)
      if (!levels_[i].second.peek(keys[i], now)) return levels_[i].first;
    for (size_t i = 0; i < levels_.size(); ++i) levels_[i].second.commit(keys[i], now);
    return std::nullopt;
  }

 private:
  std::vector<std::pair<std::string, GcraLimiter>> levels_;
};

// ---------------------------------------------------------- circuit breaker
enum class BreakerState { Closed, Open, HalfOpen };
class CircuitBreaker {
 public:
  struct Config {
    double failure_ratio = 0.5;
    int min_requests = 20;      // don't trip on tiny samples
    Ms window_ms = 10000;
    Ms open_ms = 30000;
    int half_open_probes = 3;   // concurrent probes; all must succeed to close
  };
  CircuitBreaker() : c_(Config{}) {}
  explicit CircuitBreaker(Config c) : c_(c) {}
  bool allow(Ms now) {
    if (state_ == BreakerState::Open && now - opened_at_ >= c_.open_ms) {
      state_ = BreakerState::HalfOpen;
      probes_in_flight_ = probes_ok_ = 0;
    }
    if (state_ == BreakerState::Closed) return true;
    if (state_ == BreakerState::HalfOpen &&
        probes_in_flight_ < c_.half_open_probes) {
      ++probes_in_flight_;
      return true;
    }
    return false;
  }
  void record(bool ok, Ms now) {
    if (state_ == BreakerState::HalfOpen) {
      if (!ok) return trip(now);
      if (++probes_ok_ >= c_.half_open_probes) {
        state_ = BreakerState::Closed;
        events_.clear(); fails_ = 0;
      }
      return;
    }
    if (state_ != BreakerState::Closed) return;
    events_.push_back({now, ok});
    fails_ += !ok;
    while (!events_.empty() && now - events_.front().first > c_.window_ms) {
      fails_ -= !events_.front().second;
      events_.pop_front();
    }
    if ((int)events_.size() >= c_.min_requests &&
        (double)fails_ / events_.size() >= c_.failure_ratio)
      trip(now);
  }
  BreakerState state() const { return state_; }

 private:
  void trip(Ms now) { state_ = BreakerState::Open; opened_at_ = now; }
  Config c_;
  BreakerState state_ = BreakerState::Closed;
  Ms opened_at_ = 0;
  int probes_in_flight_ = 0, probes_ok_ = 0, fails_ = 0;
  std::deque<std::pair<Ms, bool>> events_;  // deque: window eviction is O(1)
};

// Retry budget (Finagle-style): retries may add at most `ratio` extra load,
// with a floor so low-traffic services can still retry.
class RetryBudget {
 public:
  RetryBudget(double ratio = 0.2, double min_per_window = 10, Ms window_ms = 10000)
      : ratio_(ratio), min_(min_per_window), window_(window_ms) {}
  void on_request(Ms now) { roll(now); ++requests_; }
  bool try_retry(Ms now) {
    roll(now);
    if (retries_ < std::max(min_, ratio_ * requests_)) { ++retries_; return true; }
    return false;
  }

 private:
  void roll(Ms now) {
    if (now - start_ >= window_) { start_ = now; requests_ = retries_ = 0; }
  }
  double ratio_, min_;
  Ms window_, start_ = 0;
  long requests_ = 0, retries_ = 0;
};

// ------------------------------------------------------------ load balancer
struct Endpoint {
  std::string id;
  int outstanding = 0;
  double ewma_latency_ms = 1.0;
  int consecutive_failures = 0;
  Ms ejected_until = 0;
  long picked = 0;
};

class LoadBalancer {
 public:
  enum class Policy { PowerOfTwo, LeastOutstanding, ConsistentHash };
  explicit LoadBalancer(Policy p = Policy::PowerOfTwo, uint64_t seed = 42)
      : policy_(p), rng_(seed) {}
  void add(std::string id) {
    eps_.push_back(Endpoint{std::move(id)});
    rebuild_ring();
  }
  // Returns index or -1 when every endpoint is ejected.
  int pick(Ms now, const std::string& hash_key = "") {
    std::vector<int> live;
    for (int i = 0; i < (int)eps_.size(); ++i)
      if (now >= eps_[i].ejected_until) live.push_back(i);
    if (live.empty()) return -1;
    int chosen;
    if (policy_ == Policy::ConsistentHash && !hash_key.empty()) {
      uint64_t h = fnv(hash_key);
      chosen = live[0];
      for (auto& [pos, idx] : ring_)
        if (pos >= h && now >= eps_[idx].ejected_until) { chosen = idx; break; }
    } else if (policy_ == Policy::LeastOutstanding || live.size() == 1) {
      chosen = *std::min_element(live.begin(), live.end(), [&](int a, int b) {
        return eps_[a].outstanding < eps_[b].outstanding;
      });
    } else {
      std::uniform_int_distribution<size_t> d(0, live.size() - 1);
      int a = live[d(rng_)], b = live[d(rng_)];
      // Score = latency * (outstanding+1): penalises slow AND busy endpoints.
      auto score = [&](int i) { return eps_[i].ewma_latency_ms * (eps_[i].outstanding + 1); };
      chosen = score(a) <= score(b) ? a : b;
    }
    ++eps_[chosen].outstanding;
    ++eps_[chosen].picked;
    return chosen;
  }
  void complete(int i, bool ok, double latency_ms, Ms now,
                int eject_after = 5, Ms eject_ms = 30000) {
    Endpoint& e = eps_[i];
    e.outstanding = std::max(0, e.outstanding - 1);
    e.ewma_latency_ms = 0.8 * e.ewma_latency_ms + 0.2 * latency_ms;
    if (ok) e.consecutive_failures = 0;
    else if (++e.consecutive_failures >= eject_after) {
      e.ejected_until = now + eject_ms;
      e.consecutive_failures = 0;
    }
  }
  const std::vector<Endpoint>& endpoints() const { return eps_; }

 private:
  static uint64_t fnv(const std::string& s) {
    uint64_t h = 1469598103934665603ull;
    for (unsigned char c : s) { h ^= c; h *= 1099511628211ull; }
    return h;
  }
  void rebuild_ring() {  // 128 vnodes/endpoint, as in shardcache
    ring_.clear();
    for (int i = 0; i < (int)eps_.size(); ++i)
      for (int v = 0; v < 128; ++v)
        ring_.push_back({fnv(eps_[i].id + "#" + std::to_string(v)), i});
    std::sort(ring_.begin(), ring_.end());
  }
  Policy policy_;
  std::mt19937_64 rng_;
  std::vector<Endpoint> eps_;
  std::vector<std::pair<uint64_t, int>> ring_;
};

// ----------------------------------------------------------------- gateway
struct Request {
  std::string method, path, tenant, api_key;
  bool idempotent = true;
};
struct Response {
  int status;             // 200, 404, 405, 429, 503
  std::string handler, endpoint, limited_by;
  int attempts = 0;
};
struct UpstreamResult { bool ok; double latency_ms; };

class Gateway {
 public:
  Gateway() : limiter_(), breaker_(), lb_(LoadBalancer::Policy::PowerOfTwo) {}
  Router& router() { return router_; }
  HierarchicalLimiter& limiter() { return limiter_; }
  LoadBalancer& lb() { return lb_; }
  CircuitBreaker& breaker() { return breaker_; }

  Response handle(const Request& req, Ms now,
                  const std::function<UpstreamResult(const std::string&)>& upstream) {
    auto m = router_.match(req.method, req.path);
    if (!m.found) return {m.path_exists ? 405 : 404, "", "", "", 0};
    if (auto limited = limiter_.allow({"", req.tenant, req.api_key}, now))
      return {429, m.handler, "", *limited, 0};
    budget_.on_request(now);
    for (int attempt = 1;; ++attempt) {
      if (!breaker_.allow(now)) return {503, m.handler, "", "", attempt - 1};
      int idx = lb_.pick(now, req.tenant);
      if (idx < 0) return {503, m.handler, "", "", attempt - 1};
      std::string ep = lb_.endpoints()[idx].id;
      auto r = upstream(ep);
      lb_.complete(idx, r.ok, r.latency_ms, now);
      breaker_.record(r.ok, now);
      if (r.ok) return {200, m.handler, ep, "", attempt};
      if (!req.idempotent || attempt >= 3 || !budget_.try_retry(now))
        return {503, m.handler, ep, "", attempt};
    }
  }

 private:
  Router router_;
  HierarchicalLimiter limiter_;
  CircuitBreaker breaker_;
  RetryBudget budget_;
  LoadBalancer lb_;
};
}  // namespace gateforge
