#pragma once
#include <atomic>
#include <chrono>
#include <cstdio>
#include <random>
#include <string>
#include <thread>
#include <vector>
#include "spsc_queue.hpp"
#include "types.hpp"

using TickQueue = SpscQueue<Tick, (1u << 14)>;

inline int64_t now_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::system_clock::now().time_since_epoch()).count();
}

// Antarmuka feed. Nanti: BinanceSbeFeed (Beast WS + decoder SBE hasil generate)
// cukup mengisi Tick lalu q.push() seperti SimFeed di bawah.
struct Feed {
  virtual ~Feed() = default;
  virtual void run(TickQueue& q, std::atomic<bool>& stop) = 0;
};

// Simulator: random walk 1 tick/detik/ticker.
class SimFeed : public Feed {
 public:
  explicit SimFeed(int n) : px_(n, 100LL * 100000000LL), rng_(42) {}
  void run(TickQueue& q, std::atomic<bool>& stop) override {
    using namespace std::chrono;
    std::normal_distribution<double> step(0.0, 0.0005);
    std::uniform_int_distribution<int64_t> qty(1'000'000, 5'000'000'000LL);
    while (!stop.load(std::memory_order_relaxed)) {
      int64_t ts = now_ns();
      ts -= ts % 1'000'000'000LL;  // bucket per detik
      for (size_t s = 0; s < px_.size(); ++s) {
        px_[s] += (int64_t)(px_[s] * step(rng_));
        int64_t spread = px_[s] / 10000;  // 1 bps
        Tick t{ts, (int32_t)s, kAgeUnknown, px_[s], px_[s] + spread, qty(rng_), qty(rng_)};
        while (!q.push(t)) {                       // backpressure
          if (stop.load()) return;
          std::this_thread::yield();
        }
      }
      // tidur sampai batas detik berikutnya
      int64_t next = ts + 1'000'000'000LL;
      std::this_thread::sleep_for(nanoseconds(std::max<int64_t>(0, next - now_ns())));
    }
  }
 private:
  std::vector<int64_t> px_;
  std::mt19937_64 rng_;
};
