#pragma once
#include <atomic>
#include <chrono>
#include <cstdio>
#include <memory>
#include <random>
#include <string>
#include <thread>
#include <vector>
#include "spsc_queue.hpp"
#include "types.hpp"

using TickQueue = SpscQueue<Tick, (1u << 14)>;
// Satu antrean event per koneksi (producer = thread koneksi, consumer = pompa event di collector).
using EventQueue = SpscQueue<Event, (1u << 13)>;

struct EventSource {
  EventQueue* q;                            // antrean milik satu koneksi
  const std::atomic<uint64_t>* dropped;     // jumlah event terbuang karena antrean penuh
};

inline int64_t now_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::system_clock::now().time_since_epoch()).count();
}

// Antarmuka feed. Nanti: BinanceSbeFeed (Beast WS + decoder SBE hasil generate)
// cukup mengisi Tick lalu q.push() seperti SimFeed di bawah.
struct Feed {
  virtual ~Feed() = default;
  virtual void run(TickQueue& q, std::atomic<bool>& stop) = 0;
  // Mode event: harus dipanggil sebelum run(). Feed tanpa dukungan event (simulator) membiarkannya kosong.
  virtual void enable_events() {}
  virtual std::vector<EventSource> event_sources() { return {}; }
};

// Simulator: random walk 1 tick/detik/ticker.
class SimFeed : public Feed {
 public:
  explicit SimFeed(int n) : px_(n, 100LL * 100000000LL), rng_(42) {}
  // Simulator ikut mendukung mode event (satu event per simbol per langkah) untuk menguji jalur event.
  void enable_events() override { evq_ = std::make_unique<EventQueue>(); }
  std::vector<EventSource> event_sources() override {
    if (!evq_) return {};
    return {EventSource{evq_.get(), &drop_}};
  }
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
        if (evq_) {
          const int64_t us = now_ns() / 1000;
          if (!evq_->push(Event{us, us, (int32_t)s, kEvQuote, t.bid_px, t.ask_px, t.bid_qty, t.ask_qty}))
            drop_.fetch_add(1, std::memory_order_relaxed);
        }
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
  std::unique_ptr<EventQueue> evq_;
  std::atomic<uint64_t> drop_{0};
};
