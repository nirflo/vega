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

// Interval keyframe bawaan (detik): satu keyframe per simbol tiap jam.
inline constexpr int kDefaultKeyframeSec = 3600;

// Antarmuka feed. Feed mengeluarkan event lewat antrean di event_sources() (satu antrean per koneksi,
// dibuat saat konstruksi sehingga tersedia sebelum run()).
struct Feed {
  virtual ~Feed() = default;
  // Menjalankan feed sampai `stop`. Kembali setelah semua koneksi dihentikan.
  virtual void run(std::atomic<bool>& stop) = 0;
  virtual std::vector<EventSource> event_sources() = 0;
};

// Simulator: random walk, satu event quote per simbol per detik, plus keyframe berkala.
class SimFeed : public Feed {
 public:
  SimFeed(int n, int keyframe_sec)
      : px_(n, 100LL * 100000000LL), rng_(42), keyframe_us_((int64_t)keyframe_sec * 1'000'000LL),
        evq_(std::make_unique<EventQueue>()) {}

  std::vector<EventSource> event_sources() override { return {EventSource{evq_.get(), &drop_}}; }

  void run(std::atomic<bool>& stop) override {
    using namespace std::chrono;
    std::normal_distribution<double> step(0.0, 0.0005);
    std::uniform_int_distribution<int64_t> qty(1'000'000, 5'000'000'000LL);
    std::vector<int64_t> bq(px_.size(), 0), aq(px_.size(), 0);
    push(Event{0, now_ns() / 1000, -1, ev_flags(kEvConnUp, 0), 0, 0, 0, 0});
    int64_t kf_slot = keyframe_us_ > 0 ? now_ns() / 1000 / keyframe_us_ : 0;
    while (!stop.load(std::memory_order_relaxed)) {
      const int64_t sec = now_ns() / 1'000'000'000LL;
      const int64_t us = now_ns() / 1000;
      if (keyframe_us_ > 0 && us / keyframe_us_ != kf_slot) {
        kf_slot = us / keyframe_us_;
        for (size_t s = 0; s < px_.size(); ++s)
          if (bq[s] > 0)
            push(Event{us, us, (int32_t)s, kEvKeyframe, px_[s], px_[s] + px_[s] / 10000, bq[s], aq[s]});
      }
      for (size_t s = 0; s < px_.size(); ++s) {
        px_[s] += (int64_t)(px_[s] * step(rng_));
        const int64_t spread = px_[s] / 10000;  // 1 bps
        bq[s] = qty(rng_);
        aq[s] = qty(rng_);
        const int64_t t = now_ns() / 1000;
        push(Event{t, t, (int32_t)s, kEvQuote, px_[s], px_[s] + spread, bq[s], aq[s]});
      }
      // tidur sampai batas detik berikutnya
      const int64_t next = (sec + 1) * 1'000'000'000LL;
      std::this_thread::sleep_for(nanoseconds(std::max<int64_t>(0, next - now_ns())));
    }
    push(Event{0, now_ns() / 1000, -1, ev_flags(kEvConnDown, 0), 0, 0, 0, 0});
  }

 private:
  void push(const Event& e) {
    if (!evq_->push(e)) drop_.fetch_add(1, std::memory_order_relaxed);
  }

  std::vector<int64_t> px_;
  std::mt19937_64 rng_;
  int64_t keyframe_us_;
  std::unique_ptr<EventQueue> evq_;
  std::atomic<uint64_t> drop_{0};
};
