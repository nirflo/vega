#pragma once
#include <atomic>
#include <cstddef>
#include <vector>

// Single-producer single-consumer ring buffer, lock-free.
template <class T, size_t N>
class SpscQueue {
  static_assert((N & (N - 1)) == 0, "N harus pangkat 2");
 public:
  SpscQueue() : buf_(N) {}
  bool push(const T& v) {
    auto h = head_.load(std::memory_order_relaxed);
    if (h - tail_.load(std::memory_order_acquire) == N) return false;  // penuh
    buf_[h & (N - 1)] = v;
    head_.store(h + 1, std::memory_order_release);
    return true;
  }
  bool pop(T& v) {
    auto t = tail_.load(std::memory_order_relaxed);
    if (t == head_.load(std::memory_order_acquire)) return false;  // kosong
    v = buf_[t & (N - 1)];
    tail_.store(t + 1, std::memory_order_release);
    return true;
  }
 private:
  std::vector<T> buf_;
  alignas(64) std::atomic<size_t> head_{0};
  alignas(64) std::atomic<size_t> tail_{0};
};
