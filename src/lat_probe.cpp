// lat_probe: ukur berapa lama setelah waktu tibanya (recv_us) sebuah event terbaca di log biner.
// Read-only polling pada berkas jam berjalan; tidak menyentuh collector. Jalankan paralel dengan collector.
// Ini latency jalur penyimpanan (batch 50 ms + write), bukan jalur siaran ke model; untuk siaran pakai live_reader.
// Setiap polling hanya memindai byte baru, sehingga hasilnya tidak bergantung pada ukuran berkas.
//
//   --log-dir DIR    direktori log biner (wajib)
//   --seconds N      lama pengukuran (default 60)
//   --poll-ms P      interval polling (default 2)
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <vector>
#include "event_log.hpp"

static int64_t now_us() {
  return std::chrono::duration_cast<std::chrono::microseconds>(
             std::chrono::system_clock::now().time_since_epoch()).count();
}

static double pct(std::vector<double> v, double p) {
  if (v.empty()) return 0.0;
  std::sort(v.begin(), v.end());
  return v[(size_t)(p * (double)(v.size() - 1))];
}

int main(int argc, char** argv) {
  std::string log_dir;
  int seconds = 60, poll_ms = 2;
  for (int i = 1; i < argc; ++i) {
    if (!strcmp(argv[i], "--log-dir") && i + 1 < argc) log_dir = argv[++i];
    else if (!strcmp(argv[i], "--seconds") && i + 1 < argc) seconds = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--poll-ms") && i + 1 < argc) poll_ms = atoi(argv[++i]);
  }
  if (log_dir.empty()) {
    fprintf(stderr, "fatal: --log-dir wajib\n");
    return 1;
  }
  fprintf(stderr, "lat_probe: %d detik, polling %d ms\n", seconds, poll_ms);

  // Pembacaan inkremental: hanya byte baru sejak polling sebelumnya yang dipindai, jadi biaya satu polling
  // tidak ikut membesar bersama ukuran berkas. Titik awal = akhir blok sah yang sudah ada.
  std::string cur_path;
  size_t off = 0;
  {
    auto files = evlog::list_files(log_dir);
    if (!files.empty()) {
      cur_path = files.back().path;
      auto info = evlog::read_file(cur_path, [](const evlog::FileInfo&, const Event*, size_t) {});
      off = (size_t)info.valid_bytes;
    }
  }

  std::vector<double> delay_ms;
  const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(seconds);
  while (std::chrono::steady_clock::now() < end) {
    auto files = evlog::list_files(log_dir);
    if (!files.empty()) {
      if (files.back().path != cur_path) {  // pergantian jam atau bagian baru: baca berkas baru dari awal
        cur_path = files.back().path;
        off = 0;
      }
      const int64_t seen_at = now_us();
      auto info = evlog::read_file(cur_path, [&](const evlog::FileInfo&, const Event* e, size_t n) {
        for (size_t i = 0; i < n; ++i) {
          if (ev_type(e[i].flags) != kEvQuote) continue;
          delay_ms.push_back((double)(seen_at - e[i].recv_us) / 1000.0);
        }
      }, off);
      if (info.header_ok) off = (size_t)info.valid_bytes;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(poll_ms));
  }
  if (delay_ms.empty()) {
    printf("lat event_to_visible_ms n=0\n");
    return 1;
  }
  std::sort(delay_ms.begin(), delay_ms.end());
  printf("lat event_to_visible_ms n=%zu min=%.1f med=%.1f p95=%.1f p99=%.1f max=%.1f\n", delay_ms.size(),
         delay_ms.front(), pct(delay_ms, 0.5), pct(delay_ms, 0.95), pct(delay_ms, 0.99), delay_ms.back());
  return 0;
}
