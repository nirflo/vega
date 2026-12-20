// lat_probe: ukur berapa lama setelah waktu tibanya (recv_us) sebuah event muncul terbaca di hot DB.
// Read-only polling; tidak menyentuh collector. Jalankan paralel dengan collector.
// Ini latency jalur penyimpanan (batch 50 ms + insert), bukan jalur siaran ke model; untuk siaran pakai live_reader.
//
//   --db PATH        default hot.db
//   --seconds N      lama pengukuran (default 60)
//   --poll-ms P      interval polling (default 10)
#include <sqlite3.h>
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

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
  std::string db_path = "hot.db";
  int seconds = 60, poll_ms = 10;
  for (int i = 1; i < argc; ++i) {
    if (!strcmp(argv[i], "--db") && i + 1 < argc) db_path = argv[++i];
    else if (!strcmp(argv[i], "--seconds") && i + 1 < argc) seconds = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--poll-ms") && i + 1 < argc) poll_ms = atoi(argv[++i]);
  }

  sqlite3* db = nullptr;
  sqlite3_stmt* st = nullptr;
  try {
    if (sqlite3_open_v2(db_path.c_str(), &db, SQLITE_OPEN_READONLY, nullptr) != SQLITE_OK)
      throw std::runtime_error(std::string("open: ") + sqlite3_errmsg(db));
    sqlite3_busy_timeout(db, 1000);

    // Titik awal: event terbaru yang sudah ada. Hanya event yang muncul setelah ini dihitung.
    int64_t last = 0;
    {
      sqlite3_stmt* s0 = nullptr;
      if (sqlite3_prepare_v2(db, "SELECT COALESCE(MAX(recv_us),0) FROM events", -1, &s0, nullptr) != SQLITE_OK)
        throw std::runtime_error(std::string("prepare: ") + sqlite3_errmsg(db));
      if (sqlite3_step(s0) == SQLITE_ROW) last = sqlite3_column_int64(s0, 0);
      sqlite3_finalize(s0);
    }

    // Event baru sejak titik terakhir (seek indeks PK, murah).
    if (sqlite3_prepare_v2(db, "SELECT recv_us FROM events WHERE recv_us > ?1 AND (flags & 255) = 0 ORDER BY recv_us",
                           -1, &st, nullptr) != SQLITE_OK)
      throw std::runtime_error(std::string("prepare: ") + sqlite3_errmsg(db));

    fprintf(stderr, "lat_probe: %d detik, polling %d ms\n", seconds, poll_ms);
    std::vector<double> delay_ms;
    const int64_t end = now_us() + (int64_t)seconds * 1'000'000LL;
    while (now_us() < end) {
      sqlite3_bind_int64(st, 1, last);
      const int64_t wall = now_us();
      while (sqlite3_step(st) == SQLITE_ROW) {
        const int64_t r = sqlite3_column_int64(st, 0);
        delay_ms.push_back((double)(wall - r) / 1000.0);
        if (r > last) last = r;
      }
      sqlite3_reset(st);
      std::this_thread::sleep_for(std::chrono::milliseconds(poll_ms));
    }
    sqlite3_finalize(st);
    sqlite3_close(db);

    printf("lat event_to_visible_ms n=%zu min=%.1f med=%.1f p95=%.1f p99=%.1f max=%.1f\n", delay_ms.size(),
           pct(delay_ms, 0.0), pct(delay_ms, 0.5), pct(delay_ms, 0.95), pct(delay_ms, 0.99), pct(delay_ms, 1.0));
    return 0;
  } catch (const std::exception& e) {
    fprintf(stderr, "fatal: %s\n", e.what());
    if (st) sqlite3_finalize(st);
    if (db) sqlite3_close(db);
    return 1;
  }
}
