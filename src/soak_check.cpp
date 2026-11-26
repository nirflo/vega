// soak_check: ukur kesehatan data di hot DB selama jendela waktu tetap (read-only).
// Tidak menyentuh collector; dijalankan paralel dengan collector yang sedang berjalan.
//
//   --db PATH          default hot.db
//   --warmup-min M     default 3   (M menit pertama tidak diukur)
//   --duration-min N   default 30  (lebar jendela ukur)
//   --expect K         jumlah simbol per detik yang diharapkan (default: otomatis dari data)
// Kode keluar: 0 lulus, 2 gagal, 1 error.
//
// Catatan: exporter memindahkan jam penuh ke Parquet lalu menghapusnya dari hot DB.
// Bagian jendela sebelum watermark dipotong dan ditandai WARN. Untuk uji bersih,
// jalankan tanpa exporter.
#include <sqlite3.h>
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <stdexcept>
#include <string>
#include <thread>

static constexpr int64_t NS_SEC = 1'000'000'000LL;

static int64_t now_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::system_clock::now().time_since_epoch()).count();
}

static int64_t scalar(sqlite3* db, const std::string& sql) {
  sqlite3_stmt* st = nullptr;
  if (sqlite3_prepare_v2(db, sql.c_str(), -1, &st, nullptr) != SQLITE_OK)
    throw std::runtime_error(std::string("prepare: ") + sqlite3_errmsg(db));
  int64_t v = 0;
  if (sqlite3_step(st) == SQLITE_ROW) v = sqlite3_column_int64(st, 0);
  sqlite3_finalize(st);
  return v;
}

int main(int argc, char** argv) {
  std::string db_path = "hot.db";
  int warm = 3, dur = 30;
  int64_t expect = 0;
  for (int i = 1; i < argc; ++i) {
    if (!strcmp(argv[i], "--db") && i + 1 < argc) db_path = argv[++i];
    else if (!strcmp(argv[i], "--warmup-min") && i + 1 < argc) warm = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--duration-min") && i + 1 < argc) dur = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--expect") && i + 1 < argc) expect = atoll(argv[++i]);
  }

  // Jendela ukur [win_start, win_end) dalam detik penuh (epoch ns).
  int64_t win_start = now_ns() + (int64_t)warm * 60 * NS_SEC;
  win_start -= win_start % NS_SEC;
  const int64_t win_end = win_start + (int64_t)dur * 60 * NS_SEC;
  fprintf(stderr, "soak_check: warm-up %d menit, ukur %d menit\n", warm, dur);

  // Tunggu sampai jendela selesai + 5 detik (flush terakhir collector).
  while (now_ns() < win_end + 5 * NS_SEC) std::this_thread::sleep_for(std::chrono::seconds(1));

  sqlite3* db = nullptr;
  try {
    if (sqlite3_open_v2(db_path.c_str(), &db, SQLITE_OPEN_READONLY, nullptr) != SQLITE_OK)
      throw std::runtime_error(std::string("open: ") + sqlite3_errmsg(db));
    sqlite3_busy_timeout(db, 10000);

    // Exporter memindahkan jam penuh ke Parquet lalu menghapusnya dari hot DB:
    // bagian jendela sebelum watermark tidak lagi ada di sini.
    const int64_t wm = scalar(db, "SELECT v FROM meta WHERE k='wm'");
    if (wm > win_start) {
      fprintf(stderr,
              "soak WARN: exporter sudah memindahkan data sebelum epoch %lld ke Parquet; jendela dipotong\n",
              (long long)(wm / NS_SEC));
      win_start = std::min(wm, win_end);
    }

    const std::string range = "ts >= " + std::to_string(win_start) + " AND ts < " + std::to_string(win_end);
    const int64_t n_sym = scalar(db, "SELECT COUNT(DISTINCT sym) FROM ticks WHERE " + range);
    if (expect <= 0) expect = n_sym;
    const int64_t thr = expect * 94 / 100;

    sqlite3_stmt* st = nullptr;
    const std::string q =
        "SELECT COUNT(*), MIN(c), AVG(c), MAX(c), SUM(c < " + std::to_string(thr) + ") FROM "
        "(SELECT COUNT(*) AS c FROM ticks WHERE " + range + " GROUP BY ts)";
    if (sqlite3_prepare_v2(db, q.c_str(), -1, &st, nullptr) != SQLITE_OK)
      throw std::runtime_error(std::string("prepare: ") + sqlite3_errmsg(db));
    int64_t seen = 0, mn = 0, mx = 0, below = 0;
    double avg = 0;
    if (sqlite3_step(st) == SQLITE_ROW) {
      seen = sqlite3_column_int64(st, 0);
      if (seen > 0) {
        mn = sqlite3_column_int64(st, 1);
        avg = sqlite3_column_double(st, 2);
        mx = sqlite3_column_int64(st, 3);
        below = sqlite3_column_int64(st, 4);
      }
    }
    sqlite3_finalize(st);

    const int64_t gaps = scalar(db, "SELECT COUNT(*) FROM gaps WHERE from_ts >= " +
                                        std::to_string(win_start) + " AND from_ts < " +
                                        std::to_string(win_end));
    sqlite3_close(db);

    const int64_t win_sec = (win_end - win_start) / NS_SEC;
    const int64_t missing = win_sec - seen;
    const bool pass = seen > 0 && missing == 0 && below == 0 && gaps == 0;

    printf("soak window_sec=%lld seen_sec=%lld missing_sec=%lld\n",
           (long long)win_sec, (long long)seen, (long long)missing);
    printf("soak rows_per_sec min=%lld avg=%.0f max=%lld below_threshold=%lld (threshold %lld, simbol=%lld)\n",
           (long long)mn, avg, (long long)mx, (long long)below, (long long)thr, (long long)expect);
    printf("soak gaps=%lld\n", (long long)gaps);
    printf("soak result=%s\n", pass ? "PASS" : "FAIL");
    return pass ? 0 : 2;
  } catch (const std::exception& e) {
    fprintf(stderr, "fatal: %s\n", e.what());
    if (db) sqlite3_close(db);
    return 1;
  }
}