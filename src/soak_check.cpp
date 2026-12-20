// soak_check: ukur kesehatan data event di hot DB selama jendela waktu tetap (read-only).
// Tidak menyentuh collector; dijalankan paralel dengan collector yang sedang berjalan.
//
//   --db PATH          default hot.db
//   --warmup-min M     default 3   (M menit pertama tidak diukur)
//   --duration-min N   default 30  (lebar jendela ukur)
//   --min-symbols K    jumlah simbol berbeda minimum yang harus punya quote di jendela (default 1)
// Kode keluar: 0 lulus, 2 gagal, 1 error.
//
// LULUS bila: ada event quote, tidak ada penanda koneksi turun, tidak ada event terbuang, tidak ada menit
// tanpa quote sama sekali, dan jumlah simbol berbeda >= --min-symbols.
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

static constexpr int64_t US_SEC = 1'000'000LL;
static constexpr int64_t US_MIN = 60 * US_SEC;

static int64_t now_us() {
  return std::chrono::duration_cast<std::chrono::microseconds>(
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
  int64_t min_symbols = 1;
  for (int i = 1; i < argc; ++i) {
    if (!strcmp(argv[i], "--db") && i + 1 < argc) db_path = argv[++i];
    else if (!strcmp(argv[i], "--warmup-min") && i + 1 < argc) warm = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--duration-min") && i + 1 < argc) dur = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--min-symbols") && i + 1 < argc) min_symbols = atoll(argv[++i]);
  }

  // Jendela ukur [win_start, win_end) dalam menit penuh (epoch mikrodetik).
  int64_t win_start = now_us() + (int64_t)warm * US_MIN;
  win_start -= win_start % US_MIN;
  const int64_t win_end = win_start + (int64_t)dur * US_MIN;
  fprintf(stderr, "soak_check: warm-up %d menit, ukur %d menit\n", warm, dur);

  // Tunggu sampai jendela selesai + 5 detik (flush terakhir collector).
  while (now_us() < win_end + 5 * US_SEC) std::this_thread::sleep_for(std::chrono::seconds(1));

  sqlite3* db = nullptr;
  try {
    if (sqlite3_open_v2(db_path.c_str(), &db, SQLITE_OPEN_READONLY, nullptr) != SQLITE_OK)
      throw std::runtime_error(std::string("open: ") + sqlite3_errmsg(db));
    sqlite3_busy_timeout(db, 10000);

    // Exporter memindahkan jam penuh ke Parquet lalu menghapusnya dari hot DB:
    // bagian jendela sebelum watermark tidak lagi ada di sini. Watermark dalam ns.
    const int64_t wm_us = scalar(db, "SELECT v FROM meta WHERE k='wm_ev'") / 1000;
    if (wm_us > win_start) {
      fprintf(stderr,
              "soak WARN: exporter sudah memindahkan data sebelum epoch %lld ke Parquet; jendela dipotong\n",
              (long long)(wm_us / US_SEC));
      win_start = std::min(wm_us, win_end);
      win_start -= win_start % US_MIN;
    }

    const std::string range =
        "recv_us >= " + std::to_string(win_start) + " AND recv_us < " + std::to_string(win_end);
    auto count_type = [&](int t) {
      return scalar(db, "SELECT COUNT(*) FROM events WHERE " + range + " AND (flags & 255) = " + std::to_string(t));
    };
    const int64_t quotes = count_type(0), keyframes = count_type(4), ups = count_type(1), downs = count_type(2),
                  drops = count_type(3);
    const int64_t n_sym =
        scalar(db, "SELECT COUNT(DISTINCT sym) FROM events WHERE " + range + " AND (flags & 255) = 0");
    // Menit di jendela yang tidak punya satu pun event quote.
    const int64_t win_min = (win_end - win_start) / US_MIN;
    const int64_t active_min = scalar(
        db, "SELECT COUNT(*) FROM (SELECT DISTINCT recv_us / 60000000 FROM events WHERE " + range +
                " AND (flags & 255) = 0)");
    const int64_t silent_min = win_min - active_min;
    sqlite3_close(db);

    const bool pass = quotes > 0 && downs == 0 && drops == 0 && silent_min == 0 && n_sym >= min_symbols;
    printf("soak window_sec=%lld window_min=%lld silent_min=%lld\n", (long long)((win_end - win_start) / US_SEC),
           (long long)win_min, (long long)silent_min);
    printf("soak events quote=%lld keyframe=%lld conn_up=%lld conn_down=%lld dropped=%lld simbol=%lld\n",
           (long long)quotes, (long long)keyframes, (long long)ups, (long long)downs, (long long)drops,
           (long long)n_sym);
    printf("soak result=%s\n", pass ? "PASS" : "FAIL");
    return pass ? 0 : 2;
  } catch (const std::exception& e) {
    fprintf(stderr, "fatal: %s\n", e.what());
    if (db) sqlite3_close(db);
    return 1;
  }
}
