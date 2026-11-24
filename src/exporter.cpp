// exporter: SQLite hot -> Parquet (per jam) lewat DuckDB, lalu maju-kan watermark & trim.
//
// Urutan (aman terhadap crash di titik mana pun):
//  1. COPY jam [h0,h1) ke file temp, rename atomik  (idempotent: timpa file yang sama)
//  2. set watermark = h1  (transaksi kecil; view langsung ignore hot < wm)
//  3. hapus baris hot < wm per potongan 60 detik
//  Crash sebelum (2): jam diexport ulang. Crash di (3): sisa dibersihkan siklus berikut.
#include <chrono>
#include <cstdio>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <thread>
#include "duckdb.hpp"
#include "hot_store.hpp"

namespace fs = std::filesystem;
static constexpr int64_t NS_HOUR = 3'600'000'000'000LL;

static int64_t now_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::system_clock::now().time_since_epoch()).count();
}

static void export_hour(duckdb::Connection& con, const std::string& db,
                        const std::string& out, int64_t h0) {
  time_t sec = (time_t)(h0 / 1'000'000'000LL);
  struct tm tm{};
  gmtime_r(&sec, &tm);
  char dir[64];
  snprintf(dir, sizeof dir, "date=%04d-%02d-%02d/hour=%02d",
           tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday, tm.tm_hour);
  fs::path d = fs::path(out) / dir;
  fs::create_directories(d);
  fs::path tmp = d / "part-0.parquet.tmp", fin = d / "part-0.parquet";

  con.Query("DETACH DATABASE IF EXISTS hot");
  auto r = con.Query("ATTACH '" + db + "' AS hot (TYPE sqlite, READ_ONLY)");
  if (r->HasError()) throw std::runtime_error(r->GetError());

  std::string sql =
      "COPY (SELECT t.ts, s.name AS symbol, t.bid_px, t.ask_px, t.bid_qty, t.ask_qty "
      "FROM hot.ticks t JOIN hot.symbols s ON s.id = t.sym "
      "WHERE t.ts >= " + std::to_string(h0) + " AND t.ts < " + std::to_string(h0 + NS_HOUR) +
      " ORDER BY s.name, t.ts) TO '" + tmp.string() +
      "' (FORMAT parquet, COMPRESSION zstd, COMPRESSION_LEVEL 3, ROW_GROUP_SIZE 122880)";
  r = con.Query(sql);
  if (r->HasError()) throw std::runtime_error(r->GetError());
  fs::rename(tmp, fin);  // atomik di filesystem yang sama
  fprintf(stderr, "exported %s (%ju bytes)\n", fin.c_str(), (uintmax_t)fs::file_size(fin));
}

int main(int argc, char** argv) {
  std::string db = "hot.db", out = "data";
  int grace = 120, loop = 0;  // grace: toleransi data telat (detik); loop 0 = sekali jalan
  for (int i = 1; i < argc; ++i) {
    if (!strcmp(argv[i], "--db") && i + 1 < argc) db = argv[++i];
    else if (!strcmp(argv[i], "--out") && i + 1 < argc) out = argv[++i];
    else if (!strcmp(argv[i], "--grace-sec") && i + 1 < argc) grace = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--loop-sec") && i + 1 < argc) loop = atoi(argv[++i]);
  }
  try {
    duckdb::DuckDB ddb(nullptr);
    duckdb::Connection con(ddb);
    con.Query("SET memory_limit='2GB'");
    auto r = con.Query("INSTALL sqlite; LOAD sqlite;");
    if (r->HasError()) throw std::runtime_error(r->GetError());

    HotStore hot(db);
    do {
      int64_t wm = hot.watermark();
      if (wm) hot.delete_range(hot.min_ts(), wm);  // bersihkan sisa crash sebelumnya
      int64_t start = wm ? wm : hot.min_ts();
      if (start) {
        start -= start % NS_HOUR;
        int64_t limit = now_ns() - (int64_t)grace * 1'000'000'000LL;
        limit -= limit % NS_HOUR;  // hanya jam yang sudah penuh + lewat grace
        for (int64_t h0 = start; h0 + NS_HOUR <= limit; h0 += NS_HOUR) {
          export_hour(con, db, out, h0);
          hot.set_watermark(h0 + NS_HOUR);
          hot.delete_range(h0, h0 + NS_HOUR);
        }
      }
      if (loop > 0) std::this_thread::sleep_for(std::chrono::seconds(loop));
    } while (loop > 0);
  } catch (const std::exception& e) {
    fprintf(stderr, "fatal: %s\n", e.what());
    return 1;
  }
  return 0;
}
