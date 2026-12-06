// exporter: SQLite hot -> Parquet (per jam) lewat DuckDB, lalu maju-kan watermark & trim.
//
// Urutan (aman terhadap crash di titik mana pun):
//  1. COPY jam [h0,h1) ke file temp, rename atomik  (idempotent: timpa file yang sama)
//  2. set watermark = h1  (transaksi kecil; view langsung ignore hot < wm)
//  3. hapus baris hot < wm per potongan 60 detik
//  Crash sebelum (2): jam diexport ulang. Crash di (3): sisa dibersihkan siklus berikut.
//  4. retensi (opsional): hapus partisi Parquet date=YYYY-MM-DD yang lebih tua dari --keep-days.
//
//   --db PATH         hot DB SQLite (default hot.db)
//   --out DIR         direktori Parquet (default data)
//   --grace-sec N     toleransi data telat sebelum jam dianggap penuh (default 120)
//   --loop-sec N      0 = sekali jalan; >0 = ulangi tiap N detik
//   --keep-days N     simpan N tanggal UTC terakhir (termasuk hari ini); 0 = tanpa penghapusan (default)
//   --mem-mb N        batas memori DuckDB dalam MB (default 2048)
//   --threads N       jumlah thread DuckDB; 0 = bawaan DuckDB (default)
//   --tmp-dir DIR     direktori file sementara DuckDB saat data melebihi batas memori
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <stdexcept>
#include <thread>
#include "duckdb.hpp"
#include "hot_store.hpp"

namespace fs = std::filesystem;
static constexpr int64_t NS_HOUR = 3'600'000'000'000LL;

static int64_t now_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::system_clock::now().time_since_epoch()).count();
}

// --- prune begin
// Hapus partisi tanggal yang lebih tua dari keep_days (UTC, hari ini dihitung). Hanya menyentuh
// direktori bernama persis date=YYYY-MM-DD langsung di bawah `out`; yang lain dibiarkan.
static void prune_old(const std::string& out, int keep_days, int64_t now) {
  if (keep_days <= 0 || !fs::is_directory(out)) return;
  time_t cut_sec = (time_t)(now / 1'000'000'000LL) - (time_t)(keep_days - 1) * 86400;
  struct tm tm{};
  gmtime_r(&cut_sec, &tm);
  char cut[32];
  snprintf(cut, sizeof cut, "date=%04d-%02d-%02d", tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday);
  for (const auto& e : fs::directory_iterator(out)) {
    if (!e.is_directory()) continue;
    const std::string n = e.path().filename().string();
    bool ok = n.size() == 15 && n.compare(0, 5, "date=") == 0 && n[9] == '-' && n[12] == '-';
    for (size_t i = 5; ok && i < n.size(); ++i)
      if (i != 9 && i != 12 && (n[i] < '0' || n[i] > '9')) ok = false;
    if (!ok || n >= cut) continue;
    std::error_code ec;
    auto removed = fs::remove_all(e.path(), ec);
    if (ec) fprintf(stderr, "retensi: gagal menghapus %s: %s\n", n.c_str(), ec.message().c_str());
    else fprintf(stderr, "retensi: dihapus %s (%ju berkas/direktori)\n", n.c_str(), (uintmax_t)removed);
  }
}
// --- prune end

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
  std::string db = "hot.db", out = "data", tmp_dir;
  int grace = 120, loop = 0, keep_days = 0;  // grace: toleransi data telat (detik); loop 0 = sekali jalan
  int mem_mb = 2048, threads = 0;            // threads 0 = bawaan DuckDB
  for (int i = 1; i < argc; ++i) {
    if (!strcmp(argv[i], "--db") && i + 1 < argc) db = argv[++i];
    else if (!strcmp(argv[i], "--out") && i + 1 < argc) out = argv[++i];
    else if (!strcmp(argv[i], "--grace-sec") && i + 1 < argc) grace = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--loop-sec") && i + 1 < argc) loop = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--keep-days") && i + 1 < argc) keep_days = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--mem-mb") && i + 1 < argc) mem_mb = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--threads") && i + 1 < argc) threads = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--tmp-dir") && i + 1 < argc) tmp_dir = argv[++i];
  }
  try {
    duckdb::DuckDB ddb(nullptr);
    duckdb::Connection con(ddb);
    auto run = [&](const std::string& sql) {
      auto r = con.Query(sql);
      if (r->HasError()) throw std::runtime_error(r->GetError());
    };
    run("SET memory_limit='" + std::to_string(mem_mb) + "MB'");
    if (threads > 0) run("SET threads=" + std::to_string(threads));
    if (!tmp_dir.empty()) {
      fs::create_directories(tmp_dir);
      run("SET temp_directory='" + tmp_dir + "'");
    }
    run("INSTALL sqlite; LOAD sqlite;");

    HotStore hot(db);
    do {
      int64_t wm = hot.watermark();
      int64_t lo = hot.min_ts();  // 0 = tabel kosong
      if (wm && lo && lo < wm) {
        hot.delete_range(lo, wm);  // bersihkan sisa crash sebelumnya
        lo = hot.min_ts();
      }
      // Mulai dari data tertua yang masih ada, tidak lebih awal dari watermark.
      // Tabel kosong: tidak ada yang diekspor (tidak membuat file Parquet kosong).
      int64_t start = lo ? std::max(wm, lo) : 0;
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
      prune_old(out, keep_days, now_ns());
      if (loop > 0) std::this_thread::sleep_for(std::chrono::seconds(loop));
    } while (loop > 0);
  } catch (const std::exception& e) {
    fprintf(stderr, "fatal: %s\n", e.what());
    return 1;
  }
  return 0;
}