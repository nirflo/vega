// exporter: SQLite hot -> Parquet (per jam) lewat DuckDB, lalu maju-kan watermark & trim.
//
// Urutan (aman terhadap crash di titik mana pun):
//  1. Jam [h0,h1) diekspor ke <out>/.tmp-export, dipecah jadi beberapa file (shard) menurut rentang
//     nama simbol agar sort per file kecil. Lalu direktori jam diganti sekaligus (idempotent: tidak ada
//     file shard yatim bila jumlah shard berubah antar percobaan).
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
//   --shard-rows N    0 = satu file per jam (default, seperti sebelumnya). N>0 = pecah jam menjadi beberapa file
//                     ±N baris (per rentang nama simbol); makin kecil = puncak memori makin kecil, file makin banyak
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>
#include "duckdb.hpp"
#include "hot_store.hpp"
#include "shard_plan.hpp"

namespace fs = std::filesystem;
static constexpr int64_t NS_HOUR = 3'600'000'000'000LL;

static int64_t now_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::system_clock::now().time_since_epoch()).count();
}

static std::string sql_quote(const std::string& s) {
  std::string o = "'";
  for (char c : s) {
    if (c == '\'') o += '\'';
    o += c;
  }
  o += '\'';
  return o;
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
                        const std::string& out, int64_t h0, int64_t shard_rows) {
  const auto t_begin = std::chrono::steady_clock::now();
  time_t sec = (time_t)(h0 / 1'000'000'000LL);
  struct tm tm{};
  gmtime_r(&sec, &tm);
  char dir[64];
  snprintf(dir, sizeof dir, "date=%04d-%02d-%02d/hour=%02d",
           tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday, tm.tm_hour);

  con.Query("DETACH DATABASE IF EXISTS hot");
  auto r = con.Query("ATTACH " + sql_quote(db) + " AS hot (TYPE sqlite, READ_ONLY)");
  if (r->HasError()) throw std::runtime_error(r->GetError());

  const std::string from = "FROM hot.ticks t JOIN hot.symbols s ON s.id = t.sym ";
  const std::string where = "WHERE t.ts >= " + std::to_string(h0) +
                            " AND t.ts < " + std::to_string(h0 + NS_HOUR);

  const bool bounded = shard_rows > 0;
  std::vector<Shard> shards;
  if (!bounded) {  // satu file per jam: cukup tahu apakah jamnya kosong
    auto c = con.Query("SELECT count(*) FROM hot.ticks t " + where);
    if (c->HasError()) throw std::runtime_error(c->GetError());
    Shard one;
    one.rows = c->GetValue(0, 0).GetValue<int64_t>();
    if (one.rows == 0) {  // jam tanpa data: tidak membuat file Parquet kosong
      fprintf(stderr, "kosong, dilewati: %s\n", dir);
      return;
    }
    shards.push_back(one);
  } else {  // lintasan ringan: baris per simbol (±1400 hasil) untuk membagi shard
    auto g = con.Query("SELECT s.name, count(*) " + from + where + " GROUP BY s.name ORDER BY s.name");
    if (g->HasError()) throw std::runtime_error(g->GetError());
    std::vector<std::pair<std::string, int64_t>> per_symbol;
    per_symbol.reserve((size_t)g->RowCount());
    for (duckdb::idx_t i = 0; i < g->RowCount(); ++i)
      per_symbol.emplace_back(g->GetValue(0, i).ToString(), g->GetValue(1, i).GetValue<int64_t>());
    if (per_symbol.empty()) {
      fprintf(stderr, "kosong, dilewati: %s\n", dir);
      return;
    }
    shards = plan_shards(per_symbol, shard_rows);
  }

  const fs::path tmp = fs::path(out) / ".tmp-export";  // titik: tidak ikut glob date=*/hour=*
  std::error_code ec;
  fs::remove_all(tmp, ec);
  fs::create_directories(tmp);
  int64_t total_rows = 0;
  try {
    for (size_t k = 0; k < shards.size(); ++k) {
      const Shard& s = shards[k];
      const std::string file = (tmp / ("part-" + std::to_string(k) + ".parquet")).string();
      const std::string sql =
          "COPY (SELECT t.ts, s.name AS symbol, t.bid_px, t.ask_px, t.bid_qty, t.ask_qty " +
          from + where +
          (bounded ? " AND s.name >= " + sql_quote(s.lo) + " AND s.name <= " + sql_quote(s.hi) : std::string()) +
          " ORDER BY s.name, t.ts) TO " + sql_quote(file) +
          " (FORMAT parquet, COMPRESSION zstd, COMPRESSION_LEVEL 3, ROW_GROUP_SIZE 122880)";
      r = con.Query(sql);
      if (r->HasError()) throw std::runtime_error(r->GetError());
      total_rows += s.rows;
    }
  } catch (...) {
    fs::remove_all(tmp, ec);
    throw;
  }

  // Ganti seluruh isi jam itu sekaligus.
  const fs::path fin = fs::path(out) / dir;
  const fs::path old = fs::path(out) / ".old-export";
  fs::remove_all(old, ec);
  fs::create_directories(fin.parent_path());
  if (fs::exists(fin)) fs::rename(fin, old);
  fs::rename(tmp, fin);  // atomik di filesystem yang sama
  fs::remove_all(old, ec);

  uintmax_t bytes = 0;
  for (const auto& e : fs::directory_iterator(fin)) bytes += e.file_size();
  const double secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t_begin).count();
  fprintf(stderr, "exported %s: %zu file, %lld baris, %ju bytes, %.1f detik\n",
          (fs::path(out) / dir).c_str(), shards.size(), (long long)total_rows, bytes, secs);
}

int main(int argc, char** argv) {
  std::string db = "hot.db", out = "data", tmp_dir;
  int grace = 120, loop = 0, keep_days = 0;  // grace: toleransi data telat (detik); loop 0 = sekali jalan
  int mem_mb = 2048, threads = 0;            // threads 0 = bawaan DuckDB
  long long shard_rows = 0;
  for (int i = 1; i < argc; ++i) {
    if (!strcmp(argv[i], "--db") && i + 1 < argc) db = argv[++i];
    else if (!strcmp(argv[i], "--out") && i + 1 < argc) out = argv[++i];
    else if (!strcmp(argv[i], "--grace-sec") && i + 1 < argc) grace = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--loop-sec") && i + 1 < argc) loop = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--keep-days") && i + 1 < argc) keep_days = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--mem-mb") && i + 1 < argc) mem_mb = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--threads") && i + 1 < argc) threads = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--tmp-dir") && i + 1 < argc) tmp_dir = argv[++i];
    else if (!strcmp(argv[i], "--shard-rows") && i + 1 < argc) shard_rows = atoll(argv[++i]);
  }
  try {
    {  // sisa percobaan yang terputus; jamnya diexport ulang karena watermark belum maju
      std::error_code ec;
      fs::remove_all(fs::path(out) / ".tmp-export", ec);
      fs::remove_all(fs::path(out) / ".old-export", ec);
    }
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
      // Tabel kosong: tidak ada yang diekspor.
      int64_t start = lo ? std::max(wm, lo) : 0;
      if (start) {
        start -= start % NS_HOUR;
        int64_t limit = now_ns() - (int64_t)grace * 1'000'000'000LL;
        limit -= limit % NS_HOUR;  // hanya jam yang sudah penuh + lewat grace
        for (int64_t h0 = start; h0 + NS_HOUR <= limit; h0 += NS_HOUR) {
          export_hour(con, db, out, h0, shard_rows);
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