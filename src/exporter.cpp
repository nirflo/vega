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
static constexpr int64_t NS_DAY = 86'400'000'000'000LL;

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

static bool is_date_dir(const std::string& n) {
  if (n.size() != 15 || n.compare(0, 5, "date=") != 0 || n[9] != '-' || n[12] != '-') return false;
  for (size_t i = 5; i < n.size(); ++i)
    if (i != 9 && i != 12 && (n[i] < '0' || n[i] > '9')) return false;
  return true;
}

static int64_t day_start_ns(const std::string& n) {
  struct tm tm{};
  tm.tm_year = atoi(n.substr(5, 4).c_str()) - 1900;
  tm.tm_mon = atoi(n.substr(10, 2).c_str()) - 1;
  tm.tm_mday = atoi(n.substr(13, 2).c_str());
  return (int64_t)timegm(&tm) * 1'000'000'000LL;
}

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
    if (!is_date_dir(n) || n >= cut) continue;
    std::error_code ec;
    auto removed = fs::remove_all(e.path(), ec);
    if (ec) fprintf(stderr, "retensi: gagal menghapus %s: %s\n", n.c_str(), ec.message().c_str());
    else fprintf(stderr, "retensi: dihapus %s (%ju berkas/direktori)\n", n.c_str(), (uintmax_t)removed);
  }
}

static bool has_hours(const fs::path& d) {
  for (const auto& e : fs::directory_iterator(d))
    if (e.is_directory() && e.path().filename().string().rfind("hour=", 0) == 0) return true;
  return false;
}

static void recover_compact(const std::string& out) {
  std::error_code ec;
  fs::remove_all(fs::path(out) / ".tmp-compact", ec);
  if (!fs::is_directory(out)) return;
  std::vector<fs::path> olds;
  for (const auto& e : fs::directory_iterator(out))
    if (e.is_directory() && e.path().filename().string().rfind(".old-compact-", 0) == 0)
      olds.push_back(e.path());
  for (const auto& p : olds) {
    const fs::path dir = fs::path(out) / p.filename().string().substr(13);
    if (fs::exists(dir)) fs::remove_all(p, ec);
    else fs::rename(p, dir);
  }
}

static void compact_day(duckdb::Connection& con, const std::string& out,
                        const std::string& name, int64_t target_rows) {
  const auto t_begin = std::chrono::steady_clock::now();
  const fs::path dir = fs::path(out) / name;
  const std::string src = sql_quote((dir / "hour=*" / "*.parquet").string());

  auto g = con.Query("SELECT symbol, count(*) FROM read_parquet(" + src +
                     ") GROUP BY symbol ORDER BY symbol");
  if (g->HasError()) throw std::runtime_error(g->GetError());
  std::vector<std::pair<std::string, int64_t>> per_symbol;
  int64_t total = 0;
  for (duckdb::idx_t i = 0; i < g->RowCount(); ++i) {
    const int64_t c = g->GetValue(1, i).GetValue<int64_t>();
    per_symbol.emplace_back(g->GetValue(0, i).ToString(), c);
    total += c;
  }
  if (per_symbol.empty()) return;
  const auto shards = plan_shards(per_symbol, target_rows);

  const fs::path tmp = fs::path(out) / ".tmp-compact";
  std::error_code ec;
  fs::remove_all(tmp, ec);
  fs::create_directories(tmp);
  try {
    for (size_t k = 0; k < shards.size(); ++k) {
      char fn[32];
      snprintf(fn, sizeof fn, "day-%03zu.parquet", k);
      const std::string sql =
          "COPY (SELECT ts, symbol, bid_px, ask_px, bid_qty, ask_qty, age_ms FROM read_parquet(" + src +
          ") WHERE symbol >= " + sql_quote(shards[k].lo) + " AND symbol <= " + sql_quote(shards[k].hi) +
          " ORDER BY symbol, ts) TO " + sql_quote((tmp / fn).string()) +
          " (FORMAT parquet, COMPRESSION zstd, COMPRESSION_LEVEL 3, ROW_GROUP_SIZE 122880)";
      auto r = con.Query(sql);
      if (r->HasError()) throw std::runtime_error(r->GetError());
    }
    auto v = con.Query("SELECT count(*) FROM read_parquet(" +
                       sql_quote((tmp / "day-*.parquet").string()) + ")");
    if (v->HasError()) throw std::runtime_error(v->GetError());
    const int64_t merged = v->GetValue(0, 0).GetValue<int64_t>();
    if (merged != total)
      throw std::runtime_error("verifikasi gagal sumber=" + std::to_string(total) +
                               " gabungan=" + std::to_string(merged));
  } catch (...) {
    fs::remove_all(tmp, ec);
    throw;
  }

  const fs::path old = fs::path(out) / (".old-compact-" + name);
  fs::remove_all(old, ec);
  fs::rename(dir, old);
  fs::rename(tmp, dir);
  fs::remove_all(old, ec);

  uintmax_t bytes = 0;
  for (const auto& e : fs::directory_iterator(dir)) bytes += e.file_size();
  const double secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t_begin).count();
  fprintf(stderr, "compacted %s: %zu file, %lld baris, %ju bytes, %.1f detik\n",
          dir.c_str(), shards.size(), (long long)total, bytes, secs);
}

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
  if (!bounded) {
    auto c = con.Query("SELECT count(*) FROM hot.ticks t " + where);
    if (c->HasError()) throw std::runtime_error(c->GetError());
    Shard one;
    one.rows = c->GetValue(0, 0).GetValue<int64_t>();
    if (one.rows == 0) {
      fprintf(stderr, "kosong, dilewati: %s\n", dir);
      return;
    }
    shards.push_back(one);
  } else {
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

  const fs::path tmp = fs::path(out) / ".tmp-export";
  std::error_code ec;
  fs::remove_all(tmp, ec);
  fs::create_directories(tmp);
  int64_t total_rows = 0;
  try {
    for (size_t k = 0; k < shards.size(); ++k) {
      const Shard& s = shards[k];
      const std::string file = (tmp / ("part-" + std::to_string(k) + ".parquet")).string();
      const std::string sql =
          "COPY (SELECT t.ts, s.name AS symbol, t.bid_px, t.ask_px, t.bid_qty, t.ask_qty, t.age_ms " +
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

  const fs::path fin = fs::path(out) / dir;
  const fs::path old = fs::path(out) / ".old-export";
  fs::remove_all(old, ec);
  fs::create_directories(fin.parent_path());
  if (fs::exists(fin)) fs::rename(fin, old);
  fs::rename(tmp, fin);
  fs::remove_all(old, ec);

  uintmax_t bytes = 0;
  for (const auto& e : fs::directory_iterator(fin)) bytes += e.file_size();
  const double secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t_begin).count();
  fprintf(stderr, "exported %s: %zu file, %lld baris, %ju bytes, %.1f detik\n",
          (fs::path(out) / dir).c_str(), shards.size(), (long long)total_rows, bytes, secs);
}

// Ekspor satu jam event (tabel events, jam menurut waktu tiba recv_us) ke Parquet di `out`.
// Kolom: recv_us, ev_us, symbol, bid_px, ask_px, bid_qty, ask_qty, flags. Baris kontrol koneksi
// (sym = -1) memakai symbol '_conn'; jenis dan nomor koneksi ada di flags (lihat types.hpp).
// Diurutkan menurut symbol, recv_us, seq.
static void export_events_hour(duckdb::Connection& con, const std::string& db,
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

  const std::string name_expr = "COALESCE(s.name, '_conn')";
  const std::string from = "FROM hot.events e LEFT JOIN hot.symbols s ON s.id = e.sym ";
  const std::string where = "WHERE e.recv_us >= " + std::to_string(h0 / 1000) +
                            " AND e.recv_us < " + std::to_string((h0 + NS_HOUR) / 1000);

  const bool bounded = shard_rows > 0;
  std::vector<Shard> shards;
  if (!bounded) {
    auto c = con.Query("SELECT count(*) FROM hot.events e " + where);
    if (c->HasError()) throw std::runtime_error(c->GetError());
    Shard one;
    one.rows = c->GetValue(0, 0).GetValue<int64_t>();
    if (one.rows == 0) {
      fprintf(stderr, "event kosong, dilewati: %s\n", dir);
      return;
    }
    shards.push_back(one);
  } else {
    auto g = con.Query("SELECT " + name_expr + ", count(*) " + from + where +
                       " GROUP BY " + name_expr + " ORDER BY " + name_expr);
    if (g->HasError()) throw std::runtime_error(g->GetError());
    std::vector<std::pair<std::string, int64_t>> per_symbol;
    per_symbol.reserve((size_t)g->RowCount());
    for (duckdb::idx_t i = 0; i < g->RowCount(); ++i)
      per_symbol.emplace_back(g->GetValue(0, i).ToString(), g->GetValue(1, i).GetValue<int64_t>());
    if (per_symbol.empty()) {
      fprintf(stderr, "event kosong, dilewati: %s\n", dir);
      return;
    }
    shards = plan_shards(per_symbol, shard_rows);
  }

  const fs::path tmp = fs::path(out) / ".tmp-export-ev";
  std::error_code ec;
  fs::remove_all(tmp, ec);
  fs::create_directories(tmp);
  int64_t total_rows = 0;
  try {
    for (size_t k = 0; k < shards.size(); ++k) {
      const Shard& s = shards[k];
      const std::string file = (tmp / ("part-" + std::to_string(k) + ".parquet")).string();
      const std::string sql =
          "COPY (SELECT e.recv_us, e.ev_us, " + name_expr + " AS symbol, e.bid_px, e.ask_px, "
          "e.bid_qty, e.ask_qty, e.flags " + from + where +
          (bounded ? " AND " + name_expr + " >= " + sql_quote(s.lo) + " AND " + name_expr + " <= " + sql_quote(s.hi)
                   : std::string()) +
          " ORDER BY " + name_expr + ", e.recv_us, e.seq) TO " + sql_quote(file) +
          " (FORMAT parquet, COMPRESSION zstd, COMPRESSION_LEVEL 3, ROW_GROUP_SIZE 122880)";
      r = con.Query(sql);
      if (r->HasError()) throw std::runtime_error(r->GetError());
      total_rows += s.rows;
    }
  } catch (...) {
    fs::remove_all(tmp, ec);
    throw;
  }

  const fs::path fin = fs::path(out) / dir;
  const fs::path old = fs::path(out) / ".old-export-ev";
  fs::remove_all(old, ec);
  fs::create_directories(fin.parent_path());
  if (fs::exists(fin)) fs::rename(fin, old);
  fs::rename(tmp, fin);
  fs::remove_all(old, ec);

  uintmax_t bytes = 0;
  for (const auto& e : fs::directory_iterator(fin)) bytes += e.file_size();
  const double secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t_begin).count();
  fprintf(stderr, "exported events %s: %zu file, %lld baris, %ju bytes, %.1f detik\n",
          (fs::path(out) / dir).c_str(), shards.size(), (long long)total_rows, bytes, secs);
}

int main(int argc, char** argv) {
  std::string db = "hot.db", out = "data", tmp_dir, events_out;
  int grace = 120, loop = 0, keep_days = 0;
  int mem_mb = 2048, threads = 0;
  long long shard_rows = 0, compact_rows = 10'000'000;
  bool compact = false;
  for (int i = 1; i < argc; ++i) {
    if (!strcmp(argv[i], "--db") && i + 1 < argc) db = argv[++i];
    else if (!strcmp(argv[i], "--out") && i + 1 < argc) out = argv[++i];
    else if (!strcmp(argv[i], "--events-out") && i + 1 < argc) events_out = argv[++i];
    else if (!strcmp(argv[i], "--grace-sec") && i + 1 < argc) grace = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--loop-sec") && i + 1 < argc) loop = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--keep-days") && i + 1 < argc) keep_days = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--mem-mb") && i + 1 < argc) mem_mb = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--threads") && i + 1 < argc) threads = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--tmp-dir") && i + 1 < argc) tmp_dir = argv[++i];
    else if (!strcmp(argv[i], "--shard-rows") && i + 1 < argc) shard_rows = atoll(argv[++i]);
    else if (!strcmp(argv[i], "--compact-rows") && i + 1 < argc) compact_rows = atoll(argv[++i]);
    else if (!strcmp(argv[i], "--compact-day")) compact = true;
  }
  try {
    if (!compact) {
      std::error_code ec;
      fs::remove_all(fs::path(out) / ".tmp-export", ec);
      fs::remove_all(fs::path(out) / ".old-export", ec);
      if (!events_out.empty()) {
        fs::remove_all(fs::path(events_out) / ".tmp-export-ev", ec);
        fs::remove_all(fs::path(events_out) / ".old-export-ev", ec);
      }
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

    if (compact) {
      recover_compact(out);
      const int64_t wm = hot.watermark();
      int64_t today = now_ns();
      today -= today % NS_DAY;
      std::vector<std::string> names;
      if (fs::is_directory(out))
        for (const auto& e : fs::directory_iterator(out)) {
          const std::string n = e.path().filename().string();
          if (e.is_directory() && is_date_dir(n)) names.push_back(n);
        }
      std::sort(names.begin(), names.end());
      int failed = 0;
      for (const auto& n : names) {
        const int64_t s = day_start_ns(n);
        if (s + NS_DAY > today || s + NS_DAY > wm) continue;
        if (!has_hours(fs::path(out) / n)) continue;
        try {
          compact_day(con, out, n, (int64_t)compact_rows);
        } catch (const std::exception& e) {
          fprintf(stderr, "gagal memadatkan %s: %s\n", n.c_str(), e.what());
          ++failed;
        }
      }
      return failed ? 1 : 0;
    }

    do {
      int64_t wm = hot.watermark();
      int64_t lo = hot.min_ts();
      if (wm && lo && lo < wm) {
        hot.delete_range(lo, wm);
        lo = hot.min_ts();
      }
      int64_t start = lo ? std::max(wm, lo) : 0;
      if (start) {
        start -= start % NS_HOUR;
        int64_t limit = now_ns() - (int64_t)grace * 1'000'000'000LL;
        limit -= limit % NS_HOUR;
        for (int64_t h0 = start; h0 + NS_HOUR <= limit; h0 += NS_HOUR) {
          export_hour(con, db, out, h0, shard_rows);
          hot.set_watermark(h0 + NS_HOUR);
          hot.delete_range(h0, h0 + NS_HOUR);
        }
      }
      prune_old(out, keep_days, now_ns());

      // Event: jalur terpisah dengan watermark sendiri (meta 'wm_ev'); jam menurut waktu tiba.
      if (!events_out.empty()) {
        const int64_t ewm = hot.event_watermark();
        int64_t elo = hot.min_event_us() * 1000;  // ns
        if (ewm && elo && elo < ewm) {
          hot.delete_events_range(elo / 1000, ewm / 1000);
          elo = hot.min_event_us() * 1000;
        }
        int64_t estart = elo ? std::max(ewm, elo) : 0;
        if (estart) {
          estart -= estart % NS_HOUR;
          int64_t elimit = now_ns() - (int64_t)grace * 1'000'000'000LL;
          elimit -= elimit % NS_HOUR;
          for (int64_t h0 = estart; h0 + NS_HOUR <= elimit; h0 += NS_HOUR) {
            export_events_hour(con, db, events_out, h0, shard_rows);
            hot.set_event_watermark(h0 + NS_HOUR);
            hot.delete_events_range(h0 / 1000, (h0 + NS_HOUR) / 1000);
          }
        }
        prune_old(events_out, keep_days, now_ns());
      }
      if (loop > 0) std::this_thread::sleep_for(std::chrono::seconds(loop));
    } while (loop > 0);
  } catch (const std::exception& e) {
    fprintf(stderr, "fatal: %s\n", e.what());
    return 1;
  }
  return 0;
}