// exporter: ubah berkas log biner satu jam penuh (event_log.hpp) menjadi Parquet, lalu hapus berkas log itu.
// Hanya jam yang sudah lewat (ditambah --grace-sec) yang diekspor. Collector tidak pernah menyentuh berkas
// jam yang sudah tertutup, jadi exporter tidak perlu kunci apa pun.
//
//   --log-dir DIR        direktori log biner dari collector (wajib)
//   --events-out DIR     direktori Parquet event: DIR/date=YYYY-MM-DD/hour=HH/part-N.parquet (wajib)
//   --out DIR            direktori Parquet snapshot lama (versi per detik); hanya dibersihkan menurut --keep-days
//   --keep-days N        hapus direktori tanggal yang lebih tua dari N hari di --events-out dan --out; 0 = simpan semua
//   --shard-rows N       pecah satu jam menjadi berkas berisi sekitar N baris (rentang simbol); 0 = satu berkas
//   --zstd-level L       level kompresi zstd 1..22 (default 19)
//   --mem-mb M / --threads T / --tmp-dir D   batas DuckDB
//   --grace-sec S        tunggu S detik setelah akhir jam sebelum mengekspornya (default 120)
//   --loop-sec S         ulangi tiap S detik (0 = sekali jalan)
//
// Kolom Parquet: recv_us, ev_us, symbol, bid_px, ask_px, bid_qty, ask_qty, flags (lihat types.hpp).
// Urutan baris: symbol, recv_us, urutan di log. Semua bagian (ev-JAM-NNN.evl) satu jam digabung.
//
// Berkas log dihapus hanya setelah Parquet-nya ditulis, di-fsync, jumlah barisnya cocok, dan sudah dipindah
// ke tempat akhir. Bila proses mati sebelum itu, jam yang sama diekspor ulang dan menggantikan hasil lama.
// Blok yang rusak atau terpotong di ujung berkas (mis. setelah mati listrik) dibuang dan dicatat sebagai WARN.
//
// Flag lama --db (hot DB), --compact-day dan --compact-rows tidak lagi bekerja: --db diabaikan dengan
// peringatan; --compact-day keluar tanpa melakukan apa pun.
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <map>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>
#include "duckdb.hpp"
#include "event_log.hpp"
#include "shard_plan.hpp"

namespace fs = std::filesystem;
static constexpr int64_t NS_HOUR = 3'600'000'000'000LL;
static constexpr int64_t kStillWritingSec = 30;  // berkas diubah kurang dari ini: anggap masih ditulis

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

static void prune_old(const std::string& out, int keep_days, int64_t now) {
  if (keep_days <= 0 || out.empty() || !fs::is_directory(out)) return;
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

static void fsync_file(const fs::path& p) {
  int fd = ::open(p.c_str(), O_RDONLY | O_CLOEXEC);
  if (fd < 0) throw std::runtime_error("fsync open " + p.string() + ": " + strerror(errno));
  if (::fsync(fd) != 0) {
    int e = errno;
    ::close(fd);
    throw std::runtime_error("fsync " + p.string() + ": " + strerror(e));
  }
  ::close(fd);
}

static void run_sql(duckdb::Connection& con, const std::string& sql) {
  auto r = con.Query(sql);
  if (r->HasError()) throw std::runtime_error(r->GetError());
}

// Muat semua bagian satu jam ke tabel ev (urutan log = seq) dan names. Mengembalikan jumlah baris.
static int64_t load_hour(duckdb::Connection& con, const std::vector<evlog::FileEntry>& parts,
                         std::vector<std::string>& quarantine) {
  run_sql(con, "DROP TABLE IF EXISTS ev");
  run_sql(con, "DROP TABLE IF EXISTS names");
  run_sql(con, "CREATE TABLE ev(seq BIGINT, recv_us BIGINT, ev_us BIGINT, sym INTEGER, bid_px BIGINT, "
               "ask_px BIGINT, bid_qty BIGINT, ask_qty BIGINT, flags INTEGER)");
  run_sql(con, "CREATE TABLE names(id INTEGER, name VARCHAR)");

  std::unordered_map<std::string, int32_t> gid;  // nama -> id global untuk satu jam
  int64_t seq = 0, unknown = 0;
  bool have_unknown = false;
  {
    duckdb::Appender ap(con, "ev");
    for (const auto& part : parts) {
      std::unordered_map<int32_t, int32_t> local;  // id di berkas -> id global
      bool built = false;
      auto info = evlog::read_file(part.path, [&](const evlog::FileInfo& fi, const Event* e, size_t n) {
        if (!built) {
          for (const auto& s : fi.symbols) {
            auto it = gid.emplace(s.second, (int32_t)gid.size()).first;
            local.emplace(s.first, it->second);
          }
          built = true;
        }
        for (size_t i = 0; i < n; ++i) {
          int32_t g = -1;
          if (e[i].sym >= 0) {
            auto it = local.find(e[i].sym);
            if (it != local.end()) g = it->second;
            else { g = -2; ++unknown; have_unknown = true; }
          }
          ap.BeginRow();
          ap.Append<int64_t>(seq++);
          ap.Append<int64_t>(e[i].recv_us);
          ap.Append<int64_t>(e[i].ev_us);
          ap.Append<int32_t>(g);
          ap.Append<int64_t>(e[i].bid_px);
          ap.Append<int64_t>(e[i].ask_px);
          ap.Append<int64_t>(e[i].bid_qty);
          ap.Append<int64_t>(e[i].ask_qty);
          ap.Append<int32_t>(e[i].flags);
          ap.EndRow();
        }
      });
      if (!info.header_ok) {
        fprintf(stderr, "WARN %s: %s; berkas dilewati\n", part.path.c_str(), info.error.c_str());
        // Header yang terpotong (proses mati saat membuat berkas) tidak berisi apa pun; selain itu mungkin
        // versi yang tidak dikenal, jadi disimpan sebagai .bad, bukan dihapus.
        if (info.file_bytes >= evlog::kFileHeaderBytes) quarantine.push_back(part.path);
      } else if (!info.error.empty()) {
        fprintf(stderr, "WARN %s: %s; %llu blok, %llu event diambil\n", part.path.c_str(), info.error.c_str(),
                (unsigned long long)info.blocks, (unsigned long long)info.events);
      }
    }
    ap.Close();
  }
  if (unknown > 0) fprintf(stderr, "WARN %lld event memakai id simbol yang tidak ada di tabel simbol berkasnya\n", (long long)unknown);
  {
    duckdb::Appender ap(con, "names");
    for (const auto& kv : gid) {
      ap.BeginRow();
      ap.Append<int32_t>(kv.second);
      ap.Append<const char*>(kv.first.c_str());
      ap.EndRow();
    }
    if (have_unknown) {
      ap.BeginRow();
      ap.Append<int32_t>(-2);
      ap.Append<const char*>("_unknown");
      ap.EndRow();
    }
    ap.Close();
  }
  return seq;
}

// Ekspor satu jam (h0 dalam ns). Mengembalikan true bila Parquet sudah di tempat akhir dan berkas log boleh dihapus.
static bool export_events_hour(duckdb::Connection& con, const std::vector<evlog::FileEntry>& parts,
                               const std::string& out, int64_t h0, int64_t shard_rows,
                               std::vector<std::string>& quarantine, int zstd_level) {
  const auto t_begin = std::chrono::steady_clock::now();
  time_t sec = (time_t)(h0 / 1'000'000'000LL);
  struct tm tm{};
  gmtime_r(&sec, &tm);
  char dir[64];
  snprintf(dir, sizeof dir, "date=%04d-%02d-%02d/hour=%02d",
           tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday, tm.tm_hour);

  const int64_t total = load_hour(con, parts, quarantine);
  if (total == 0) {
    fprintf(stderr, "event kosong, dilewati: %s\n", dir);
    return true;
  }

  const std::string name_expr = "COALESCE(s.name, '_conn')";
  const std::string from = "FROM ev e LEFT JOIN names s ON s.id = e.sym ";
  const bool bounded = shard_rows > 0;
  std::vector<Shard> shards;
  if (!bounded) {
    Shard one;
    one.rows = total;
    shards.push_back(one);
  } else {
    auto g = con.Query("SELECT " + name_expr + ", count(*) " + from + " GROUP BY " + name_expr +
                       " ORDER BY " + name_expr);
    if (g->HasError()) throw std::runtime_error(g->GetError());
    std::vector<std::pair<std::string, int64_t>> per_symbol;
    per_symbol.reserve((size_t)g->RowCount());
    for (duckdb::idx_t i = 0; i < g->RowCount(); ++i)
      per_symbol.emplace_back(g->GetValue(0, i).ToString(), g->GetValue(1, i).GetValue<int64_t>());
    shards = plan_shards(per_symbol, shard_rows);
  }

  const fs::path tmp = fs::path(out) / ".tmp-export-ev";
  std::error_code ec;
  fs::remove_all(tmp, ec);
  fs::create_directories(tmp);
  try {
    for (size_t k = 0; k < shards.size(); ++k) {
      const Shard& s = shards[k];
      const std::string file = (tmp / ("part-" + std::to_string(k) + ".parquet")).string();
      const std::string sql =
          "COPY (SELECT e.recv_us, e.ev_us, " + name_expr + " AS symbol, e.bid_px, e.ask_px, "
          "e.bid_qty, e.ask_qty, e.flags " + from +
          (bounded ? "WHERE " + name_expr + " >= " + sql_quote(s.lo) + " AND " + name_expr + " <= " + sql_quote(s.hi) + " "
                   : std::string()) +
          "ORDER BY " + name_expr + ", e.recv_us, e.seq) TO " + sql_quote(file) +
          " (FORMAT parquet, PARQUET_VERSION V2, COMPRESSION zstd, COMPRESSION_LEVEL " +
          std::to_string(zstd_level) + ", ROW_GROUP_SIZE 122880)";
      run_sql(con, sql);
    }
    // Hitung ulang dari Parquet yang baru ditulis sebelum berkas log dilepas.
    auto c = con.Query("SELECT count(*) FROM read_parquet(" + sql_quote((tmp / "part-*.parquet").string()) + ")");
    if (c->HasError()) throw std::runtime_error(c->GetError());
    const int64_t written = c->GetValue(0, 0).GetValue<int64_t>();
    if (written != total)
      throw std::runtime_error("jumlah baris Parquet " + std::to_string(written) + " != log " + std::to_string(total));
    for (const auto& e : fs::directory_iterator(tmp)) fsync_file(e.path());
    evlog::fsync_dir(tmp.string());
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
  evlog::fsync_dir(fin.parent_path().string());
  evlog::fsync_dir(out);
  fs::remove_all(old, ec);
  run_sql(con, "DROP TABLE IF EXISTS ev");

  uintmax_t bytes = 0;
  for (const auto& e : fs::directory_iterator(fin)) bytes += e.file_size();
  const double secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t_begin).count();
  fprintf(stderr, "exported events %s: %zu file, %lld baris, %ju bytes, %.1f detik\n",
          (fs::path(out) / dir).c_str(), shards.size(), (long long)total, bytes, secs);
  return true;
}

int main(int argc, char** argv) {
  std::string log_dir, out, tmp_dir, events_out;
  int grace = 120, loop = 0, keep_days = 0;
  int mem_mb = 2048, threads = 0, zstd_level = 19;
  long long shard_rows = 0;
  bool compact = false;
  for (int i = 1; i < argc; ++i) {
    if (!strcmp(argv[i], "--log-dir") && i + 1 < argc) log_dir = argv[++i];
    else if (!strcmp(argv[i], "--db") && i + 1 < argc) {
      fprintf(stderr, "WARN flag --db sudah tidak dipakai dan diabaikan\n");
      ++i;
    }
    else if (!strcmp(argv[i], "--out") && i + 1 < argc) out = argv[++i];
    else if (!strcmp(argv[i], "--events-out") && i + 1 < argc) events_out = argv[++i];
    else if (!strcmp(argv[i], "--grace-sec") && i + 1 < argc) grace = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--loop-sec") && i + 1 < argc) loop = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--keep-days") && i + 1 < argc) keep_days = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--zstd-level") && i + 1 < argc) zstd_level = std::clamp(atoi(argv[++i]), 1, 22);
    else if (!strcmp(argv[i], "--mem-mb") && i + 1 < argc) mem_mb = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--threads") && i + 1 < argc) threads = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--tmp-dir") && i + 1 < argc) tmp_dir = argv[++i];
    else if (!strcmp(argv[i], "--shard-rows") && i + 1 < argc) shard_rows = atoll(argv[++i]);
    else if (!strcmp(argv[i], "--compact-rows") && i + 1 < argc) ++i;
    else if (!strcmp(argv[i], "--compact-day")) compact = true;
  }
  if (compact) {
    fprintf(stderr, "pemadatan snapshot sudah tidak ada; tidak ada yang dikerjakan\n");
    return 0;
  }
  if (events_out.empty() || log_dir.empty()) {
    fprintf(stderr, "fatal: --log-dir dan --events-out wajib\n");
    return 1;
  }
  try {
    {
      std::error_code ec;
      fs::remove_all(fs::path(events_out) / ".tmp-export-ev", ec);
      fs::remove_all(fs::path(events_out) / ".old-export-ev", ec);
    }
    duckdb::DuckDB ddb(nullptr);
    duckdb::Connection con(ddb);
    run_sql(con, "SET memory_limit='" + std::to_string(mem_mb) + "MB'");
    if (threads > 0) run_sql(con, "SET threads=" + std::to_string(threads));
    if (!tmp_dir.empty()) {
      fs::create_directories(tmp_dir);
      run_sql(con, "SET temp_directory='" + tmp_dir + "'");
    }

    do {
      const int64_t now = now_ns();
      int64_t limit = now - (int64_t)grace * 1'000'000'000LL;
      limit -= limit % NS_HOUR;  // jam yang berakhir sebelum ini boleh diekspor

      std::map<int64_t, std::vector<evlog::FileEntry>> by_hour;
      for (auto& f : evlog::list_files(log_dir)) by_hour[f.hour_us * 1000].push_back(std::move(f));

      for (auto& [h0, parts] : by_hour) {
        if (h0 + NS_HOUR > limit) continue;  // jam berjalan, atau belum lewat masa tunggu
        bool busy = false;
        for (const auto& p : parts) {
          struct stat sb{};
          if (::stat(p.path.c_str(), &sb) == 0 && now / 1'000'000'000LL - (int64_t)sb.st_mtime < kStillWritingSec) busy = true;
        }
        if (busy) {
          fprintf(stderr, "jam %s masih ditulis, dilewati\n", evlog::hour_tag(h0 / 1000).c_str());
          continue;
        }
        std::vector<std::string> quarantine;
        if (export_events_hour(con, parts, events_out, h0, shard_rows, quarantine, zstd_level)) {
          for (const auto& p : parts) {
            std::error_code ec;
            if (std::find(quarantine.begin(), quarantine.end(), p.path) != quarantine.end()) {
              fs::rename(p.path, p.path + ".bad", ec);
              fprintf(stderr, "WARN %s dipindah ke .bad untuk diperiksa\n", p.path.c_str());
            } else {
              fs::remove(p.path, ec);
            }
            if (ec) fprintf(stderr, "WARN gagal menghapus %s: %s\n", p.path.c_str(), ec.message().c_str());
          }
        }
      }
      prune_old(events_out, keep_days, now_ns());
      prune_old(out, keep_days, now_ns());
      if (loop > 0) std::this_thread::sleep_for(std::chrono::seconds(loop));
    } while (loop > 0);
  } catch (const std::exception& e) {
    fprintf(stderr, "fatal: %s\n", e.what());
    return 1;
  }
  return 0;
}
