#pragma once
#include <sqlite3.h>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <vector>
#include "types.hpp"

// Hot tier di SQLite (WAL). Dipakai collector (tulis) dan exporter (watermark/trim).
// Hanya tabel events (satu baris per perubahan quote). Tabel ticks dan gaps dari versi snapshot per detik
// tidak lagi dibuat atau dipakai; pada database lama keduanya dibiarkan apa adanya (boleh di-DROP).
class HotStore {
 public:
  explicit HotStore(const std::string& path) {
    if (sqlite3_open(path.c_str(), &db_) != SQLITE_OK) fail("open");
    sqlite3_busy_timeout(db_, 10000);
    exec("PRAGMA journal_mode=WAL;"
         "PRAGMA synchronous=NORMAL;"
         "PRAGMA cache_size=-8192;");   // 8 MB
    exec("CREATE TABLE IF NOT EXISTS symbols(id INTEGER PRIMARY KEY, name TEXT UNIQUE NOT NULL);"
         "CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v INTEGER) WITHOUT ROWID;"
         "INSERT OR IGNORE INTO meta VALUES('wm_ev',0);"
         // Event per perubahan quote. PK (recv_us, seq): append berurutan waktu tiba, seq membedakan
         // baris pada mikrodetik yang sama.
         "CREATE TABLE IF NOT EXISTS events("
         " recv_us INTEGER NOT NULL, seq INTEGER NOT NULL, sym INTEGER NOT NULL, ev_us INTEGER,"
         " bid_px INTEGER, ask_px INTEGER, bid_qty INTEGER, ask_qty INTEGER,"
         " flags INTEGER NOT NULL DEFAULT 0,"
         " PRIMARY KEY(recv_us, seq)) WITHOUT ROWID;");
  }
  ~HotStore() {
    if (ins_ev_) sqlite3_finalize(ins_ev_);
    sqlite3_close(db_);
  }
  HotStore(const HotStore&) = delete;
  HotStore& operator=(const HotStore&) = delete;

  // Untuk simulator: id = indeks.
  void register_symbols(const std::vector<std::string>& names) {
    exec("BEGIN");
    sqlite3_stmt* st = prepare("INSERT OR IGNORE INTO symbols(id,name) VALUES(?,?)");
    for (size_t i = 0; i < names.size(); ++i) {
      sqlite3_bind_int(st, 1, (int)i);
      sqlite3_bind_text(st, 2, names[i].c_str(), -1, SQLITE_STATIC);
      step_done(st);
      sqlite3_reset(st);
    }
    sqlite3_finalize(st);
    exec("COMMIT");
  }

  // Untuk feed nyata: id stabil antar restart. Nama yang sudah ada memakai id lamanya,
  // nama baru mendapat max(id)+1 (id tidak pernah dipakai ulang). Hasil sejajar dengan `names`.
  std::vector<int32_t> resolve_symbols(const std::vector<std::string>& names) {
    std::unordered_map<std::string, int32_t> have;
    int32_t next_id = 0;
    {
      sqlite3_stmt* st = prepare("SELECT id,name FROM symbols");
      while (sqlite3_step(st) == SQLITE_ROW) {
        int32_t id = sqlite3_column_int(st, 0);
        const unsigned char* nm = sqlite3_column_text(st, 1);
        if (nm) have.emplace(reinterpret_cast<const char*>(nm), id);
        if (id >= next_id) next_id = id + 1;
      }
      sqlite3_finalize(st);
    }
    std::vector<int32_t> ids;
    ids.reserve(names.size());
    exec("BEGIN");
    sqlite3_stmt* ins = nullptr;
    try {
      ins = prepare("INSERT INTO symbols(id,name) VALUES(?,?)");
      for (const auto& n : names) {
        auto it = have.find(n);
        if (it != have.end()) { ids.push_back(it->second); continue; }
        int32_t id = next_id++;
        sqlite3_bind_int(ins, 1, id);
        sqlite3_bind_text(ins, 2, n.c_str(), -1, SQLITE_TRANSIENT);
        step_done(ins);
        sqlite3_reset(ins);
        have.emplace(n, id);
        ids.push_back(id);
      }
    } catch (...) {
      if (ins) sqlite3_finalize(ins);
      sqlite3_exec(db_, "ROLLBACK", nullptr, nullptr, nullptr);
      throw;
    }
    sqlite3_finalize(ins);
    exec("COMMIT");
    return ids;
  }

  // Event: satu batch = satu transaksi. `seq` dinaikkan per baris dan dibawa antar batch oleh pemanggil.
  void insert_events(const Event* e, size_t n, int64_t& seq) {
    if (!ins_ev_)
      ins_ev_ = prepare("INSERT OR IGNORE INTO events(recv_us,seq,sym,ev_us,bid_px,ask_px,bid_qty,ask_qty,flags) "
                        "VALUES(?,?,?,?,?,?,?,?,?)");
    exec("BEGIN");
    try {
      for (size_t i = 0; i < n; ++i) {
        sqlite3_bind_int64(ins_ev_, 1, e[i].recv_us);
        sqlite3_bind_int64(ins_ev_, 2, seq++);
        sqlite3_bind_int(ins_ev_, 3, e[i].sym);
        sqlite3_bind_int64(ins_ev_, 4, e[i].ev_us);
        sqlite3_bind_int64(ins_ev_, 5, e[i].bid_px);
        sqlite3_bind_int64(ins_ev_, 6, e[i].ask_px);
        sqlite3_bind_int64(ins_ev_, 7, e[i].bid_qty);
        sqlite3_bind_int64(ins_ev_, 8, e[i].ask_qty);
        sqlite3_bind_int(ins_ev_, 9, e[i].flags);
        step_done(ins_ev_);
        sqlite3_reset(ins_ev_);
      }
    } catch (...) {
      sqlite3_reset(ins_ev_);
      sqlite3_exec(db_, "ROLLBACK", nullptr, nullptr, nullptr);
      throw;
    }
    commit_or_rollback();
  }

  // --- watermark dalam ns (awal jam berikutnya), waktu baris dalam mikrodetik ---
  int64_t event_watermark() { return query_i64("SELECT v FROM meta WHERE k='wm_ev'"); }
  int64_t min_event_us() { return query_i64("SELECT COALESCE(MIN(recv_us),0) FROM events"); }
  void set_event_watermark(int64_t wm) {
    exec(("UPDATE meta SET v=" + std::to_string(wm) + " WHERE k='wm_ev'").c_str());
  }
  // Hapus [from_us,to_us) per potongan 60 detik.
  void delete_events_range(int64_t from_us, int64_t to_us, int64_t step = 60'000'000LL) {
    for (int64_t a = from_us; a < to_us; a += step) {
      int64_t b = a + step < to_us ? a + step : to_us;
      exec(("DELETE FROM events WHERE recv_us>=" + std::to_string(a) +
            " AND recv_us<" + std::to_string(b)).c_str());
    }
    sqlite3_wal_checkpoint_v2(db_, nullptr, SQLITE_CHECKPOINT_PASSIVE, nullptr, nullptr);
  }

 private:
  // COMMIT yang gagal karena database sibuk meninggalkan transaksi terbuka; batalkan supaya percobaan ulang
  // oleh pemanggil dapat memulai transaksi baru.
  void commit_or_rollback() {
    try {
      exec("COMMIT");
    } catch (...) {
      sqlite3_exec(db_, "ROLLBACK", nullptr, nullptr, nullptr);
      throw;
    }
  }

  [[noreturn]] void fail(const char* what) {
    throw std::runtime_error(std::string("sqlite ") + what + ": " + sqlite3_errmsg(db_));
  }
  void exec(const char* sql) {
    char* err = nullptr;
    if (sqlite3_exec(db_, sql, nullptr, nullptr, &err) != SQLITE_OK) {
      std::string m = err ? err : "?";
      sqlite3_free(err);
      throw std::runtime_error("sqlite exec: " + m);
    }
  }
  sqlite3_stmt* prepare(const char* sql) {
    sqlite3_stmt* st = nullptr;
    if (sqlite3_prepare_v2(db_, sql, -1, &st, nullptr) != SQLITE_OK) fail("prepare");
    return st;
  }
  void step_done(sqlite3_stmt* st) {
    if (sqlite3_step(st) != SQLITE_DONE) fail("step");
  }
  int64_t query_i64(const char* sql) {
    sqlite3_stmt* st = prepare(sql);
    int64_t v = 0;
    if (sqlite3_step(st) == SQLITE_ROW) v = sqlite3_column_int64(st, 0);
    sqlite3_finalize(st);
    return v;
  }
  sqlite3* db_ = nullptr;
  sqlite3_stmt* ins_ev_ = nullptr;
};