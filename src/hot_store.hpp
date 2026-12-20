#pragma once
#include <sqlite3.h>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <vector>
#include "types.hpp"

// Hot tier di SQLite (WAL). Dipakai collector (tulis) dan exporter (watermark/trim).
class HotStore {
 public:
  explicit HotStore(const std::string& path) {
    if (sqlite3_open(path.c_str(), &db_) != SQLITE_OK) fail("open");
    sqlite3_busy_timeout(db_, 10000);
    exec("PRAGMA journal_mode=WAL;"
         "PRAGMA synchronous=NORMAL;"
         "PRAGMA cache_size=-8192;");   // 8 MB
    // PK (ts, sym): insert hampir selalu append di ujung B-tree,
    // range scan per waktu murah, trim per waktu murah.
    exec("CREATE TABLE IF NOT EXISTS ticks("
         " ts INTEGER NOT NULL, sym INTEGER NOT NULL,"
         " bid_px INTEGER, ask_px INTEGER, bid_qty INTEGER, ask_qty INTEGER,"
         " age_ms INTEGER,"
         " PRIMARY KEY(ts, sym)) WITHOUT ROWID;"
         "CREATE TABLE IF NOT EXISTS symbols(id INTEGER PRIMARY KEY, name TEXT UNIQUE NOT NULL);"
         "CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v INTEGER) WITHOUT ROWID;"
         "INSERT OR IGNORE INTO meta VALUES('wm',0);"
         "INSERT OR IGNORE INTO meta VALUES('wm_ev',0);"
         "CREATE TABLE IF NOT EXISTS gaps(sym INTEGER, from_ts INTEGER, to_ts INTEGER);"
         // Event per perubahan quote (mode --events). PK (recv_us, seq): append berurutan waktu tiba,
         // seq membedakan baris pada mikrodetik yang sama. Tabel kosong bila mode event mati.
         "CREATE TABLE IF NOT EXISTS events("
         " recv_us INTEGER NOT NULL, seq INTEGER NOT NULL, sym INTEGER NOT NULL, ev_us INTEGER,"
         " bid_px INTEGER, ask_px INTEGER, bid_qty INTEGER, ask_qty INTEGER,"
         " flags INTEGER NOT NULL DEFAULT 0,"
         " PRIMARY KEY(recv_us, seq)) WITHOUT ROWID;");
    migrate_age_ms();
  }
  ~HotStore() {
    if (ins_) sqlite3_finalize(ins_);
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

  // Satu batch = satu transaksi. INSERT OR IGNORE => backfill/replay aman diulang.
  void insert_batch(const Tick* t, size_t n) {
    if (!ins_)
      ins_ = prepare("INSERT OR IGNORE INTO ticks(ts,sym,bid_px,ask_px,bid_qty,ask_qty,age_ms) "
                     "VALUES(?,?,?,?,?,?,?)");
    exec("BEGIN");
    try {
      for (size_t i = 0; i < n; ++i) {
        sqlite3_bind_int64(ins_, 1, t[i].ts);
        sqlite3_bind_int(ins_, 2, t[i].sym);
        sqlite3_bind_int64(ins_, 3, t[i].bid_px);
        sqlite3_bind_int64(ins_, 4, t[i].ask_px);
        sqlite3_bind_int64(ins_, 5, t[i].bid_qty);
        sqlite3_bind_int64(ins_, 6, t[i].ask_qty);
        if (t[i].age_ms == kAgeUnknown) sqlite3_bind_null(ins_, 7);
        else sqlite3_bind_int(ins_, 7, t[i].age_ms);
        step_done(ins_);
        sqlite3_reset(ins_);
      }
    } catch (...) {
      sqlite3_reset(ins_);
      sqlite3_exec(db_, "ROLLBACK", nullptr, nullptr, nullptr);
      throw;
    }
    commit_or_rollback();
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

  // sym = -1 berarti semua simbol. Rentang inklusif, dalam ns.
  void insert_gap(int sym, int64_t from_ts, int64_t to_ts) {
    exec(("INSERT INTO gaps VALUES(" + std::to_string(sym) + "," +
          std::to_string(from_ts) + "," + std::to_string(to_ts) + ")").c_str());
  }

  // --- dipakai collector & exporter ---
  int64_t watermark() { return query_i64("SELECT v FROM meta WHERE k='wm'"); }
  int64_t min_ts() { return query_i64("SELECT COALESCE(MIN(ts),0) FROM ticks"); }
  int64_t max_ts() { return query_i64("SELECT COALESCE(MAX(ts),0) FROM ticks"); }

  void set_watermark(int64_t wm) {
    exec(("UPDATE meta SET v=" + std::to_string(wm) + " WHERE k='wm'").c_str());
  }

  // --- event: watermark dalam ns (awal jam berikutnya), waktu baris dalam mikrodetik ---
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
  // Hapus [from,to) per potongan kecil supaya WAL & lock writer tidak membengkak.
  void delete_range(int64_t from, int64_t to, int64_t step = 60'000'000'000LL) {
    for (int64_t a = from; a < to; a += step) {
      int64_t b = a + step < to ? a + step : to;
      exec(("DELETE FROM ticks WHERE ts>=" + std::to_string(a) +
            " AND ts<" + std::to_string(b)).c_str());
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

  // Database lama belum punya kolom age_ms. Baris lama dibiarkan NULL (umur tidak diketahui).
  // Collector dan exporter sama-sama membuka HotStore, jadi migrasi harus aman bila keduanya berlomba.
  void migrate_age_ms() {
    bool has = false;
    sqlite3_stmt* st = prepare("PRAGMA table_info(ticks)");
    while (sqlite3_step(st) == SQLITE_ROW) {
      const unsigned char* nm = sqlite3_column_text(st, 1);
      if (nm && std::string(reinterpret_cast<const char*>(nm)) == "age_ms") has = true;
    }
    sqlite3_finalize(st);
    if (has) return;
    try {
      exec("ALTER TABLE ticks ADD COLUMN age_ms INTEGER");
    } catch (const std::exception& e) {
      if (std::string(e.what()).find("duplicate column") == std::string::npos) throw;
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
  sqlite3_stmt* ins_ = nullptr;
  sqlite3_stmt* ins_ev_ = nullptr;
};