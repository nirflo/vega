#pragma once
// ExchFeed: feed spot generik untuk bursa selain Binance (Bybit JSON, OKX JSON, Bitget SBE).
//
// Pola sama dengan BinanceSbeFeed: tiap koneksi = 1 thread (Beast blocking) yang mengubah setiap
// perubahan best bid/ask menjadi satu Event di antrean SPSC miliknya (thread koneksi = satu-satunya producer).
//
// Yang khas per bursa hanya adapter (kelas turunan ExchAdapter):
//   1. universe(): simbol yang sedang aktif diperdagangkan + quote awal (seed) dari REST
//   2. subscribe_msgs(): pesan subscribe untuk sekumpulan simbol
//   3. parse(): satu frame WebSocket -> daftar update quote
//
// Pemilihan format: SBE bila bursa menyediakannya secara publik (Bitget), JSON bila tidak (Bybit, OKX).
#include <unordered_set>

#include "binance_feed.hpp"

namespace vega {

// ---------------------------------------------------------------- angka
// Seperti parse_decimal_1e8, tetapi nilai yang melebihi batas dijepit ke INT64_MAX (untuk quantity).
// false hanya untuk teks yang bukan angka desimal polos.
inline bool parse_qty_1e8_sat(std::string_view s, int64_t& out) {
  size_t i = 0;
  __int128 ip = 0;
  bool sat = false;
  for (; i < s.size() && s[i] != '.'; ++i) {
    if (s[i] < '0' || s[i] > '9') return false;
    if (!sat) {
      ip = ip * 10 + (s[i] - '0');
      if (ip > (__int128)INT64_MAX) sat = true;
    }
  }
  int64_t frac = 0;
  int digits = 0;
  if (i < s.size() && s[i] == '.') {
    for (++i; i < s.size(); ++i) {
      if (s[i] < '0' || s[i] > '9') return false;
      if (digits < 8) { frac = frac * 10 + (s[i] - '0'); ++digits; }
    }
  }
  if (sat) { out = INT64_MAX; return true; }
  while (digits < 8) { frac *= 10; ++digits; }
  __int128 v = ip * 100000000 + frac;
  out = v > INT64_MAX ? INT64_MAX : (int64_t)v;
  return true;
}

// ---------------------------------------------------------------- tipe bersama
struct ExchOpts {
  std::string rest_host;  // kosong = bawaan bursa
  std::string ws_host;    // kosong = bawaan bursa
  std::string okx_channel = "bbo-tbt";  // OKX: bbo-tbt (10 ms) atau tickers (100 ms)
};

struct ExchInst {
  std::string native;  // nama untuk subscribe dan pencocokan pesan
  std::string name;    // nama di tabel symbols (tanpa pemisah), mis. BTCUSDT
  Quote seed;          // quote awal dari REST; hanya dipakai untuk menyaring instrumen (buku kosong dibuang), tidak disimpan
};

struct ExchUpdate {
  std::string native;
  int64_t bid_px = 0, ask_px = 0, bid_qty = 0, ask_qty = 0;
  int64_t ev_us = 0;    // waktu kejadian di bursa (mikrodetik); 0 = tidak tersedia
  int64_t push_us = 0;  // waktu bursa mendorong pesan ke klien (mikrodetik); 0 = tidak tersedia
};

class ExchAdapter {
 public:
  // Reconnect: adapter meminta koneksi diputus dan subscribe ulang (setelah mengubah pilihan channel).
  enum class Parse { Ok, Unknown, Bad, Reconnect };
  virtual ~ExchAdapter() = default;

  virtual const char* tag() const = 0;
  // Simbol spot berstatus aktif diperdagangkan, urut nama, dengan seed valid.
  virtual std::vector<ExchInst> universe() = 0;

  virtual std::string host() const = 0;
  virtual std::string port() const { return "443"; }
  virtual std::string path() const = 0;
  virtual size_t max_per_conn() const = 0;
  // Batas jumlah koneksi (0 = tanpa batas). Bila simbol melebihi batas x max_per_conn, tiap koneksi memuat lebih banyak.
  virtual size_t max_conns() const { return 0; }
  // Jeda antar start koneksi, agar tidak menabrak batas percobaan koneksi bursa.
  virtual int stagger_ms() const { return kStaggerMs; }
  virtual int subscribe_gap_ms() const { return 250; }
  // Ping aplikasi (0 = server yang memulai ping). Dikirim dari thread koneksi di sela pembacaan.
  virtual int ping_ms() const { return 0; }
  virtual std::string ping_msg() const { return {}; }

  virtual std::vector<std::string> subscribe_msgs(const std::vector<std::string>& natives) const = 0;
  // Menambahkan update ke `out`. Pesan kontrol (balasan subscribe, pong) -> Ok tanpa update.
  virtual Parse parse(const uint8_t* p, size_t n, bool binary, std::vector<ExchUpdate>& out) const = 0;
};

// ---------------------------------------------------------------- pembantu JSON
inline std::string_view jsv(const json::value& v) {
  return v.is_string() ? sv_of(v) : std::string_view();
}
inline std::string_view jfield(const json::object& o, const char* k) {
  auto it = o.find(k);
  return it == o.end() ? std::string_view() : jsv(it->value());
}
inline const json::value* jfind(const json::object& o, const char* k) {
  auto it = o.find(k);
  return it == o.end() ? nullptr : &it->value();
}

inline bool make_seed(std::string_view bp, std::string_view bq, std::string_view ap,
                      std::string_view aq, Quote& q) {
  if (!parse_decimal_1e8(bp, q.bid_px) || !parse_decimal_1e8(ap, q.ask_px)) return false;
  if (q.bid_px <= 0 || q.ask_px <= 0) return false;
  if (!parse_qty_1e8_sat(bq, q.bid_qty)) q.bid_qty = 0;
  if (!parse_qty_1e8_sat(aq, q.ask_qty)) q.ask_qty = 0;
  q.valid = true;
  return true;
}

inline std::vector<ExchInst> finish_universe(std::vector<ExchInst> v) {
  std::sort(v.begin(), v.end(), [](const ExchInst& a, const ExchInst& b) { return a.name < b.name; });
  v.erase(std::unique(v.begin(), v.end(),
                      [](const ExchInst& a, const ExchInst& b) { return a.name == b.name; }),
          v.end());
  return v;
}

inline std::vector<ExchInst> pick_evenly_inst(const std::vector<ExchInst>& v, size_t n) {
  if (n >= v.size()) return v;
  std::vector<ExchInst> out;
  out.reserve(n);
  for (size_t i = 0; i < n; ++i) out.push_back(v[i * v.size() / n]);
  return out;
}

inline void require_code(const json::object& o, const char* key, const char* ok, const char* what) {
  const json::value* c = jfind(o, key);
  std::string got;
  if (c) got = c->is_string() ? std::string(sv_of(*c)) : json::serialize(*c);
  if (got != ok) throw std::runtime_error(std::string(what) + ": " + key + "=" + got);
}

// ---------------------------------------------------------------- Bybit (JSON, orderbook.1)
// Spot: wss://stream.bybit.com/v5/public/spot. Topik orderbook.1.<SYMBOL> (snapshot saja, ~10 ms).
// Batas dokumen: 10 argumen per pesan subscribe; ping tiap 20 detik.
class BybitAdapter final : public ExchAdapter {
 public:
  explicit BybitAdapter(ExchOpts o) : o_(std::move(o)) {}
  const char* tag() const override { return "bybit"; }
  std::string host() const override { return o_.ws_host.empty() ? "stream.bybit.com" : o_.ws_host; }
  std::string path() const override { return "/v5/public/spot"; }
  size_t max_per_conn() const override { return 400; }
  int subscribe_gap_ms() const override { return 100; }
  int ping_ms() const override { return 20'000; }
  std::string ping_msg() const override { return R"({"op":"ping"})"; }

  std::vector<ExchInst> universe() override {
    const std::string rest = o_.rest_host.empty() ? "api.bybit.com" : o_.rest_host;
    json::value info = json::parse(https_get(rest, "/v5/market/instruments-info?category=spot"));
    require_code(info.as_object(), "retCode", "0", "bybit instruments-info");
    std::unordered_set<std::string> active;
    for (const auto& e : info.at("result").at("list").as_array()) {
      const auto& o = e.as_object();
      if (jfield(o, "status") == "Trading") active.emplace(jfield(o, "symbol"));
    }
    json::value tk = json::parse(https_get(rest, "/v5/market/tickers?category=spot"));
    require_code(tk.as_object(), "retCode", "0", "bybit tickers");
    std::vector<ExchInst> out;
    for (const auto& e : tk.at("result").at("list").as_array()) {
      const auto& o = e.as_object();
      std::string sym(jfield(o, "symbol"));
      if (!active.count(sym)) continue;
      Quote q;
      if (!make_seed(jfield(o, "bid1Price"), jfield(o, "bid1Size"), jfield(o, "ask1Price"),
                     jfield(o, "ask1Size"), q))
        continue;
      out.push_back(ExchInst{sym, sym, q});
    }
    return finish_universe(std::move(out));
  }

  std::vector<std::string> subscribe_msgs(const std::vector<std::string>& natives) const override {
    std::vector<std::string> msgs;
    for (size_t i = 0; i < natives.size(); i += 10) {
      size_t end = std::min(natives.size(), i + 10);
      std::string m = R"({"op":"subscribe","args":[)";
      for (size_t j = i; j < end; ++j) {
        if (j > i) m += ',';
        m += "\"orderbook.1.";
        m += natives[j];
        m += '"';
      }
      m += "]}";
      msgs.push_back(std::move(m));
    }
    return msgs;
  }

  Parse parse(const uint8_t* p, size_t n, bool binary, std::vector<ExchUpdate>& out) const override {
    if (binary) return Parse::Unknown;
    unsigned char buf[8192];
    json::monotonic_resource mr(buf, sizeof buf);
    json::error_code ec;
    json::value jv = json::parse(std::string_view((const char*)p, n), ec, &mr);
    if (ec || !jv.is_object()) return Parse::Bad;
    const auto& o = jv.as_object();
    if (!jfind(o, "topic")) {  // balasan subscribe atau pong
      const json::value* ok = jfind(o, "success");
      if (ok && ok->is_bool() && !ok->as_bool())
        fprintf(stderr, "[bybit] pesan server: %.*s\n", (int)std::min<size_t>(n, 200), (const char*)p);
      return Parse::Ok;
    }
    if (jfield(o, "topic").substr(0, 12) != "orderbook.1.") return Parse::Unknown;
    const auto& d = o.at("data").as_object();
    const auto& b = d.at("b").as_array();
    const auto& a = d.at("a").as_array();
    if (b.empty() || a.empty()) return Parse::Ok;  // sisi kosong: tidak ada quote
    const auto& bb = b[0].as_array();
    const auto& aa = a[0].as_array();
    ExchUpdate u;
    if (!parse_decimal_1e8(jsv(bb.at(0)), u.bid_px) || !parse_decimal_1e8(jsv(aa.at(0)), u.ask_px))
      return Parse::Bad;
    parse_qty_1e8_sat(jsv(bb.at(1)), u.bid_qty);
    parse_qty_1e8_sat(jsv(aa.at(1)), u.ask_qty);
    u.native = std::string(jfield(d, "s"));
    if (const json::value* ts = jfind(o, "ts")) u.ev_us = ts->to_number<int64_t>() * 1000;
    out.push_back(std::move(u));
    return Parse::Ok;
  }

 private:
  ExchOpts o_;
};

// ---------------------------------------------------------------- OKX (JSON, bbo-tbt atau tickers)
// wss://ws.okx.com:8443/ws/v5/public.
//   bbo-tbt: snapshot 1 level, dorong tiap 10 ms bila berubah; data asks/bids [harga, qty, "0", jumlah order],
//            instId ada di arg (bukan di data).
//   tickers: bidPx/bidSz/askPx/askSz, paling cepat 1 update per 100 ms.
// Dokumentasi OKX menyebut bbo-tbt untuk semua tingkat biaya, tetapi satu kalimat menyebut perlu login.
// Bila server menolak subscribe bbo-tbt, adapter beralih ke tickers dan koneksi subscribe ulang.
// Batas dokumen: 480 pesan subscribe per koneksi per jam, 3 koneksi baru per detik per IP,
// koneksi diputus bila 30 detik tanpa data (ping teks "ping" dibalas "pong").
class OkxAdapter final : public ExchAdapter {
 public:
  explicit OkxAdapter(ExchOpts o) : o_(std::move(o)), use_bbo_(o_.okx_channel != "tickers") {}
  const char* tag() const override { return "okx"; }
  std::string host() const override { return o_.ws_host.empty() ? "ws.okx.com" : o_.ws_host; }
  std::string port() const override { return "8443"; }
  std::string path() const override { return "/ws/v5/public"; }
  size_t max_per_conn() const override { return 300; }
  int subscribe_gap_ms() const override { return 300; }
  int ping_ms() const override { return 20'000; }
  std::string ping_msg() const override { return "ping"; }

  std::vector<ExchInst> universe() override {
    const std::string rest = o_.rest_host.empty() ? "www.okx.com" : o_.rest_host;
    json::value info = json::parse(https_get(rest, "/api/v5/public/instruments?instType=SPOT"));
    require_code(info.as_object(), "code", "0", "okx instruments");
    std::unordered_set<std::string> live;
    for (const auto& e : info.at("data").as_array()) {
      const auto& o = e.as_object();
      if (jfield(o, "state") == "live") live.emplace(jfield(o, "instId"));
    }
    json::value tk = json::parse(https_get(rest, "/api/v5/market/tickers?instType=SPOT"));
    require_code(tk.as_object(), "code", "0", "okx tickers");
    std::vector<ExchInst> out;
    for (const auto& e : tk.at("data").as_array()) {
      const auto& o = e.as_object();
      std::string id(jfield(o, "instId"));
      if (!live.count(id)) continue;
      Quote q;
      if (!make_seed(jfield(o, "bidPx"), jfield(o, "bidSz"), jfield(o, "askPx"), jfield(o, "askSz"), q))
        continue;
      std::string name;
      for (char c : id) if (c != '-') name += c;
      out.push_back(ExchInst{id, name, q});
    }
    return finish_universe(std::move(out));
  }

  const char* channel() const { return use_bbo_.load() ? "bbo-tbt" : "tickers"; }

  std::vector<std::string> subscribe_msgs(const std::vector<std::string>& natives) const override {
    std::vector<std::string> msgs;
    const std::string ch = channel();
    fprintf(stderr, "[okx] channel %s\n", ch.c_str());
    for (size_t i = 0; i < natives.size(); i += 50) {
      size_t end = std::min(natives.size(), i + 50);
      std::string m = R"({"op":"subscribe","args":[)";
      for (size_t j = i; j < end; ++j) {
        if (j > i) m += ',';
        m += R"({"channel":")";
        m += ch;
        m += R"(","instId":")";
        m += natives[j];
        m += "\"}";
      }
      m += "]}";
      msgs.push_back(std::move(m));
    }
    return msgs;
  }

  Parse parse(const uint8_t* p, size_t n, bool binary, std::vector<ExchUpdate>& out) const override {
    if (binary) return Parse::Unknown;
    if (n == 4 && std::memcmp(p, "pong", 4) == 0) return Parse::Ok;
    unsigned char buf[8192];
    json::monotonic_resource mr(buf, sizeof buf);
    json::error_code ec;
    json::value jv = json::parse(std::string_view((const char*)p, n), ec, &mr);
    if (ec || !jv.is_object()) return Parse::Bad;
    const auto& o = jv.as_object();
    if (const json::value* ev = jfind(o, "event")) {  // subscribe / error
      if (jsv(*ev) == "error") {
        fprintf(stderr, "[okx] pesan server: %.*s\n", (int)std::min<size_t>(n, 200), (const char*)p);
        const std::string_view code = jfield(o, "code");
        const bool about_bbo = std::string_view((const char*)p, n).find("bbo-tbt") != std::string_view::npos ||
                               code == "60011" || code == "60018";
        if (use_bbo_.load() && about_bbo) {
          use_bbo_ = false;
          fprintf(stderr, "[okx] bbo-tbt ditolak server, beralih ke tickers\n");
          return Parse::Reconnect;
        }
      }
      return Parse::Ok;
    }
    const json::value* arg = jfind(o, "arg");
    const json::value* data = jfind(o, "data");
    if (!arg || !data || !data->is_array()) return Parse::Unknown;
    const json::object& ao = arg->as_object();
    const std::string_view ch = jfield(ao, "channel");
    if (ch == "bbo-tbt") {
      const std::string_view inst = jfield(ao, "instId");
      for (const auto& e : data->as_array()) {
        const auto& d = e.as_object();
        const json::value* asks = jfind(d, "asks");
        const json::value* bids = jfind(d, "bids");
        if (!asks || !bids || !asks->is_array() || !bids->is_array()) return Parse::Bad;
        if (asks->as_array().empty() || bids->as_array().empty()) continue;  // sisi kosong: tidak ada quote
        const auto& aa = asks->as_array()[0].as_array();
        const auto& bb = bids->as_array()[0].as_array();
        ExchUpdate u;
        if (!parse_decimal_1e8(jsv(bb.at(0)), u.bid_px) || !parse_decimal_1e8(jsv(aa.at(0)), u.ask_px))
          return Parse::Bad;
        parse_qty_1e8_sat(jsv(bb.at(1)), u.bid_qty);
        parse_qty_1e8_sat(jsv(aa.at(1)), u.ask_qty);
        u.native = std::string(inst);
        u.ev_us = ms_to_us(jfield(d, "ts"));
        out.push_back(std::move(u));
      }
      return Parse::Ok;
    }
    if (ch != "tickers") return Parse::Unknown;
    for (const auto& e : data->as_array()) {
      const auto& d = e.as_object();
      ExchUpdate u;
      if (!parse_decimal_1e8(jfield(d, "bidPx"), u.bid_px) || !parse_decimal_1e8(jfield(d, "askPx"), u.ask_px))
        return Parse::Bad;
      parse_qty_1e8_sat(jfield(d, "bidSz"), u.bid_qty);
      parse_qty_1e8_sat(jfield(d, "askSz"), u.ask_qty);
      u.native = std::string(jfield(d, "instId"));
      u.ev_us = ms_to_us(jfield(d, "ts"));
      out.push_back(std::move(u));
    }
    return Parse::Ok;
  }

 private:
  // "1700000000123" (ms) -> mikrodetik; 0 bila bukan angka.
  static int64_t ms_to_us(std::string_view ts) {
    int64_t ms = 0;
    for (char c : ts) { if (c < '0' || c > '9') return 0; ms = ms * 10 + (c - '0'); }
    return ms * 1000;
  }

  ExchOpts o_;
  mutable std::atomic<bool> use_bbo_;  // berubah ke false bila bbo-tbt ditolak
};

// ---------------------------------------------------------------- Bitget (SBE, books1)
// wss://ws.bitget.com/v3/ws/public/sbe. Topik books1 (best bid/ask), frame biner SBE templateId 1002.
// Root block: ts u64 @0, bid1Price i64 @8, bid1Size i64 @16, ask1Price i64 @24, ask1Size i64 @32,
// priceExponent i8 @40, sizeExponent i8 @41, seq u64 @42, sts u64 @50 (waktu dorong stream service; hanya
// dibaca bila blockLength >= 58 dan nilainya masuk akal), ...; lalu simbol: u8 panjang + byte.
// Posisi simbol diambil dari blockLength di header (aman terhadap versi skema yang menambah field).
class BitgetAdapter : public ExchAdapter {
 public:
  explicit BitgetAdapter(ExchOpts o) : o_(std::move(o)) {}
  const char* tag() const override { return "bitget"; }
  std::string host() const override { return o_.ws_host.empty() ? "ws.bitget.com" : o_.ws_host; }
  std::string path() const override { return "/v3/ws/public/sbe"; }
  size_t max_per_conn() const override { return 300; }
  int subscribe_gap_ms() const override { return 300; }
  int ping_ms() const override { return 25'000; }
  std::string ping_msg() const override { return "ping"; }

  static const json::array& data_list(const json::value& root) {
    const json::value& d = root.at("data");
    if (d.is_array()) return d.as_array();
    return d.at("list").as_array();
  }

  std::vector<ExchInst> universe() override {
    const std::string rest = o_.rest_host.empty() ? "api.bitget.com" : o_.rest_host;
    json::value info = json::parse(https_get(rest, "/api/v3/market/instruments?category=SPOT"));
    require_code(info.as_object(), "code", "00000", "bitget instruments");
    std::unordered_set<std::string> online;
    for (const auto& e : data_list(info)) {
      const auto& o = e.as_object();
      if (jfield(o, "status") == "online") online.emplace(jfield(o, "symbol"));
    }
    json::value tk = json::parse(https_get(rest, "/api/v3/market/tickers?category=SPOT"));
    require_code(tk.as_object(), "code", "00000", "bitget tickers");
    std::vector<ExchInst> out;
    for (const auto& e : data_list(tk)) {
      const auto& o = e.as_object();
      std::string sym(jfield(o, "symbol"));
      if (!online.count(sym)) continue;
      Quote q;
      if (!make_seed(jfield(o, "bid1Price"), jfield(o, "bid1Size"), jfield(o, "ask1Price"),
                     jfield(o, "ask1Size"), q))
        continue;
      out.push_back(ExchInst{sym, sym, q});
    }
    return finish_universe(std::move(out));
  }

  std::vector<std::string> subscribe_msgs(const std::vector<std::string>& natives) const override {
    std::vector<std::string> msgs;
    for (size_t i = 0; i < natives.size(); i += 50) {
      size_t end = std::min(natives.size(), i + 50);
      std::string m = R"({"op":"subscribe","args":[)";
      for (size_t j = i; j < end; ++j) {
        if (j > i) m += ',';
        m += R"({"instType":"spot","topic":"books1","symbol":")";
        m += natives[j];
        m += "\"}";
      }
      m += "]}";
      msgs.push_back(std::move(m));
    }
    return msgs;
  }

  Parse parse(const uint8_t* p, size_t n, bool binary, std::vector<ExchUpdate>& out) const override {
    if (!binary) {  // pong atau balasan subscribe
      if (n == 4 && std::memcmp(p, "pong", 4) == 0) return Parse::Ok;
      if (std::string_view((const char*)p, n).find("\"error\"") != std::string_view::npos)
        fprintf(stderr, "[bitget] pesan server: %.*s\n", (int)std::min<size_t>(n, 200), (const char*)p);
      return Parse::Ok;
    }
    if (n < 8) return Parse::Bad;
    uint16_t block, tmpl, schema;
    std::memcpy(&block, p, 2);
    std::memcpy(&tmpl, p + 2, 2);
    std::memcpy(&schema, p + 4, 2);
    if (tmpl != 1002) return Parse::Unknown;
    (void)schema;
    if (block < 50 || n < 8 + (size_t)block + 1) return Parse::Bad;
    const uint8_t* b = p + 8;
    uint64_t ts;
    int64_t rbp, rbq, rap, raq;
    std::memcpy(&ts, b, 8);
    std::memcpy(&rbp, b + 8, 8);
    std::memcpy(&rbq, b + 16, 8);
    std::memcpy(&rap, b + 24, 8);
    std::memcpy(&raq, b + 32, 8);
    int pe = (int8_t)b[40], qe = (int8_t)b[41];
    size_t so = 8 + (size_t)block;
    size_t len = p[so];
    if (n < so + 1 + len) return Parse::Bad;
    ExchUpdate u;
    if (!to_fixed_1e8(rbp, pe, u.bid_px) || !to_fixed_1e8(rap, pe, u.ask_px)) return Parse::Ok;  // kosong/meluap
    bool sat = false;
    if (!to_fixed_1e8_sat(rbq, qe, u.bid_qty, sat)) u.bid_qty = 0;
    if (!to_fixed_1e8_sat(raq, qe, u.ask_qty, sat)) u.ask_qty = 0;
    u.native.assign((const char*)p + so + 1, len);
    u.ev_us = (int64_t)ts;
    if (block >= 58) {
      uint64_t sts;
      std::memcpy(&sts, b + 50, 8);
      // Terima hanya bila dalam 10 detik dari ts; selain itu offset/skema tidak dipercaya.
      const int64_t d = (int64_t)sts - (int64_t)ts;
      if (ts > 0 && sts > 0 && d > -10'000'000 && d < 10'000'000) u.push_us = (int64_t)sts;
    }
    out.push_back(std::move(u));
    return Parse::Ok;
  }

 private:
  ExchOpts o_;
};

// ---------------------------------------------------------------- Bitget v2 (JSON, books1)
// wss://ws.bitget.com/v2/ws/public, channel books1 (1 level): snapshot JSON tiap ada perubahan (maks tiap 10 ms).
// Pesan: {"action":"snapshot","arg":{"instType":"SPOT","channel":"books1","instId":"BTCUSDT"},
//         "data":[{"asks":[["harga","qty"]],"bids":[["harga","qty"]],"ts":"ms",...}]}
// Daftar simbol memakai REST yang sama dengan BitgetAdapter (himpunan simbol online v2 dan v3 identik).
// Batas Bitget (dokumen WebSocket): saran kurang dari 50 channel per koneksi, maksimum 100 koneksi per IP,
// 300 permintaan koneksi per IP per 5 menit, 240 permintaan subscribe per jam per koneksi, ping tiap 30 detik.
// Koneksi dibatasi 90 agar ada sisa dari batas 100; bila simbol lebih banyak, tiap koneksi memuat lebih dari 49.
class BitgetV2Adapter final : public BitgetAdapter {
 public:
  explicit BitgetV2Adapter(ExchOpts o) : BitgetAdapter(std::move(o)) {}
  std::string path() const override { return "/v2/ws/public"; }
  size_t max_per_conn() const override { return 49; }
  size_t max_conns() const override { return 90; }
  int stagger_ms() const override { return 500; }

  std::vector<std::string> subscribe_msgs(const std::vector<std::string>& natives) const override {
    std::vector<std::string> msgs;
    for (size_t i = 0; i < natives.size(); i += 50) {  // satu pesan < 4096 byte untuk 50 simbol
      size_t end = std::min(natives.size(), i + 50);
      std::string m = R"({"op":"subscribe","args":[)";
      for (size_t j = i; j < end; ++j) {
        if (j > i) m += ',';
        m += R"({"instType":"SPOT","channel":"books1","instId":")";
        m += natives[j];
        m += "\"}";
      }
      m += "]}";
      msgs.push_back(std::move(m));
    }
    return msgs;
  }

  Parse parse(const uint8_t* p, size_t n, bool binary, std::vector<ExchUpdate>& out) const override {
    if (binary) return Parse::Unknown;
    if (n == 4 && std::memcmp(p, "pong", 4) == 0) return Parse::Ok;
    unsigned char buf[8192];
    json::monotonic_resource mr(buf, sizeof buf);
    json::error_code ec;
    json::value jv = json::parse(std::string_view((const char*)p, n), ec, &mr);
    if (ec || !jv.is_object()) return Parse::Bad;
    const auto& o = jv.as_object();
    const json::value* arg = jfind(o, "arg");
    const json::value* data = jfind(o, "data");
    if (!arg || !arg->is_object() || !data || !data->is_array()) {  // balasan subscribe atau error
      if (jfield(o, "event") == "error")
        fprintf(stderr, "[bitget] pesan server: %.*s\n", (int)std::min<size_t>(n, 200), (const char*)p);
      return Parse::Ok;
    }
    const json::object& ao = arg->as_object();
    if (jfield(ao, "channel") != "books1") return Parse::Unknown;
    const std::string_view inst = jfield(ao, "instId");
    for (const auto& e : data->as_array()) {
      if (!e.is_object()) return Parse::Bad;
      const auto& d = e.as_object();
      const json::value* asks = jfind(d, "asks");
      const json::value* bids = jfind(d, "bids");
      if (!asks || !bids || !asks->is_array() || !bids->is_array()) return Parse::Bad;
      if (asks->as_array().empty() || bids->as_array().empty()) continue;  // sisi kosong: tidak ada quote
      const auto& aa = asks->as_array()[0].as_array();
      const auto& bb = bids->as_array()[0].as_array();
      ExchUpdate u;
      if (!parse_decimal_1e8(jsv(bb.at(0)), u.bid_px) || !parse_decimal_1e8(jsv(aa.at(0)), u.ask_px))
        return Parse::Bad;
      parse_qty_1e8_sat(jsv(bb.at(1)), u.bid_qty);
      parse_qty_1e8_sat(jsv(aa.at(1)), u.ask_qty);
      u.native = std::string(inst);
      u.ev_us = ms_text_to_us(jfield(d, "ts"));
      out.push_back(std::move(u));
    }
    return Parse::Ok;
  }

 private:
  // "1700000000123" (ms) -> mikrodetik; 0 bila bukan angka.
  static int64_t ms_text_to_us(std::string_view ts) {
    int64_t ms = 0;
    if (ts.empty()) return 0;
    for (char c : ts) { if (c < '0' || c > '9') return 0; ms = ms * 10 + (c - '0'); }
    return ms * 1000;
  }
};

inline std::shared_ptr<ExchAdapter> make_adapter(const std::string& kind, const ExchOpts& o) {
  if (kind == "bybit") return std::make_shared<BybitAdapter>(o);
  if (kind == "okx") return std::make_shared<OkxAdapter>(o);
  if (kind == "bitget") return std::make_shared<BitgetAdapter>(o);
  if (kind == "bitget-v2") return std::make_shared<BitgetV2Adapter>(o);
  return nullptr;
}

// ---------------------------------------------------------------- 1 koneksi WebSocket
class ExchConnection {
 public:
  struct Stats {
    uint64_t msgs = 0, bad = 0, unknown = 0, reconnects = 0;
    size_t nsyms = 0, lag_n = 0;
    bool up = false;
    double lag_med_ms = 0, lag_p99_ms = 0;
    DurSummary parse;   // durasi parse satu frame
    DurSummary stream;  // push_us - ev_us: di dalam bursa (mesin pencocok ke stream service)
    DurSummary net;     // recv_us - push_us: jaringan sampai thread baca kita
  };

  ExchConnection(int id, const ExchAdapter& ad, std::vector<ExchInst> insts, std::vector<int32_t> sym_ids,
                 int keyframe_sec)
      : id_(id), ad_(ad), sym_ids_(std::move(sym_ids)), quotes_(insts.size()),
        kf_us_((int64_t)keyframe_sec * 1'000'000LL), evq_(std::make_unique<EventQueue>()) {
    natives_.reserve(insts.size());
    for (size_t i = 0; i < insts.size(); ++i) natives_.push_back(std::move(insts[i].native));
    index_.reserve(natives_.size() * 2);
    for (size_t i = 0; i < natives_.size(); ++i) index_.emplace(std::string_view(natives_[i]), i);
    lag_.reserve(16384);
    parse_ns_.reserve(16384);
    stream_ns_.reserve(16384);
    net_ns_.reserve(16384);
    upd_.reserve(64);
  }
  ~ExchConnection() { request_stop(); join(); }

  void start() { th_ = std::thread([this] { thread_main(); }); }
  void request_stop() { stop_ = true; interrupt(); }
  void join() { if (th_.joinable()) th_.join(); }

  EventSource event_source() { return EventSource{evq_.get(), &ev_drop_}; }

  // Koneksi macet (tidak ada frame) -> putus paksa.
  void watchdog(int64_t now_ms) {
    if (now_ms - last_rx_.load() <= kDeadMs) return;
    bool has_fd;
    { std::lock_guard<std::mutex> lk(fd_mu_); has_fd = fd_ >= 0; }
    if (!has_fd) return;
    fprintf(stderr, "[sbe] conn%d: tidak ada frame %lld ms -> reconnect\n", id_,
            (long long)(now_ms - last_rx_.load()));
    connected_ = false;
    interrupt();
  }

  Stats take_stats() {
    Stats s;
    std::vector<int64_t> lag, parse, stream, net;
    {
      std::lock_guard<std::mutex> lk(mu_);
      lag.swap(lag_);
      parse.swap(parse_ns_);
      stream.swap(stream_ns_);
      net.swap(net_ns_);
      lag_.reserve(16384);
      parse_ns_.reserve(16384);
      stream_ns_.reserve(16384);
      net_ns_.reserve(16384);
    }
    s.parse = summarize_ns(parse);
    s.stream = summarize_ns(stream);
    s.net = summarize_ns(net);
    s.msgs = msgs_; s.bad = bad_; s.unknown = unknown_;
    s.reconnects = reconnects_; s.nsyms = natives_.size(); s.up = connected_;
    s.lag_n = lag.size();
    if (!lag.empty()) {
      size_t m = lag.size() / 2, p = lag.size() * 99 / 100;
      std::nth_element(lag.begin(), lag.begin() + m, lag.end());
      s.lag_med_ms = lag[m] / 1000.0;
      std::nth_element(lag.begin(), lag.begin() + p, lag.end());
      s.lag_p99_ms = lag[p] / 1000.0;
    }
    return s;
  }

 private:
  struct FdGuard {
    ExchConnection& c;
    FdGuard(ExchConnection& c_, int fd) : c(c_) {
      std::lock_guard<std::mutex> lk(c.fd_mu_);
      c.fd_ = fd;
    }
    ~FdGuard() {
      std::lock_guard<std::mutex> lk(c.fd_mu_);
      c.fd_ = -1;
    }
  };

  void interrupt() {
    std::lock_guard<std::mutex> lk(fd_mu_);
    if (fd_ >= 0) ::shutdown(fd_, SHUT_RDWR);  // membuat read() yang sedang blok langsung error
  }

  void thread_main() {
    int backoff = 1;
    while (!stop_) {
      int64_t t0 = steady_ms();
      try {
        session();
      } catch (const std::exception& e) {
        if (!stop_) fprintf(stderr, "[sbe] conn%d: error: %s\n", id_, e.what());
      }
      connected_ = false;
      emit_down();
      if (stop_) break;
      ++reconnects_;
      if (steady_ms() - t0 > 60'000) backoff = 1;  // sesi sehat -> backoff direset
      fprintf(stderr, "[sbe] conn%d: reconnect dalam %d s\n", id_, backoff);
      nap_ms(backoff * 1000, stop_);
      backoff = std::min(backoff * 2, 30);
    }
  }

  // Hanya dipanggil dari thread koneksi (producer tunggal antrean event). Tidak pernah memblokir.
  void push_event(const Event& e) {
    if (!evq_->push(e)) ev_drop_.fetch_add(1, std::memory_order_relaxed);
  }

  // Tulis keadaan terakhir semua simbol yang pernah menerima update. Dipanggil dengan mu_ dipegang,
  // sebelum event yang sedang diproses, sehingga urutan antrean tetap konsisten.
  void emit_keyframes(int64_t now_us) {
    kf_slot_ = now_us / kf_us_;
    for (size_t i = 0; i < quotes_.size(); ++i) {
      const Quote& q = quotes_[i];
      if (!q.valid) continue;
      push_event(Event{q.ev_us, now_us, sym_ids_[i], kEvKeyframe, q.bid_px, q.ask_px, q.bid_qty, q.ask_qty});
    }
  }
  void emit_up() {
    {
      std::lock_guard<std::mutex> lk(mu_);
      for (Quote& q : quotes_) q.streamed = false;  // update pertama tiap simbol dicatat sebagai titik awal
    }
    push_event(Event{0, wall_us(), -1, ev_flags(kEvConnUp, id_), 0, 0, 0, 0});
    up_emitted_ = true;
  }
  void emit_down() {
    if (!up_emitted_) return;
    up_emitted_ = false;
    push_event(Event{0, wall_us(), -1, ev_flags(kEvConnDown, id_), 0, 0, 0, 0});
  }

  void session() {
    net::io_context ioc;
    ssl::context ctx(ssl::context::tls_client);
    ctx.set_default_verify_paths();
    ctx.set_verify_mode(ssl::verify_peer);
    tcp::resolver resolver(ioc);
    WsStream ws(ioc, ctx);
    auto& lowest = beast::get_lowest_layer(ws);
    const std::string host = ad_.host(), port = ad_.port();

    auto eps = resolver.resolve(host, port);
    last_rx_ = steady_ms();
    lowest.connect(eps);
    FdGuard guard(*this, (int)lowest.socket().native_handle());
    lowest.socket().set_option(tcp::no_delay(true));

    if (!SSL_set_tlsext_host_name(ws.next_layer().native_handle(), host.c_str()))
      throw std::runtime_error("SNI gagal");
    ws.next_layer().set_verify_callback(ssl::host_name_verification(host));
    ws.next_layer().handshake(ssl::stream_base::client);

    ws.control_callback([this](websocket::frame_type, beast::string_view) {
      last_rx_ = steady_ms();  // ping/pong tingkat WebSocket dihitung sebagai tanda hidup
    });

    std::string host_hdr = port == "443" ? host : host + ":" + port;
    websocket::response_type resp;
    beast::error_code ec;
    ws.handshake(resp, host_hdr, ad_.path(), ec);
    if (ec) {
      fprintf(stderr, "[sbe] conn%d: handshake gagal: HTTP %u: %s\n", id_, resp.result_int(),
              ec.message().c_str());
      return;
    }

    ws.text(true);
    const auto msgs = ad_.subscribe_msgs(natives_);
    for (size_t i = 0; i < msgs.size() && !stop_; ++i) {
      ws.write(net::buffer(msgs[i]));
      if (i + 1 < msgs.size()) nap_ms(ad_.subscribe_gap_ms(), stop_);
    }
    if (stop_) return;
    last_rx_ = steady_ms();
    connected_ = true;
    emit_up();
    fprintf(stderr, "[sbe] conn%d: up, %zu stream\n", id_, natives_.size());

    const int ping_ms = ad_.ping_ms();
    const std::string ping_msg = ad_.ping_msg();
    int64_t last_ping = steady_ms();
    beast::flat_buffer buf;
    while (!stop_) {
      buf.clear();
      ws.read(buf, ec);
      if (ec) {
        if (!stop_) fprintf(stderr, "[sbe] conn%d: read: %s\n", id_, ec.message().c_str());
        break;
      }
      int64_t now = steady_ms();
      last_rx_ = now;
      if (on_frame(static_cast<const uint8_t*>(buf.data().data()), buf.size(), ws.got_binary())) {
        fprintf(stderr, "[sbe] conn%d: adapter meminta subscribe ulang -> reconnect\n", id_);
        break;
      }
      if (ping_ms > 0 && now - last_ping >= ping_ms) {  // ping dari thread yang sama dengan read
        ws.text(true);
        ws.write(net::buffer(ping_msg), ec);
        if (ec) {
          if (!stop_) fprintf(stderr, "[sbe] conn%d: ping: %s\n", id_, ec.message().c_str());
          break;
        }
        last_ping = now;
      }
    }
    connected_ = false;
  }

  // true = koneksi harus diputus dan subscribe ulang.
  bool on_frame(const uint8_t* p, size_t n, bool binary) {
    upd_.clear();
    ExchAdapter::Parse r;
    const auto t_parse0 = std::chrono::steady_clock::now();
    try {
      r = ad_.parse(p, n, binary, upd_);
    } catch (const std::exception&) {
      ++bad_;
      return false;
    }
    const int64_t parse_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                 std::chrono::steady_clock::now() - t_parse0).count();
    if (r == ExchAdapter::Parse::Reconnect) return true;
    if (r == ExchAdapter::Parse::Unknown) { ++unknown_; return false; }
    if (r == ExchAdapter::Parse::Bad) { ++bad_; return false; }
    if (upd_.empty()) return false;
    const int64_t now_us = wall_us();
    std::lock_guard<std::mutex> lk(mu_);
    if ((++frame_n_ & 3) == 0 && parse_ns_.size() < 16384) parse_ns_.push_back(parse_ns);
    if (kf_us_ > 0 && now_us / kf_us_ != kf_slot_) emit_keyframes(now_us);
    for (const ExchUpdate& u : upd_) {
      if (u.bid_px <= 0 || u.ask_px <= 0) continue;  // sisi kosong: pertahankan quote terakhir
      auto it = index_.find(std::string_view(u.native));
      if (it == index_.end()) { ++unknown_; continue; }
      Quote& q = quotes_[it->second];
      if (quote_changed(q, u.bid_px, u.ask_px, u.bid_qty, u.ask_qty))
        push_event(Event{u.ev_us, now_us, sym_ids_[it->second], kEvQuote, u.bid_px, u.ask_px, u.bid_qty, u.ask_qty});
      q.bid_px = u.bid_px; q.ask_px = u.ask_px;
      q.bid_qty = u.bid_qty; q.ask_qty = u.ask_qty;
      q.ev_us = u.ev_us; q.valid = true; q.streamed = true;
      uint64_t m = ++msgs_;
      if (u.ev_us > 0 && (m & 3) == 0 && lag_.size() < 16384) {
        lag_.push_back(now_us - u.ev_us);
        if (u.push_us > 0) {  // disimpan sebagai nanodetik agar memakai summarize_ns
          stream_ns_.push_back((u.push_us - u.ev_us) * 1000);
          net_ns_.push_back((now_us - u.push_us) * 1000);
        }
      }
    }
    return false;
  }

  int id_;
  const ExchAdapter& ad_;
  std::vector<std::string> natives_;  // tidak boleh diubah setelah ctor (index_ menunjuk ke sini)
  std::vector<int32_t> sym_ids_;
  std::vector<Quote> quotes_;
  std::unordered_map<std::string_view, size_t> index_;
  std::mutex mu_;                     // quotes_ + lag_
  std::vector<int64_t> lag_;          // mikrodetik, sampel tiap 4 update
  std::vector<int64_t> parse_ns_;     // nanodetik parse, sampel tiap 4 frame
  std::vector<int64_t> stream_ns_, net_ns_;  // nanodetik, disampel bersama lag_ (hanya bila push_us ada)
  uint64_t frame_n_ = 0;              // thread koneksi saja
  std::vector<ExchUpdate> upd_;       // dipakai thread koneksi saja
  std::mutex fd_mu_;
  int fd_ = -1;
  std::thread th_;
  std::atomic<bool> stop_{false};
  std::atomic<bool> connected_{false};
  std::atomic<int64_t> last_rx_{0};
  std::atomic<uint64_t> msgs_{0}, bad_{0}, unknown_{0}, reconnects_{0};
  int64_t kf_us_;                              // interval keyframe (mikrodetik); 0 = mati
  int64_t kf_slot_ = -1;                       // slot keyframe terakhir (epoch / kf_us_); dijaga mu_
  std::unique_ptr<EventQueue> evq_;
  std::atomic<uint64_t> ev_drop_{0};
  bool up_emitted_ = false;                    // thread koneksi saja
};

// ---------------------------------------------------------------- feed
class ExchFeed : public Feed {
 public:
  ExchFeed(std::shared_ptr<ExchAdapter> ad, const std::vector<ExchInst>& insts,
           const std::vector<int32_t>& ids, int connections, int keyframe_sec)
      : ad_(std::move(ad)), n_total_(insts.size()) {
    size_t per = std::max<size_t>(1, ad_->max_per_conn());
    size_t need = (insts.size() + per - 1) / per;
    const size_t cap = ad_->max_conns();
    if (cap > 0 && need > cap)
      fprintf(stderr, "[sbe] WARN %s: %zu simbol melebihi %zu koneksi x %zu simbol; koneksi dibatasi %zu\n",
              ad_->tag(), insts.size(), cap, per, cap);
    size_t n = std::max<size_t>((size_t)std::max(connections, 1), need);
    if (cap > 0) n = std::min(n, cap);
    n = std::max<size_t>(1, std::min(n, insts.size()));
    std::vector<std::vector<ExchInst>> ins(n);
    std::vector<std::vector<int32_t>> id(n);
    for (size_t i = 0; i < insts.size(); ++i) {  // round-robin -> beban merata antar koneksi
      ins[i % n].push_back(insts[i]);
      id[i % n].push_back(ids[i]);
    }
    for (size_t k = 0; k < n; ++k)
      conns_.push_back(
          std::make_unique<ExchConnection>((int)k, *ad_, std::move(ins[k]), std::move(id[k]), keyframe_sec));
    fprintf(stderr, "[sbe] %s: %zu simbol dibagi ke %zu koneksi\n", ad_->tag(), n_total_, n);
  }

  std::vector<EventSource> event_sources() override {
    std::vector<EventSource> v;
    for (auto& c : conns_) v.push_back(c->event_source());
    return v;
  }

  void run(std::atomic<bool>& stop) override {
    std::vector<uint64_t> prev_msgs(conns_.size(), 0);
    size_t started = 0;
    int64_t next_start = steady_ms();
    int64_t last_wd = steady_ms(), last_rep = last_wd;

    while (!stop.load(std::memory_order_relaxed)) {
      const int64_t ms = steady_ms();

      // start koneksi bertahap (stagger) supaya tidak menabrak batas percobaan koneksi
      if (started < conns_.size() && ms >= next_start) {
        conns_[started++]->start();
        next_start = ms + ad_->stagger_ms();
      }
      if (ms - last_wd >= 1000) {
        for (auto& c : conns_) c->watchdog(ms);
        last_wd = ms;
      }
      if (ms - last_rep >= kReportMs) {
        report(ms - last_rep, prev_msgs);
        last_rep = ms;
      }
      nap_ms(50, stop);
    }

    for (auto& c : conns_) c->request_stop();
    for (auto& c : conns_) c->join();
  }

 private:
  // Format baris laporan sama dengan BinanceSbeFeed, supaya tools/latency.sh dapat membacanya.
  void report(int64_t dt_ms, std::vector<uint64_t>& prev) {
    for (size_t i = 0; i < conns_.size(); ++i) {
      auto s = conns_[i]->take_stats();
      double rate = (s.msgs - prev[i]) * 1000.0 / (double)dt_ms;
      prev[i] = s.msgs;
      fprintf(stderr,
              "[sbe] conn%zu %s syms=%zu msg/s=%.0f lag_med=%.0fms lag_p99=%.0fms (n=%zu) "
              "bad=%llu unk=%llu reconnect=%llu parse_med=%.0fus parse_p99=%.0fus parse_max=%.0fus\n",
              i, s.up ? "UP" : "DOWN", s.nsyms, rate, s.lag_med_ms, s.lag_p99_ms, s.lag_n,
              (unsigned long long)s.bad, (unsigned long long)s.unknown,
              (unsigned long long)s.reconnects, s.parse.med_us, s.parse.p99_us, s.parse.max_us);
      if (s.stream.n > 0)
        fprintf(stderr, "[sbe] conn%zu split: bursa_med=%.1fms bursa_p99=%.1fms jaringan_med=%.1fms jaringan_p99=%.1fms (n=%zu)\n",
                i, s.stream.med_us / 1000.0, s.stream.p99_us / 1000.0, s.net.med_us / 1000.0,
                s.net.p99_us / 1000.0, s.stream.n);
      if (s.lag_n > 20 && (s.lag_med_ms > 500 || s.lag_med_ms < -500))
        fprintf(stderr, "[sbe] WARN conn%zu: lag median %.0f ms -> cek jam sistem (chrony/w32tm)\n",
                i, s.lag_med_ms);
    }
  }

  std::shared_ptr<ExchAdapter> ad_;
  size_t n_total_;
  std::vector<std::unique_ptr<ExchConnection>> conns_;
};

}  // namespace vega