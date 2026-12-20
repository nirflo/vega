#pragma once
// BinanceSbeFeed: bestBidAsk (SBE) dari stream-sbe.binance.com, dipecah ke N koneksi WebSocket.
// Tiap koneksi = 1 thread (Beast blocking) yang hanya menyimpan quote terakhir per simbol.
// Thread yang memanggil run() = satu-satunya producer SPSC: tiap detik ia mengambil snapshot.
#include <openssl/ssl.h>
#include <sys/socket.h>

#include <algorithm>
#include <atomic>
#include <boost/asio.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/beast.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/websocket/ssl.hpp>
#include <boost/json.hpp>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>
#include "feed.hpp"

namespace vega {

namespace beast = boost::beast;
namespace http = beast::http;
namespace websocket = beast::websocket;
namespace net = boost::asio;
namespace ssl = net::ssl;
namespace json = boost::json;
using tcp = net::ip::tcp;
using WsStream = websocket::stream<beast::ssl_stream<beast::tcp_stream>>;

inline constexpr size_t kMaxStreamsPerConn = 1000;  // batas Binance 1024, sisakan margin
inline constexpr size_t kSubscribeBatch = 100;      // stream per pesan SUBSCRIBE
inline constexpr int kSubscribeGapMs = 250;         // 4 pesan/detik (batas 5/detik/koneksi)
inline constexpr int64_t kAliveMs = 25'000;         // tanpa frame > ini: koneksi tidak ikut snapshot
inline constexpr int64_t kDeadMs = 45'000;          // tanpa frame > ini: paksa reconnect
inline constexpr int64_t kReportMs = 30'000;
inline constexpr int kStaggerMs = 3'000;            // jeda antar start koneksi
// Snapshot diambil sample_delay_ms setelah batas detik, supaya update yang sedang di jalan (lag) ikut masuk.
// Nilai bawaan per bursa dipilih dari lag terukur (lihat default_sample_delay_ms); bisa diubah dengan --sample-delay-ms.
inline constexpr int kDefaultSampleDelayMs = 30;
inline constexpr int kMaxSampleDelayMs = 500;
inline constexpr int64_t kNsSec = 1'000'000'000LL;
inline constexpr uint16_t kTemplateBestBidAsk = 10001;
inline constexpr uint16_t kSchemaId = 1;

struct BinanceConfig {
  std::string api_key;                           // Ed25519 API key (header X-MBX-APIKEY)
  std::string sbe_host = "stream-sbe.binance.com";
  std::string sbe_port = "443";
  std::string rest_host = "data-api.binance.vision";
  int connections = 3;
  int sample_delay_ms = kDefaultSampleDelayMs;
};

inline int64_t steady_ms() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::steady_clock::now().time_since_epoch()).count();
}
inline int64_t wall_us() {
  return std::chrono::duration_cast<std::chrono::microseconds>(
             std::chrono::system_clock::now().time_since_epoch()).count();
}
// tidur yang bisa dibatalkan
inline void nap_ms(int ms, const std::atomic<bool>& stop) {
  while (ms > 0 && !stop.load(std::memory_order_relaxed)) {
    int s = std::min(ms, 50);
    std::this_thread::sleep_for(std::chrono::milliseconds(s));
    ms -= s;
  }
}

// ---------------------------------------------------------------- angka
// mantissa * 10^exp  ->  int64 skala 1e-8. false jika null/overflow (dipakai untuk harga).
inline bool to_fixed_1e8(int64_t m, int exp, int64_t& out) {
  if (m == INT64_MIN) return false;  // SBE null
  int e = exp + 8;
  __int128 v = m;
  if (e >= 0) {
    if (e > 18) return false;
    for (int i = 0; i < e; ++i) v *= 10;
  } else {
    if (-e > 18) v = 0;
    else for (int i = 0; i < -e; ++i) v /= 10;
  }
  if (v > INT64_MAX || v < INT64_MIN) return false;
  out = (int64_t)v;
  return true;
}

// Sama, untuk quantity: nilai yang melebihi batas dijepit ke INT64_MAX (sat = true).
// false hanya untuk null atau negatif.
inline bool to_fixed_1e8_sat(int64_t m, int exp, int64_t& out, bool& sat) {
  if (m == INT64_MIN || m < 0) return false;
  int e = exp + 8;
  __int128 v = m;
  if (e >= 0) {
    if (e > 18) {
      if (m == 0) { out = 0; return true; }
      out = INT64_MAX;
      sat = true;
      return true;
    }
    for (int i = 0; i < e; ++i) v *= 10;
  } else {
    if (-e > 18) v = 0;
    else for (int i = 0; i < -e; ++i) v /= 10;
  }
  if (v > INT64_MAX) {
    out = INT64_MAX;
    sat = true;
  } else {
    out = (int64_t)v;
  }
  return true;
}

// "123.45600000" -> 12345600000 (skala 1e-8, kelebihan digit dipotong)
inline bool parse_decimal_1e8(std::string_view s, int64_t& out) {
  size_t i = 0;
  __int128 ip = 0;
  for (; i < s.size() && s[i] != '.'; ++i) {
    if (s[i] < '0' || s[i] > '9') return false;
    ip = ip * 10 + (s[i] - '0');
    if (ip > (__int128)INT64_MAX) return false;
  }
  int64_t frac = 0;
  int digits = 0;
  if (i < s.size() && s[i] == '.') {
    for (++i; i < s.size(); ++i) {
      if (s[i] < '0' || s[i] > '9') return false;
      if (digits < 8) { frac = frac * 10 + (s[i] - '0'); ++digits; }
    }
  }
  while (digits < 8) { frac *= 10; ++digits; }
  __int128 v = ip * 100000000 + frac;
  if (v > INT64_MAX) return false;
  out = (int64_t)v;
  return true;
}

// ---------------------------------------------------------------- decoder SBE
// Header 8 byte: blockLength u16, templateId u16, schemaId u16, version u16.
// Block (50 byte): eventTime i64 @0 (mikrodetik), bookUpdateId i64 @8, priceExp i8 @16, qtyExp i8 @17,
//   bidPx i64 @18, bidQty i64 @26, askPx i64 @34, askQty i64 @42; lalu symbol: u8 len + bytes.
struct Bbo {
  int64_t ev_us = 0, bid_px = 0, ask_px = 0, bid_qty = 0, ask_qty = 0;
  int pe = 0, qe = 0;                                      // eksponen harga dan qty
  int64_t raw_bp = 0, raw_bq = 0, raw_ap = 0, raw_aq = 0;  // mantissa mentah, untuk diagnosis
  bool qty_sat = false;                                    // qty dijepit ke INT64_MAX
  std::string_view sym;
};
enum class Dec { Ok, Unknown, Bad, Overflow };  // Overflow = harga melebihi int64 (update dibuang)

inline Dec decode_bbo(const uint8_t* p, size_t n, Bbo& o) {
  if (n < 8) return Dec::Bad;
  uint16_t block, tmpl, schema;
  std::memcpy(&block, p, 2);
  std::memcpy(&tmpl, p + 2, 2);
  std::memcpy(&schema, p + 4, 2);
  if (tmpl != kTemplateBestBidAsk || schema != kSchemaId) return Dec::Unknown;
  if (block < 50 || n < 8 + (size_t)block + 1) return Dec::Bad;
  const uint8_t* b = p + 8;
  std::memcpy(&o.ev_us, b, 8);
  o.pe = (int8_t)b[16];
  o.qe = (int8_t)b[17];
  std::memcpy(&o.raw_bp, b + 18, 8);
  std::memcpy(&o.raw_bq, b + 26, 8);
  std::memcpy(&o.raw_ap, b + 34, 8);
  std::memcpy(&o.raw_aq, b + 42, 8);
  size_t so = 8 + (size_t)block;
  size_t len = p[so];
  if (n < so + 1 + len) return Dec::Bad;
  o.sym = std::string_view((const char*)p + so + 1, len);  // sudah terisi sebelum konversi angka

  if (!to_fixed_1e8(o.raw_bp, o.pe, o.bid_px) || !to_fixed_1e8(o.raw_ap, o.pe, o.ask_px))
    return Dec::Overflow;
  bool sat = false;
  if (!to_fixed_1e8_sat(o.raw_bq, o.qe, o.bid_qty, sat) ||
      !to_fixed_1e8_sat(o.raw_aq, o.qe, o.ask_qty, sat))
    return Dec::Bad;
  o.qty_sat = sat;
  return Dec::Ok;
}

// ---------------------------------------------------------------- REST sinkron (universe + seed)
inline std::string https_get(const std::string& host, const std::string& target) {
  net::io_context ioc;
  ssl::context ctx(ssl::context::tls_client);
  ctx.set_default_verify_paths();
  ctx.set_verify_mode(ssl::verify_peer);
  beast::ssl_stream<beast::tcp_stream> st(ioc, ctx);
  if (!SSL_set_tlsext_host_name(st.native_handle(), host.c_str()))
    throw std::runtime_error("SNI gagal");
  st.set_verify_callback(ssl::host_name_verification(host));
  tcp::resolver res(ioc);
  beast::get_lowest_layer(st).connect(res.resolve(host, "443"));
  st.handshake(ssl::stream_base::client);

  http::request<http::empty_body> req{http::verb::get, target, 11};
  req.set(http::field::host, host);
  req.set(http::field::user_agent, "vega/0.1");
  http::write(st, req);

  beast::flat_buffer buf;
  http::response_parser<http::string_body> parser;
  parser.body_limit(128ull << 20);
  http::read(st, buf, parser);
  auto& r = parser.get();
  if (r.result() != http::status::ok)
    throw std::runtime_error("HTTP " + std::to_string(r.result_int()) + " " + host + target);
  beast::error_code ec;
  st.shutdown(ec);
  return std::move(r.body());
}

inline std::string_view sv_of(const json::value& v) {
  const auto& s = v.as_string();
  return std::string_view(s.data(), s.size());
}

// Semua simbol spot berstatus TRADING, urut alfabet.
inline std::vector<std::string> fetch_universe(const std::string& rest_host) {
  std::string body = https_get(rest_host, "/api/v3/exchangeInfo");
  json::value jv = json::parse(body);
  std::vector<std::string> out;
  for (const auto& e : jv.as_object().at("symbols").as_array()) {
    const auto& o = e.as_object();
    if (sv_of(o.at("status")) != "TRADING") continue;
    out.emplace_back(sv_of(o.at("symbol")));
  }
  std::sort(out.begin(), out.end());
  out.erase(std::unique(out.begin(), out.end()), out.end());
  return out;
}

// Ambil n elemen berjarak merata dari daftar terurut.
inline std::vector<std::string> pick_evenly(const std::vector<std::string>& v, size_t n) {
  if (n >= v.size()) return v;
  std::vector<std::string> out;
  out.reserve(n);
  for (size_t i = 0; i < n; ++i) out.push_back(v[i * v.size() / n]);
  return out;
}

struct Quote {
  int64_t bid_px = 0, ask_px = 0, bid_qty = 0, ask_qty = 0;
  int64_t ev_us = 0;
  bool valid = false;
  bool streamed = false;  // sudah ada update dari stream pada sesi koneksi ini (quote seed REST belum)
};

// Event dicatat bila quote berubah, atau bila ini update stream pertama simbol itu pada sesi ini
// (menjadi titik awal untuk penyelarasan waktu, termasuk setelah reconnect).
inline bool quote_changed(const Quote& q, int64_t bp, int64_t ap, int64_t bq, int64_t aq) {
  return !q.streamed || q.bid_px != bp || q.ask_px != ap || q.bid_qty != bq || q.ask_qty != aq;
}

inline std::vector<std::pair<std::string, Quote>> fetch_book_tickers(const std::string& rest_host) {
  std::string body = https_get(rest_host, "/api/v3/ticker/bookTicker");
  json::value jv = json::parse(body);
  std::vector<std::pair<std::string, Quote>> out;
  for (const auto& e : jv.as_array()) {
    const auto& o = e.as_object();
    Quote q;
    if (!parse_decimal_1e8(sv_of(o.at("bidPrice")), q.bid_px) ||
        !parse_decimal_1e8(sv_of(o.at("askPrice")), q.ask_px) ||
        !parse_decimal_1e8(sv_of(o.at("bidQty")), q.bid_qty) ||
        !parse_decimal_1e8(sv_of(o.at("askQty")), q.ask_qty))
      continue;
    q.valid = true;
    out.emplace_back(std::string(sv_of(o.at("symbol"))), q);
  }
  return out;
}

// ---------------------------------------------------------------- 1 koneksi WebSocket
class SbeConnection {
 public:
  struct Stats {
    uint64_t msgs = 0, bad = 0, unknown = 0, overflow = 0, clamp = 0, reconnects = 0;
    size_t nsyms = 0, lag_n = 0, ovf_syms = 0;
    bool up = false;
    double lag_med_ms = 0, lag_p99_ms = 0;
  };

  SbeConnection(int id, const BinanceConfig& cfg, std::vector<std::string> names,
                std::vector<int32_t> sym_ids)
      : id_(id), cfg_(cfg), names_(std::move(names)), sym_ids_(std::move(sym_ids)),
        quotes_(names_.size()) {
    index_.reserve(names_.size() * 2);
    for (size_t i = 0; i < names_.size(); ++i) index_.emplace(std::string_view(names_[i]), i);
    lag_.reserve(16384);
  }
  ~SbeConnection() { request_stop(); join(); }

  void start() { th_ = std::thread([this] { thread_main(); }); }
  void request_stop() { stop_ = true; interrupt(); }
  void join() { if (th_.joinable()) th_.join(); }

  size_t size() const { return names_.size(); }

  // Mode event. Harus dipanggil sebelum start().
  void enable_events() { evq_ = std::make_unique<EventQueue>(); }
  EventSource event_source() { return EventSource{evq_.get(), &ev_drop_}; }

  // Isi quote awal dari REST (hanya jika belum ada quote dari stream).
  bool seed(const std::string& name, const Quote& q) {
    std::lock_guard<std::mutex> lk(mu_);
    auto it = index_.find(std::string_view(name));
    if (it == index_.end()) return false;
    if (!quotes_[it->second].valid) quotes_[it->second] = q;
    return true;
  }

  bool alive(int64_t now_ms) const {
    return connected_.load() && now_ms - last_rx_.load() < kAliveMs;
  }

  void snapshot(std::vector<Tick>& out, int64_t ts) {
    std::lock_guard<std::mutex> lk(mu_);
    for (size_t i = 0; i < quotes_.size(); ++i) {
      const Quote& q = quotes_[i];
      if (!q.valid) continue;
      out.push_back(Tick{ts, sym_ids_[i], quote_age_ms(ts, q.ev_us), q.bid_px, q.ask_px, q.bid_qty, q.ask_qty});
    }
  }

  // Koneksi macet (tidak ada frame, termasuk ping server) -> putus paksa.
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
    std::vector<int64_t> lag;
    {
      std::lock_guard<std::mutex> lk(mu_);
      lag.swap(lag_);
      lag_.reserve(16384);
    }
    s.msgs = msgs_; s.bad = bad_; s.unknown = unknown_; s.overflow = overflow_;
    s.clamp = clamp_; s.ovf_syms = ovf_syms_;
    s.reconnects = reconnects_; s.nsyms = names_.size(); s.up = connected_;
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
    SbeConnection& c;
    FdGuard(SbeConnection& c_, int fd) : c(c_) {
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

  // Event kontrol. Hanya dipanggil dari thread koneksi (producer tunggal antrean event).
  void push_event(const Event& e) {
    if (evq_ && !evq_->push(e)) ev_drop_.fetch_add(1, std::memory_order_relaxed);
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

    auto eps = resolver.resolve(cfg_.sbe_host, cfg_.sbe_port);
    last_rx_ = steady_ms();
    lowest.connect(eps);
    FdGuard guard(*this, (int)lowest.socket().native_handle());
    lowest.socket().set_option(tcp::no_delay(true));

    if (!SSL_set_tlsext_host_name(ws.next_layer().native_handle(), cfg_.sbe_host.c_str()))
      throw std::runtime_error("SNI gagal");
    ws.next_layer().set_verify_callback(ssl::host_name_verification(cfg_.sbe_host));
    ws.next_layer().handshake(ssl::stream_base::client);

    ws.set_option(websocket::stream_base::decorator(
        [key = cfg_.api_key](websocket::request_type& req) { req.set("X-MBX-APIKEY", key); }));
    ws.control_callback([this](websocket::frame_type, beast::string_view) {
      last_rx_ = steady_ms();  // ping/pong server dihitung sebagai tanda hidup
    });

    std::string host_hdr = cfg_.sbe_port == "443" ? cfg_.sbe_host : cfg_.sbe_host + ":" + cfg_.sbe_port;
    websocket::response_type resp;
    beast::error_code ec;
    ws.handshake(resp, host_hdr, "/ws", ec);
    if (ec) {
      fprintf(stderr, "[sbe] conn%d: handshake gagal: HTTP %u: %s\n", id_, resp.result_int(),
              ec.message().c_str());
      return;
    }

    subscribe(ws);
    if (stop_) return;
    last_rx_ = steady_ms();
    connected_ = true;
    emit_up();
    fprintf(stderr, "[sbe] conn%d: up, %zu stream\n", id_, names_.size());

    beast::flat_buffer buf;
    while (!stop_) {
      buf.clear();
      ws.read(buf, ec);
      if (ec) {
        if (!stop_) fprintf(stderr, "[sbe] conn%d: read: %s\n", id_, ec.message().c_str());
        break;
      }
      last_rx_ = steady_ms();
      const uint8_t* p = static_cast<const uint8_t*>(buf.data().data());
      size_t n = buf.size();
      if (ws.got_binary()) on_binary(p, n);
      else if (on_text(p, n)) break;  // true = server minta kita pindah (serverShutdown)
    }
    connected_ = false;
  }

  void subscribe(WsStream& ws) {
    ws.text(true);
    int id = 1;
    for (size_t i = 0; i < names_.size() && !stop_; i += kSubscribeBatch) {
      size_t end = std::min(names_.size(), i + kSubscribeBatch);
      std::string msg = R"({"method":"SUBSCRIBE","params":[)";
      for (size_t j = i; j < end; ++j) {
        if (j > i) msg += ',';
        msg += '"';
        for (char c : names_[j]) msg += (char)std::tolower((unsigned char)c);
        msg += "@bestBidAsk\"";
      }
      msg += "],\"id\":" + std::to_string(id++) + "}";
      ws.write(net::buffer(msg));
      if (end < names_.size()) nap_ms(kSubscribeGapMs, stop_);
    }
  }

  // Dicatat SEKALI per simbol (per koneksi). Pemanggilan berikutnya untuk simbol yang sama diam.
  // Hanya dipanggil dari thread koneksi, jadi ovf_seen_ tidak perlu kunci.
  void note_overflow(const Bbo& b, bool clamped) {
    if (!ovf_seen_.insert(std::string(b.sym)).second) return;
    ++ovf_syms_;
    fprintf(stderr,
            "[sbe] conn%d: %s: %.*s (price_exp=%d qty_exp=%d bidPx=%lld askPx=%lld bidQty=%lld askQty=%lld) "
            "-- dicatat sekali\n",
            id_, clamped ? "qty dijepit ke int64 maks" : "harga melebihi int64, update dibuang",
            (int)b.sym.size(), b.sym.data(), b.pe, b.qe, (long long)b.raw_bp, (long long)b.raw_ap,
            (long long)b.raw_bq, (long long)b.raw_aq);
  }

  void on_binary(const uint8_t* p, size_t n) {
    Bbo b;
    switch (decode_bbo(p, n, b)) {
      case Dec::Ok: break;
      case Dec::Unknown: ++unknown_; return;
      case Dec::Bad: ++bad_; return;
      case Dec::Overflow: ++overflow_; note_overflow(b, false); return;
    }
    if (b.qty_sat) { ++clamp_; note_overflow(b, true); }
    uint64_t m = ++msgs_;
    const int64_t now_us = wall_us();
    const int64_t lag = now_us - b.ev_us;
    std::lock_guard<std::mutex> lk(mu_);
    auto it = index_.find(b.sym);
    if (it == index_.end()) { ++unknown_; return; }
    Quote& q = quotes_[it->second];
    if (evq_ && quote_changed(q, b.bid_px, b.ask_px, b.bid_qty, b.ask_qty))
      push_event(Event{b.ev_us, now_us, sym_ids_[it->second], kEvQuote, b.bid_px, b.ask_px, b.bid_qty, b.ask_qty});
    q.bid_px = b.bid_px; q.ask_px = b.ask_px;
    q.bid_qty = b.bid_qty; q.ask_qty = b.ask_qty;
    q.ev_us = b.ev_us; q.valid = true; q.streamed = true;
    if ((m & 3) == 0 && lag_.size() < 16384) lag_.push_back(lag);
  }

  // true = reconnect
  bool on_text(const uint8_t* p, size_t n) {
    std::string_view s((const char*)p, n);
    if (s.find("serverShutdown") != std::string_view::npos) {
      fprintf(stderr, "[sbe] conn%d: serverShutdown -> reconnect\n", id_);
      return true;
    }
    if (s.find("\"error\"") != std::string_view::npos || s.find("\"code\"") != std::string_view::npos)
      fprintf(stderr, "[sbe] conn%d: pesan server: %.*s\n", id_, (int)std::min<size_t>(n, 200), s.data());
    return false;
  }

  int id_;
  BinanceConfig cfg_;
  std::vector<std::string> names_;     // tidak boleh diubah setelah ctor (index_ menunjuk ke sini)
  std::vector<int32_t> sym_ids_;
  std::vector<Quote> quotes_;
  std::unordered_map<std::string_view, size_t> index_;
  std::mutex mu_;                      // quotes_ + lag_
  std::vector<int64_t> lag_;           // mikrodetik, sampel tiap 4 pesan
  std::unordered_set<std::string> ovf_seen_;  // simbol yang sudah dicatat meluap (thread koneksi saja)
  std::mutex fd_mu_;
  int fd_ = -1;
  std::thread th_;
  std::atomic<bool> stop_{false};
  std::atomic<bool> connected_{false};
  std::atomic<int64_t> last_rx_{0};
  std::atomic<uint64_t> msgs_{0}, bad_{0}, unknown_{0}, overflow_{0}, clamp_{0}, reconnects_{0};
  std::atomic<size_t> ovf_syms_{0};
  std::unique_ptr<EventQueue> evq_;            // null bila mode event mati
  std::atomic<uint64_t> ev_drop_{0};
  bool up_emitted_ = false;                    // thread koneksi saja
};

// ---------------------------------------------------------------- feed
class BinanceSbeFeed : public Feed {
 public:
  BinanceSbeFeed(BinanceConfig cfg, const std::vector<std::string>& names,
                 const std::vector<int32_t>& ids)
      : cfg_(std::move(cfg)), n_total_(names.size()) {
    size_t need = (names.size() + kMaxStreamsPerConn - 1) / kMaxStreamsPerConn;
    size_t n = std::max<size_t>((size_t)std::max(cfg_.connections, 1), need);
    n = std::max<size_t>(1, std::min(n, names.size()));
    std::vector<std::vector<std::string>> nm(n);
    std::vector<std::vector<int32_t>> id(n);
    for (size_t i = 0; i < names.size(); ++i) {  // round-robin -> beban merata antar koneksi
      nm[i % n].push_back(names[i]);
      id[i % n].push_back(ids[i]);
    }
    for (size_t k = 0; k < n; ++k)
      conns_.push_back(std::make_unique<SbeConnection>((int)k, cfg_, std::move(nm[k]), std::move(id[k])));
    fprintf(stderr, "[sbe] %zu simbol dibagi ke %zu koneksi\n", n_total_, n);
  }

  void enable_events() override {
    for (auto& c : conns_) c->enable_events();
  }
  std::vector<EventSource> event_sources() override {
    std::vector<EventSource> v;
    for (auto& c : conns_) v.push_back(c->event_source());
    return v;
  }

  void run(TickQueue& q, std::atomic<bool>& stop) override {
    const int64_t delay_ns = (int64_t)cfg_.sample_delay_ms * 1'000'000LL;
    fprintf(stderr, "[sbe] jeda snapshot %d ms setelah batas detik\n", cfg_.sample_delay_ms);
    seed_from_rest();

    std::vector<Tick> buf;
    buf.reserve(n_total_ + 16);
    std::vector<uint64_t> prev_msgs(conns_.size(), 0);
    size_t started = 0;
    int64_t next_start = steady_ms();
    int64_t last_bucket = 0;
    int64_t last_wd = steady_ms(), last_rep = last_wd;

    while (!stop.load(std::memory_order_relaxed)) {
      int64_t ms = steady_ms();

      // start koneksi bertahap (stagger) supaya tidak menabrak batas percobaan koneksi
      if (started < conns_.size() && ms >= next_start) {
        conns_[started++]->start();
        next_start = ms + kStaggerMs;
      }

      int64_t now = now_ns();
      int64_t T = now - now % kNsSec;
      if (T > last_bucket && now >= T + delay_ns) {
        buf.clear();
        for (auto& c : conns_)
          if (c->alive(ms)) c->snapshot(buf, T);
        bool ok = true;
        for (const Tick& t : buf) {
          while (!q.push(t)) {  // backpressure
            if (stop.load()) { ok = false; break; }
            std::this_thread::yield();
          }
          if (!ok) break;
        }
        if (!ok) break;
        last_bucket = T;
      }

      if (ms - last_wd >= 1000) {
        for (auto& c : conns_) c->watchdog(ms);
        last_wd = ms;
      }
      if (ms - last_rep >= kReportMs) {
        report(ms - last_rep, prev_msgs);
        last_rep = ms;
      }

      int64_t next = (T > last_bucket) ? T + delay_ns : T + kNsSec + delay_ns;
      int64_t wait = next - now_ns();
      if (wait > 0)
        std::this_thread::sleep_for(std::chrono::nanoseconds(std::min<int64_t>(wait, 20'000'000)));
    }

    for (auto& c : conns_) c->request_stop();
    for (auto& c : conns_) c->join();
  }

 private:
  void seed_from_rest() {
    try {
      auto bt = fetch_book_tickers(cfg_.rest_host);
      size_t hit = 0;
      for (const auto& [name, quote] : bt)
        for (auto& c : conns_)
          if (c->seed(name, quote)) { ++hit; break; }
      fprintf(stderr, "[sbe] seed REST bookTicker: %zu/%zu simbol\n", hit, n_total_);
    } catch (const std::exception& e) {
      fprintf(stderr, "[sbe] seed REST gagal (lanjut tanpa seed): %s\n", e.what());
    }
  }

  void report(int64_t dt_ms, std::vector<uint64_t>& prev) {
    for (size_t i = 0; i < conns_.size(); ++i) {
      auto s = conns_[i]->take_stats();
      double rate = (s.msgs - prev[i]) * 1000.0 / (double)dt_ms;
      prev[i] = s.msgs;
      fprintf(stderr,
              "[sbe] conn%zu %s syms=%zu msg/s=%.0f lag_med=%.0fms lag_p99=%.0fms (n=%zu) "
              "bad=%llu unk=%llu ovf=%llu clamp=%llu ovf_syms=%zu reconnect=%llu\n",
              i, s.up ? "UP" : "DOWN", s.nsyms, rate, s.lag_med_ms, s.lag_p99_ms, s.lag_n,
              (unsigned long long)s.bad, (unsigned long long)s.unknown,
              (unsigned long long)s.overflow, (unsigned long long)s.clamp, s.ovf_syms,
              (unsigned long long)s.reconnects);
      if (s.lag_n > 20 && (s.lag_med_ms > 500 || s.lag_med_ms < -500))
        fprintf(stderr, "[sbe] WARN conn%zu: lag median %.0f ms -> cek jam sistem (chrony/w32tm)\n",
                i, s.lag_med_ms);
    }
  }

  BinanceConfig cfg_;
  size_t n_total_;
  std::vector<std::unique_ptr<SbeConnection>> conns_;
};

}  // namespace vega