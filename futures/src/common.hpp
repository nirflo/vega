#pragma once
// Pembantu bersama feed futures: angka, REST HTTPS, status quote.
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

inline constexpr size_t kSubscribeBatch = 100;      // stream per pesan SUBSCRIBE
inline constexpr int kSubscribeGapMs = 250;         // 4 pesan/detik (batas 5/detik/koneksi)
inline constexpr int64_t kDeadMs = 45'000;          // tanpa frame > ini: paksa reconnect
inline constexpr int64_t kReportMs = 30'000;
inline constexpr int kStaggerMs = 3'000;            // jeda antar start koneksi
inline constexpr int64_t kNsSec = 1'000'000'000LL;
inline int64_t steady_ms() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::steady_clock::now().time_since_epoch()).count();
}
inline int64_t wall_us() {
  return std::chrono::duration_cast<std::chrono::microseconds>(
             std::chrono::system_clock::now().time_since_epoch()).count();
}

// Ringkasan durasi (nanodetik) menjadi median, p99 dan maksimum dalam mikrodetik.
struct DurSummary {
  size_t n = 0;
  double med_us = 0, p99_us = 0, max_us = 0;
};
inline DurSummary summarize_ns(std::vector<int64_t>& v) {
  DurSummary s;
  s.n = v.size();
  if (v.empty()) return s;
  const size_t m = v.size() / 2, p = v.size() * 99 / 100;
  std::nth_element(v.begin(), v.begin() + m, v.end());
  s.med_us = (double)v[m] / 1000.0;
  std::nth_element(v.begin(), v.begin() + p, v.end());
  s.p99_us = (double)v[p] / 1000.0;
  s.max_us = (double)*std::max_element(v.begin(), v.end()) / 1000.0;
  return s;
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

struct Quote {
  int64_t bid_px = 0, ask_px = 0, bid_qty = 0, ask_qty = 0;
  int64_t ev_us = 0;
  bool valid = false;     // sudah menerima minimal satu update dari WebSocket pada proses ini
  bool streamed = false;  // sudah ada update dari stream pada sesi koneksi ini
};

// Event dicatat bila quote berubah, atau bila ini update stream pertama simbol itu pada sesi ini
// (menjadi titik awal untuk penyelarasan waktu, termasuk setelah reconnect).
inline bool quote_changed(const Quote& q, int64_t bp, int64_t ap, int64_t bq, int64_t aq) {
  return !q.streamed || q.bid_px != bp || q.ask_px != ap || q.bid_qty != bq || q.ask_qty != aq;
}

}  // namespace vega
