// live_reader: alat ukur siaran Vega (terpisah dari collector).
// Pakai: ./build/live_reader [--host 127.0.0.1] [--port 9500] [--symbol BTCUSDT]
//                            [--count 30] [--sample-ms 60] [--quiet]
//
// Metrik (semua memakai jam lokal yang sama, jadi bebas offset jam Binance):
//   bucket_to_arrival_ms : jam lokal saat frame tiba - label detik bucket
//   post_sample_ms       : bucket_to_arrival_ms - sample-ms (waktu setelah pengambilan sampel:
//                          antre, flush, siaran TCP). Ini bagian yang bisa dikurangi di collector.
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>
#include "types.hpp"

static_assert(sizeof(Tick) == 48, "layout Tick harus 48 byte");

static bool read_exact(int fd, void* buf, size_t n) {
  auto* p = (char*)buf;
  while (n) {
    ssize_t r = ::recv(fd, p, n, 0);
    if (r <= 0) return false;
    p += r;
    n -= (size_t)r;
  }
  return true;
}

static int64_t wall_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::system_clock::now().time_since_epoch()).count();
}

// Isi array setelah kunci, mis. "names":[ ... ].
static std::string array_of(const std::string& js, const char* key) {
  size_t k = js.find(std::string("\"") + key + "\":[");
  if (k == std::string::npos) return "";
  size_t b = js.find('[', k) + 1, e = js.find(']', b);
  return js.substr(b, e - b);
}

static void print_stats(const char* name, std::vector<double> v) {
  if (v.empty()) { printf("live %s n=0\n", name); return; }
  std::sort(v.begin(), v.end());
  auto q = [&](double p) { return v[(size_t)(p * (double)(v.size() - 1))]; };
  printf("live %s n=%zu min=%.1f med=%.1f p95=%.1f max=%.1f\n",
         name, v.size(), v.front(), q(0.5), q(0.95), v.back());
}

int main(int argc, char** argv) {
  std::string host = "127.0.0.1", symbol = "BTCUSDT";
  int port = 9500, count = 30;
  double sample_ms = 60.0;
  bool quiet = false;
  for (int i = 1; i < argc; ++i) {
    if (!strcmp(argv[i], "--host") && i + 1 < argc) host = argv[++i];
    else if (!strcmp(argv[i], "--port") && i + 1 < argc) port = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--symbol") && i + 1 < argc) symbol = argv[++i];
    else if (!strcmp(argv[i], "--count") && i + 1 < argc) count = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--sample-ms") && i + 1 < argc) sample_ms = atof(argv[++i]);
    else if (!strcmp(argv[i], "--quiet")) quiet = true;
  }

  int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  sockaddr_in a{};
  a.sin_family = AF_INET;
  a.sin_port = htons((uint16_t)port);
  inet_pton(AF_INET, host.c_str(), &a.sin_addr);
  if (::connect(fd, (sockaddr*)&a, sizeof a) != 0) {
    perror("connect");
    return 1;
  }
  int one = 1;
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
  if (!quiet) printf("terhubung ke %s:%d\n", host.c_str(), port);

  int32_t sid = -1;
  std::vector<double> arrival, post;
  size_t rows_min = SIZE_MAX, rows_max = 0, missing = 0;
  int64_t prev_bucket = 0;
  std::vector<char> payload;
  while ((int)arrival.size() < count) {
    uint32_t hdr[2];
    if (!read_exact(fd, hdr, 8)) { fprintf(stderr, "koneksi ditutup server\n"); break; }
    payload.resize(hdr[1]);
    if (!read_exact(fd, payload.data(), hdr[1])) { fprintf(stderr, "koneksi ditutup server\n"); break; }
    int64_t now = wall_ns();

    if (hdr[0] == 1) {
      std::string js(payload.begin(), payload.end());
      std::string names = array_of(js, "names"), ids = array_of(js, "ids");
      size_t idx = 0, pos = 0, found = std::string::npos;
      const std::string want = "\"" + symbol + "\"";
      while (pos < names.size()) {
        size_t c = names.find(',', pos);
        if (c == std::string::npos) c = names.size();
        if (names.compare(pos, c - pos, want) == 0) { found = idx; break; }
        pos = c + 1;
        ++idx;
      }
      if (found != std::string::npos) {
        pos = 0;
        for (size_t k = 0; k <= found; ++k) {
          size_t c = ids.find(',', pos);
          if (k == found) { sid = atoi(ids.substr(pos, c - pos).c_str()); break; }
          pos = c + 1;
        }
      }
      if (!quiet) printf("tabel simbol diterima; %s -> id %d\n", symbol.c_str(), sid);
    } else if (hdr[0] == 2) {
      size_t n = hdr[1] / sizeof(Tick);
      if (n == 0) continue;
      const Tick* t = (const Tick*)payload.data();
      int64_t bucket = t[n - 1].ts / 1000000000LL;
      double ms = (double)(now - t[n - 1].ts) / 1e6;
      arrival.push_back(ms);
      post.push_back(ms - sample_ms);
      rows_min = std::min(rows_min, n);
      rows_max = std::max(rows_max, n);
      if (prev_bucket && bucket > prev_bucket + 1) missing += (size_t)(bucket - prev_bucket - 1);
      prev_bucket = bucket;
      if (!quiet) {
        printf("bucket=%lld baris=%zu tiba=%.1f ms post_sample=%.1f ms",
               (long long)bucket, n, ms, ms - sample_ms);
        for (size_t i = 0; i < n; ++i)
          if (t[i].sym == sid)
            printf(" | %s bid=%.8g ask=%.8g", symbol.c_str(), t[i].bid_px * 1e-8, t[i].ask_px * 1e-8);
        printf("\n");
      }
    }
  }
  ::close(fd);

  print_stats("bucket_to_arrival_ms", arrival);
  print_stats("post_sample_ms", post);
  if (!arrival.empty())
    printf("live rows_per_bucket min=%zu max=%zu missing_buckets=%zu\n", rows_min, rows_max, missing);
  return 0;
}