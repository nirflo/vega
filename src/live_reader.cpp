// live_reader: penerima siaran Vega (alat ukur, terpisah dari collector).
// Pakai: ./build/live_reader [--host 127.0.0.1] [--port 9500] [--symbol BTCUSDT] [--count 30]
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

// Ambil isi array setelah kunci, mis. "names":[ ... ] -> potongan di dalam kurung siku.
static std::string array_of(const std::string& js, const char* key) {
  size_t k = js.find(std::string("\"") + key + "\":[");
  if (k == std::string::npos) return "";
  size_t b = js.find('[', k) + 1, e = js.find(']', b);
  return js.substr(b, e - b);
}

int main(int argc, char** argv) {
  std::string host = "127.0.0.1", symbol = "BTCUSDT";
  int port = 9500, count = 30;
  for (int i = 1; i < argc; ++i) {
    if (!strcmp(argv[i], "--host") && i + 1 < argc) host = argv[++i];
    else if (!strcmp(argv[i], "--port") && i + 1 < argc) port = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--symbol") && i + 1 < argc) symbol = argv[++i];
    else if (!strcmp(argv[i], "--count") && i + 1 < argc) count = atoi(argv[++i]);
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
  printf("terhubung ke %s:%d\n", host.c_str(), port);

  int32_t sid = -1;
  std::vector<double> delays;
  std::vector<char> payload;
  while ((int)delays.size() < count) {
    uint32_t hdr[2];
    if (!read_exact(fd, hdr, 8)) { fprintf(stderr, "koneksi ditutup server\n"); break; }
    payload.resize(hdr[1]);
    if (!read_exact(fd, payload.data(), hdr[1])) { fprintf(stderr, "koneksi ditutup server\n"); break; }
    int64_t arrival = wall_ns();

    if (hdr[0] == 1) {  // tabel simbol: cari id untuk --symbol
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
      printf("tabel simbol diterima; %s -> id %d\n", symbol.c_str(), sid);
    } else if (hdr[0] == 2) {  // tick
      size_t n = hdr[1] / sizeof(Tick);
      const Tick* t = (const Tick*)payload.data();
      double ms = (double)(arrival - t[n - 1].ts) / 1e6;
      delays.push_back(ms);
      printf("bucket=%lld baris=%zu tiba=%.0f ms setelah label",
             (long long)(t[n - 1].ts / 1000000000LL), n, ms);
      for (size_t i = 0; i < n; ++i)
        if (t[i].sym == sid)
          printf(" | %s bid=%.8g ask=%.8g", symbol.c_str(), t[i].bid_px * 1e-8, t[i].ask_px * 1e-8);
      printf("\n");
    }
  }
  ::close(fd);

  if (!delays.empty()) {
    std::sort(delays.begin(), delays.end());
    auto q = [&](double p) { return delays[(size_t)(p * (double)(delays.size() - 1))]; };
    printf("\nlatency tiba (ms): n=%zu min=%.0f med=%.0f p95=%.0f max=%.0f\n",
           delays.size(), delays.front(), q(0.5), q(0.95), delays.back());
  }
  return 0;
}