// live_reader: alat ukur siaran event Vega (terpisah dari collector).
// Pakai: ./build/live_reader [--host 127.0.0.1] [--port 9510] [--symbol BTCUSDT] [--seconds 30]
//                            [--print-max 20] [--quiet]
//
// Terhubung ke port event collector (frame tipe 3), membaca selama --seconds detik, lalu mencetak:
//   live events n=... per_sec=...        jumlah event dan laju
//   live types quote=... keyframe=... conn_up=... conn_down=... dropped=...
//   live exchange_to_collector_ms        recv_us - ev_us   (jaringan + sisi bursa; bergantung pada jam)
//   live collector_to_reader_ms          jam baca - recv_us (antrean + pompa + TCP lokal; jam sistem yang sama)
//   live exchange_to_reader_ms           jumlah keduanya
// --symbol: cetak sampai --print-max event pertama simbol itu (quote dan keyframe).
// Jam sistem harus sinkron (chrony) agar exchange_to_collector_ms bermakna; collector_to_reader_ms tidak terpengaruh.
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>
#include "types.hpp"

static int64_t wall_us() {
  return std::chrono::duration_cast<std::chrono::microseconds>(
             std::chrono::system_clock::now().time_since_epoch()).count();
}

// Baca tepat n byte. Socket memakai SO_RCVTIMEO 1 detik; deadline_us menghentikan pembacaan.
static bool read_exact(int fd, void* buf, size_t n, int64_t deadline_us) {
  auto* p = (char*)buf;
  while (n) {
    ssize_t r = ::recv(fd, p, n, 0);
    if (r == 0) return false;
    if (r < 0) {
      const bool retry = errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR;
      if (retry && wall_us() < deadline_us) continue;
      return false;
    }
    p += r;
    n -= (size_t)r;
  }
  return true;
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
  printf("live %s n=%zu min=%.2f med=%.2f p90=%.2f p99=%.2f max=%.2f\n", name, v.size(), v.front(), q(0.5),
         q(0.9), q(0.99), v.back());
}

int main(int argc, char** argv) {
  std::string host = "127.0.0.1", symbol;
  int port = 9510, print_max = 20;
  double seconds = 30.0;
  bool quiet = false;
  for (int i = 1; i < argc; ++i) {
    if (!strcmp(argv[i], "--host") && i + 1 < argc) host = argv[++i];
    else if (!strcmp(argv[i], "--port") && i + 1 < argc) port = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--symbol") && i + 1 < argc) symbol = argv[++i];
    else if (!strcmp(argv[i], "--seconds") && i + 1 < argc) seconds = atof(argv[++i]);
    else if (!strcmp(argv[i], "--print-max") && i + 1 < argc) print_max = atoi(argv[++i]);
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
  timeval tv{1, 0};
  setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
  if (!quiet) printf("terhubung ke %s:%d\n", host.c_str(), port);

  const int64_t t_start = wall_us();
  const int64_t deadline = t_start + (int64_t)(seconds * 1e6);
  int32_t sid = -1;
  uint64_t n_quote = 0, n_key = 0, n_up = 0, n_down = 0, n_drop = 0, n_other = 0, n_events = 0;
  uint64_t dropped_rows = 0;
  std::vector<double> d_net, d_own, d_all;
  int printed = 0;
  std::vector<char> payload;

  while (wall_us() < deadline) {
    uint32_t hdr[2];
    if (!read_exact(fd, hdr, 8, deadline)) break;
    payload.resize(hdr[1]);
    if (!read_exact(fd, payload.data(), hdr[1], deadline)) break;
    const int64_t rx = wall_us();

    if (hdr[0] == 1) {
      std::string js(payload.begin(), payload.end());
      std::string names = array_of(js, "names"), ids = array_of(js, "ids");
      size_t total = names.empty() ? 0 : (size_t)std::count(names.begin(), names.end(), ',') + 1;
      if (!symbol.empty()) {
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
      }
      if (!quiet) printf("tabel simbol diterima: %zu simbol; %s -> id %d\n", total, symbol.c_str(), sid);
    } else if (hdr[0] == 3) {
      const size_t n = hdr[1] / sizeof(Event);
      const Event* e = (const Event*)payload.data();
      for (size_t i = 0; i < n; ++i) {
        ++n_events;
        switch (ev_type(e[i].flags)) {
          case kEvQuote: ++n_quote; break;
          case kEvKeyframe: ++n_key; break;
          case kEvConnUp: ++n_up; break;
          case kEvConnDown: ++n_down; break;
          case kEvDropped: ++n_drop; dropped_rows += (uint64_t)e[i].bid_px; break;
          default: ++n_other; break;
        }
        const int t = ev_type(e[i].flags);
        if (t == kEvQuote || t == kEvKeyframe) {
          d_own.push_back((double)(rx - e[i].recv_us) / 1000.0);
          if (e[i].ev_us > 0 && t == kEvQuote) {
            d_net.push_back((double)(e[i].recv_us - e[i].ev_us) / 1000.0);
            d_all.push_back((double)(rx - e[i].ev_us) / 1000.0);
          }
        }
        if (sid >= 0 && e[i].sym == sid && printed < print_max && (t == kEvQuote || t == kEvKeyframe)) {
          printf("%s %s bid=%.8g ask=%.8g bidqty=%.8g askqty=%.8g tiba_ms=%.2f\n", symbol.c_str(),
                 t == kEvKeyframe ? "keyframe" : "quote", e[i].bid_px * 1e-8, e[i].ask_px * 1e-8,
                 e[i].bid_qty * 1e-8, e[i].ask_qty * 1e-8, (double)(rx - e[i].recv_us) / 1000.0);
          ++printed;
        }
      }
    }
  }
  ::close(fd);

  const double secs = (double)(wall_us() - t_start) / 1e6;
  printf("live events n=%llu per_sec=%.0f\n", (unsigned long long)n_events,
         secs > 0 ? (double)n_events / secs : 0.0);
  printf("live types quote=%llu keyframe=%llu conn_up=%llu conn_down=%llu dropped=%llu (baris terbuang %llu)\n",
         (unsigned long long)n_quote, (unsigned long long)n_key, (unsigned long long)n_up,
         (unsigned long long)n_down, (unsigned long long)n_drop, (unsigned long long)dropped_rows);
  print_stats("exchange_to_collector_ms", d_net);
  print_stats("collector_to_reader_ms", d_own);
  print_stats("exchange_to_reader_ms", d_all);
  return n_events > 0 ? 0 : 1;
}
