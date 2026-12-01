// live_reader: alat ukur siaran Vega (terpisah dari collector).
// Pakai: ./build/live_reader [--host 127.0.0.1] [--port 9500] [--symbol BTCUSDT]
//                            [--count 30] [--sample-ms 60] [--slow-ms 50] [--max-sec 0] [--quiet]
//   --max-sec N : berhenti setelah N detik walau --count belum tercapai (0 = tanpa batas). Berguna untuk
//                 bursa yang bucket-nya tidak pernah lengkap (mis. satu koneksi mati), supaya alat tidak menggantung.
//
// Satu bucket = satu detik, berisi satu baris per simbol. Collector boleh mengirim satu bucket
// dalam beberapa frame (mis. saat ada hambatan sesaat), jadi alat ini menggabungkan frame per bucket.
//
// Metrik (semua memakai jam lokal yang sama, jadi bebas offset jam Binance):
//   bucket_to_arrival_ms : frame PERTAMA bucket tiba - label detik bucket
//   bucket_complete_ms   : baris TERAKHIR bucket tiba - label detik bucket (saat model bisa memakai bucket penuh)
//   post_sample_ms       : bucket_complete_ms - sample-ms (antre, flush, siaran TCP di collector)
//   buckets split        : bucket yang tiba dalam lebih dari satu frame
//   buckets incomplete   : bucket yang diganti bucket berikutnya sebelum barisnya lengkap
//   live event ...       : satu baris per bucket yang terpecah atau lambat (> --slow-ms setelah sampel);
//                          dicetak juga pada --quiet, dengan jam UTC untuk dicocokkan ke log collector
#include <arpa/inet.h>
#include <sys/time.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <string>
#include <vector>
#include "types.hpp"

static_assert(sizeof(Tick) == 48, "layout Tick harus 48 byte");

static int64_t wall_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::system_clock::now().time_since_epoch()).count();
}

// deadline_ns = 0: tanpa batas waktu. Bila ada, socket memakai SO_RCVTIMEO 1 detik dan pembacaan
// dilanjutkan sampai batas waktu terlampaui.
static bool read_exact(int fd, void* buf, size_t n, int64_t deadline_ns) {
  auto* p = (char*)buf;
  while (n) {
    ssize_t r = ::recv(fd, p, n, 0);
    if (r == 0) return false;
    if (r < 0) {
      bool retry = errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR;
      if (retry && (deadline_ns == 0 || wall_ns() < deadline_ns)) continue;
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
  printf("live %s n=%zu min=%.1f med=%.1f p95=%.1f max=%.1f\n",
         name, v.size(), v.front(), q(0.5), q(0.95), v.back());
}

struct BucketState {
  int64_t ts = 0;         // label bucket (ns)
  size_t rows = 0;
  size_t frames = 0;
  size_t first_rows = 0;  // baris di frame pertama
  double first_ms = 0;    // waktu tiba frame pertama
  bool done = false;      // sudah lengkap dan dicatat
  void reset(int64_t t) { ts = t; rows = 0; frames = 0; first_rows = 0; first_ms = 0; done = false; }
};

static void print_event(const BucketState& b, const char* kind, double complete_ms) {
  time_t sec = (time_t)(b.ts / 1000000000LL);
  struct tm tmv;
  gmtime_r(&sec, &tmv);
  char hms[16];
  strftime(hms, sizeof hms, "%H:%M:%S", &tmv);
  printf("live event kind=%s bucket=%lld utc=%s frames=%zu first_rows=%zu first_ms=%.1f complete_ms=%.1f\n",
         kind, (long long)sec, hms, b.frames, b.first_rows, b.first_ms, complete_ms);
}

int main(int argc, char** argv) {
  std::string host = "127.0.0.1", symbol = "BTCUSDT";
  int port = 9500, count = 30;
  double sample_ms = 60.0, slow_ms = 50.0, max_sec = 0.0;
  bool quiet = false;
  for (int i = 1; i < argc; ++i) {
    if (!strcmp(argv[i], "--host") && i + 1 < argc) host = argv[++i];
    else if (!strcmp(argv[i], "--port") && i + 1 < argc) port = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--symbol") && i + 1 < argc) symbol = argv[++i];
    else if (!strcmp(argv[i], "--count") && i + 1 < argc) count = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--sample-ms") && i + 1 < argc) sample_ms = atof(argv[++i]);
    else if (!strcmp(argv[i], "--slow-ms") && i + 1 < argc) slow_ms = atof(argv[++i]);
    else if (!strcmp(argv[i], "--max-sec") && i + 1 < argc) max_sec = atof(argv[++i]);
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
  const int64_t deadline = max_sec > 0 ? wall_ns() + (int64_t)(max_sec * 1e9) : 0;
  if (deadline) {
    timeval tv{1, 0};
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
  }

  int32_t sid = -1;
  size_t expected = 0;  // jumlah simbol (baris per bucket penuh)
  std::vector<double> first_ms, complete_ms, post_ms;
  std::vector<size_t> totals;
  size_t split = 0, incomplete = 0, missing = 0;
  int64_t prev_done_bucket = 0;
  BucketState cur;
  int done_count = 0;
  std::vector<char> payload;

  auto close_bucket = [&]() {  // dipanggil saat bucket diganti
    if (cur.ts != 0 && !cur.done) {
      ++incomplete;
      totals.push_back(cur.rows);
      print_event(cur, "incomplete", 0.0);
    }
  };

  while (done_count < count) {
    uint32_t hdr[2];
    if (!read_exact(fd, hdr, 8, deadline)) {
      fprintf(stderr, deadline && wall_ns() >= deadline ? "batas waktu --max-sec tercapai\n" : "koneksi ditutup server\n");
      break;
    }
    payload.resize(hdr[1]);
    if (!read_exact(fd, payload.data(), hdr[1], deadline)) {
      fprintf(stderr, deadline && wall_ns() >= deadline ? "batas waktu --max-sec tercapai\n" : "koneksi ditutup server\n");
      break;
    }
    int64_t now = wall_ns();

    if (hdr[0] == 1) {
      std::string js(payload.begin(), payload.end());
      std::string names = array_of(js, "names"), ids = array_of(js, "ids");
      expected = names.empty() ? 0 : (size_t)std::count(names.begin(), names.end(), ',') + 1;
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
      if (!quiet)
        printf("tabel simbol diterima: %zu simbol; %s -> id %d\n", expected, symbol.c_str(), sid);
    } else if (hdr[0] == 2) {
      size_t n = hdr[1] / sizeof(Tick);
      if (n == 0) continue;
      const Tick* t = (const Tick*)payload.data();
      int64_t ts = t[n - 1].ts;
      if (ts != cur.ts) {
        close_bucket();
        cur.reset(ts);
      }
      ++cur.frames;
      cur.rows += n;
      double ms = (double)(now - ts) / 1e6;
      if (cur.frames == 1) {
        first_ms.push_back(ms);
        cur.first_rows = n;
        cur.first_ms = ms;
      }

      if (!quiet) {
        printf("bucket=%lld frame=%zu baris=%zu total=%zu tiba=%.1f ms",
               (long long)(ts / 1000000000LL), cur.frames, n, cur.rows, ms);
        for (size_t i = 0; i < n; ++i)
          if (t[i].sym == sid)
            printf(" | %s bid=%.8g ask=%.8g", symbol.c_str(), t[i].bid_px * 1e-8, t[i].ask_px * 1e-8);
        printf("\n");
      }

      if (!cur.done && expected && cur.rows >= expected) {
        cur.done = true;
        complete_ms.push_back(ms);
        post_ms.push_back(ms - sample_ms);
        totals.push_back(cur.rows);
        if (cur.frames > 1) ++split;
        if (cur.frames > 1 || ms - sample_ms > slow_ms)
          print_event(cur, cur.frames > 1 ? "split" : "slow", ms);
        int64_t b = ts / 1000000000LL;
        if (prev_done_bucket && b > prev_done_bucket + 1) missing += (size_t)(b - prev_done_bucket - 1);
        prev_done_bucket = b;
        ++done_count;
      }
    }
  }
  ::close(fd);

  print_stats("bucket_to_arrival_ms", first_ms);
  print_stats("bucket_complete_ms", complete_ms);
  print_stats("post_sample_ms", post_ms);
  if (!totals.empty()) {
    auto mm = std::minmax_element(totals.begin(), totals.end());
    printf("live rows_per_bucket min=%zu max=%zu\n", *mm.first, *mm.second);
  }
  printf("live buckets complete=%zu split=%zu incomplete=%zu missing=%zu\n",
         complete_ms.size(), split, incomplete, missing);
  return 0;
}