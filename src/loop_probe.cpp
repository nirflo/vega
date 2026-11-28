// loop_probe: uji jalur TCP loopback tanpa collector (alat ukur terpisah).
// Meniru pola siaran Vega: satu frame besar (default 1381 baris x 48 byte) tiap detik pada detik+offset.
// Setiap frame membawa jam kirim; penerima menghitung selisih terhadap jam terima (jam sistem yang sama).
//
// Mode:
//   --self                         server dan klien dalam satu proses (menguji kernel/loopback saja)
//   --serve [--port 9600]          hanya server (mis. di dalam container)
//   --connect [--host 127.0.0.1] [--port 9600]   hanya klien (mis. di WSL)
// Opsi: --seconds 120  --rows 1381  --offset-ms 30  --slow-ms 50
//
// Keluaran klien: "loop delay_ms n= min= med= p95= max=" dan "loop event utc=HH:MM:SS delay_ms=..." per kejadian lambat.
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <unistd.h>
#include <fcntl.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <string>
#include <thread>
#include <vector>

static int64_t wall_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::system_clock::now().time_since_epoch()).count();
}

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

static void run_server(int port, int seconds, size_t rows, int offset_ms, std::atomic<bool>* ready) {
  int ls = ::socket(AF_INET, SOCK_STREAM, 0);
  int one = 1;
  setsockopt(ls, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
  sockaddr_in a{};
  a.sin_family = AF_INET;
  a.sin_port = htons((uint16_t)port);
  inet_pton(AF_INET, "127.0.0.1", &a.sin_addr);
  if (::bind(ls, (sockaddr*)&a, sizeof a) != 0 || ::listen(ls, 1) != 0) { perror("bind/listen"); exit(1); }
  if (ready) *ready = true;
  int fd = ::accept(ls, nullptr, nullptr);
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
  int sndbuf = 4 << 20;
  setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &sndbuf, sizeof sndbuf);

  ::fcntl(fd, F_SETFL, ::fcntl(fd, F_GETFL, 0) | O_NONBLOCK);  // sama seperti LiveServer: kirim tanpa blokir
  std::vector<char> body(rows * 48, 0);
  for (int i = 0; i < seconds; ++i) {
    int64_t now = wall_ns();
    int64_t next = (now / 1000000000LL + 1) * 1000000000LL + (int64_t)offset_ms * 1000000LL;
    std::this_thread::sleep_for(std::chrono::nanoseconds(next - now));
    int64_t send_ns = wall_ns();
    memcpy(body.data(), &send_ns, sizeof send_ns);
    uint32_t hdr[2] = {2u, (uint32_t)body.size()};
    iovec iov[2] = {{hdr, 8}, {body.data(), body.size()}};
    msghdr m{};
    m.msg_iov = iov;
    m.msg_iovlen = 2;
    ssize_t r = ::sendmsg(fd, &m, MSG_NOSIGNAL | MSG_DONTWAIT);
    if (r != (ssize_t)(8 + body.size())) {
      if (errno != EPIPE && errno != ECONNRESET)
        fprintf(stderr, "server: sendmsg gagal (%zd, errno=%d)\n", r, errno);
      break;
    }
  }
  ::close(fd);
  ::close(ls);
}

static int run_client(const std::string& host, int port, int seconds, double slow_ms) {
  int fd = -1;
  for (int tries = 0; tries < 50 && fd < 0; ++tries) {
    int s = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_port = htons((uint16_t)port);
    inet_pton(AF_INET, host.c_str(), &a.sin_addr);
    if (::connect(s, (sockaddr*)&a, sizeof a) == 0) fd = s;
    else { ::close(s); std::this_thread::sleep_for(std::chrono::milliseconds(100)); }
  }
  if (fd < 0) { perror("connect"); return 1; }
  int one = 1;
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
  std::vector<double> d;
  std::vector<char> body;
  while ((int)d.size() < seconds) {
    uint32_t hdr[2];
    if (!read_exact(fd, hdr, 8)) break;
    body.resize(hdr[1]);
    if (!read_exact(fd, body.data(), hdr[1])) break;
    int64_t now = wall_ns();
    int64_t send_ns;
    memcpy(&send_ns, body.data(), sizeof send_ns);
    double ms = (double)(now - send_ns) / 1e6;
    d.push_back(ms);
    if (ms > slow_ms) {
      time_t sec = (time_t)(send_ns / 1000000000LL);
      struct tm tmv;
      gmtime_r(&sec, &tmv);
      char hms[16];
      strftime(hms, sizeof hms, "%H:%M:%S", &tmv);
      printf("loop event utc=%s delay_ms=%.1f\n", hms, ms);
    }
  }
  ::close(fd);
  if (d.empty()) { printf("loop delay_ms n=0\n"); return 1; }
  std::vector<double> v = d;
  std::sort(v.begin(), v.end());
  auto q = [&](double p) { return v[(size_t)(p * (double)(v.size() - 1))]; };
  size_t slow = (size_t)std::count_if(d.begin(), d.end(), [&](double x) { return x > slow_ms; });
  printf("loop delay_ms n=%zu min=%.3f med=%.3f p95=%.3f max=%.3f slow=%zu (> %.0f ms)\n",
         v.size(), v.front(), q(0.5), q(0.95), v.back(), slow, slow_ms);
  return 0;
}

int main(int argc, char** argv) {
  std::string mode, host = "127.0.0.1";
  int port = 9600, seconds = 120, offset_ms = 30;
  size_t rows = 1381;
  double slow_ms = 50.0;
  for (int i = 1; i < argc; ++i) {
    if (!strcmp(argv[i], "--self")) mode = "self";
    else if (!strcmp(argv[i], "--serve")) mode = "serve";
    else if (!strcmp(argv[i], "--connect")) mode = "connect";
    else if (!strcmp(argv[i], "--host") && i + 1 < argc) host = argv[++i];
    else if (!strcmp(argv[i], "--port") && i + 1 < argc) port = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--seconds") && i + 1 < argc) seconds = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--rows") && i + 1 < argc) rows = (size_t)atoi(argv[++i]);
    else if (!strcmp(argv[i], "--offset-ms") && i + 1 < argc) offset_ms = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--slow-ms") && i + 1 < argc) slow_ms = atof(argv[++i]);
  }
  if (mode.empty()) { fprintf(stderr, "pakai --self, --serve, atau --connect\n"); return 1; }
  if (mode == "serve") { run_server(port, seconds, rows, offset_ms, nullptr); return 0; }
  if (mode == "connect") return run_client(host, port, seconds, slow_ms);
  std::atomic<bool> ready{false};
  std::thread srv([&] { run_server(port, seconds, rows, offset_ms, &ready); });
  while (!ready) std::this_thread::sleep_for(std::chrono::milliseconds(5));
  int rc = run_client("127.0.0.1", port, seconds, slow_ms);
  srv.join();
  return rc;
}