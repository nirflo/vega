#pragma once
// LiveServer: siarkan tiap bucket detik ke klien lokal lewat TCP (127.0.0.1) segera setelah tiba,
// sebelum ditulis ke SQLite. Klien yang lambat diputus; tidak pernah menahan writer.
//
// Protokol (little-endian), tiap frame: u32 tipe, u32 panjang payload, payload.
//   tipe 1 = tabel simbol (dikirim sekali saat klien terhubung): JSON {"names":[...],"ids":[...]}
//   tipe 2 = tick: array struct Tick mentah, 48 byte per baris (lihat tools/live_reader.py)
//   tipe 3 = event: array struct Event mentah, 56 byte per baris (port event, mode --events). Satu baris per
//            perubahan best bid/ask; baris kontrol memakai sym = -1 (lihat types.hpp)
#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#include "types.hpp"

static_assert(sizeof(Tick) == 48, "layout Tick harus 48 byte (dipakai klien)");
static_assert(sizeof(Event) == 56, "layout Event harus 56 byte (dipakai klien)");

inline std::string make_symbols_json(const std::vector<std::string>& names,
                                     const std::vector<int32_t>& ids) {
  std::string s = "{\"names\":[";
  for (size_t i = 0; i < names.size(); ++i) {
    if (i) s += ',';
    s += '"';
    s += names[i];  // nama simbol Binance: huruf/angka saja
    s += '"';
  }
  s += "],\"ids\":[";
  for (size_t i = 0; i < ids.size(); ++i) {
    if (i) s += ',';
    s += std::to_string(ids[i]);
  }
  s += "]}";
  return s;
}

class LiveServer {
 public:
  LiveServer(int port, std::string symbols_json) : symbols_json_(std::move(symbols_json)) {
    listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd_ < 0) throw std::runtime_error("live: socket gagal");
    int one = 1;
    setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_port = htons((uint16_t)port);
    inet_pton(AF_INET, "127.0.0.1", &a.sin_addr);  // hanya lokal
    if (::bind(listen_fd_, (sockaddr*)&a, sizeof a) != 0 || ::listen(listen_fd_, 8) != 0) {
      ::close(listen_fd_);
      throw std::runtime_error("live: bind/listen 127.0.0.1:" + std::to_string(port) + " gagal");
    }
    th_ = std::thread([this] { accept_loop(); });
    fprintf(stderr, "[live] siaran di 127.0.0.1:%d\n", port);
  }

  ~LiveServer() {
    stop_ = true;
    ::shutdown(listen_fd_, SHUT_RDWR);
    ::close(listen_fd_);
    if (th_.joinable()) th_.join();
    std::lock_guard<std::mutex> lk(mu_);
    for (int fd : clients_) ::close(fd);
  }
  LiveServer(const LiveServer&) = delete;
  LiveServer& operator=(const LiveServer&) = delete;

  // Dipanggil writer, sebelum insert ke SQLite. Tidak pernah memblokir.
  void publish(const Tick* t, size_t n) { publish_frame(2u, t, n * sizeof(Tick)); }
  void publish_events(const Event* e, size_t n) { publish_frame(3u, e, n * sizeof(Event)); }

 private:
  void publish_frame(uint32_t type, const void* body, size_t len) {
    if (len == 0) return;
    std::lock_guard<std::mutex> lk(mu_);
    if (clients_.empty()) return;
    const uint32_t hdr[2] = {type, (uint32_t)len};
    for (size_t i = 0; i < clients_.size();) {
      if (send_frame(clients_[i], hdr, body, len)) {
        ++i;
      } else {
        ::close(clients_[i]);
        clients_.erase(clients_.begin() + (long)i);
        fprintf(stderr, "[live] klien diputus (lambat atau sudah tutup)\n");
      }
    }
  }

  // Satu sendmsg tanpa blokir. Terkirim sebagian = bingkai rusak -> klien diputus.
  static bool send_frame(int fd, const uint32_t hdr[2], const void* body, size_t len) {
    iovec iov[2];
    iov[0].iov_base = (void*)hdr;
    iov[0].iov_len = 8;
    iov[1].iov_base = (void*)body;
    iov[1].iov_len = len;
    msghdr m{};
    m.msg_iov = iov;
    m.msg_iovlen = 2;
    ssize_t r = ::sendmsg(fd, &m, MSG_NOSIGNAL | MSG_DONTWAIT);
    return r == (ssize_t)(8 + len);
  }

  void accept_loop() {
    while (!stop_) {
      int fd = ::accept(listen_fd_, nullptr, nullptr);
      if (fd < 0) {
        if (stop_) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        continue;
      }
      int one = 1;
      setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
      int sndbuf = 4 << 20;
      setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &sndbuf, sizeof sndbuf);
      timeval tv{1, 0};  // tabel simbol: kirim blocking dengan batas 1 detik
      setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
      const uint32_t hdr[2] = {1u, (uint32_t)symbols_json_.size()};
      iovec iov[2] = {{(void*)hdr, 8}, {(void*)symbols_json_.data(), symbols_json_.size()}};
      msghdr m{};
      m.msg_iov = iov;
      m.msg_iovlen = 2;
      ssize_t r = ::sendmsg(fd, &m, MSG_NOSIGNAL);
      if (r != (ssize_t)(8 + symbols_json_.size())) {
        ::close(fd);
        continue;
      }
      fcntl(fd, F_SETFL, fcntl(fd, F_GETFL, 0) | O_NONBLOCK);  // selanjutnya tanpa blokir
      std::lock_guard<std::mutex> lk(mu_);
      clients_.push_back(fd);
      fprintf(stderr, "[live] klien terhubung (total %zu)\n", clients_.size());
    }
  }

  std::string symbols_json_;
  int listen_fd_ = -1;
  std::thread th_;
  std::atomic<bool> stop_{false};
  std::mutex mu_;
  std::vector<int> clients_;
};