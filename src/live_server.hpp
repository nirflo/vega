#pragma once
// LiveServer: siarkan event ke klien lokal lewat TCP (127.0.0.1) segera setelah tiba, sebelum ditulis
// ke disk. Klien yang lambat diputus; tidak pernah menahan writer.
//
// Protokol (little-endian), tiap frame: u32 tipe, u32 panjang payload, payload.
//   tipe 1 = tabel simbol (dikirim sekali saat klien terhubung): JSON {"names":[...],"ids":[...]}
//   tipe 3 = event: array struct Event mentah, 56 byte per baris. Satu baris per perubahan best bid/ask
//            (atau keyframe); baris kontrol memakai sym = -1 (lihat types.hpp)
//   (tipe 2 = tick per detik dari versi lama sudah tidak dikirim)
//   tipe 4 = akhir riwayat (payload kosong), hanya untuk klien yang meminta riwayat
//
// Cache: event beberapa menit terakhir disimpan di RAM. Klien yang mengirim 4 byte "HIST" segera setelah
// terhubung menerima quote terakhir tiap simbol sebelum jendela cache (sebagai keyframe), isi cache,
// penanda tipe 4, lalu event live tanpa celah. Tanpa "HIST" klien hanya menerima event live.
#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <deque>
#include <list>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#include "types.hpp"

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
  static constexpr size_t kMinEvents = 1 << 16;  // selalu disimpan, sebagai ruang untuk klien yang tertinggal
  static constexpr size_t kMaxEvents = 2'000'000;  // batas memori, sekitar 112 MB
  static constexpr size_t kChunk = 4096;

  LiveServer(int port, std::string symbols_json, int cache_sec = 300)
      : symbols_json_(std::move(symbols_json)), cache_us_(cache_sec * 1'000'000LL) {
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
    fprintf(stderr, "[live] siaran di 127.0.0.1:%d, cache %d detik\n", port, cache_sec);
  }

  ~LiveServer() {
    {
      std::lock_guard<std::mutex> lk(mu_);
      stop_ = true;
      for (auto& c : clients_) ::shutdown(c.fd, SHUT_RDWR);
    }
    ::shutdown(listen_fd_, SHUT_RDWR);
    ::close(listen_fd_);
    if (th_.joinable()) th_.join();
    for (auto& c : clients_) {
      c.th.join();
      ::close(c.fd);
    }
  }
  LiveServer(const LiveServer&) = delete;
  LiveServer& operator=(const LiveServer&) = delete;

  // Dipanggil pompa event. Klien yang sudah menyusul dikirimi langsung tanpa blokir.
  void publish_events(const Event* e, size_t n) {
    if (n == 0) return;
    {
      std::lock_guard<std::mutex> lk(mu_);
      ring_.insert(ring_.end(), e, e + n);
      const int64_t cutoff = e[n - 1].recv_us - cache_us_;
      while (ring_.size() > kMaxEvents || (ring_.size() > kMinEvents && ring_.front().recv_us < cutoff)) {
        remember(ring_.front());
        ring_.pop_front();
        ++first_;
      }
      for (auto& c : clients_)
        if (c.live && !send_frame(c.fd, 3u, e, n * sizeof(Event), MSG_DONTWAIT)) drop(c);
    }
  }

 private:
  struct Client {
    int fd = -1;
    bool live = false;  // dikirimi langsung oleh pompa; hanya diubah di bawah mu_
    std::atomic<bool> done{false};
    std::thread th;
  };

  // Quote terakhir yang sudah keluar dari cache, per simbol.
  void remember(const Event& e) {
    const int32_t type = ev_type(e.flags);
    if (e.sym < 0 || (type != kEvQuote && type != kEvKeyframe)) return;
    if ((size_t)e.sym >= base_.size()) base_.resize((size_t)e.sym + 1, Event{});
    base_[(size_t)e.sym] = e;
    base_[(size_t)e.sym].flags = kEvKeyframe;
  }

  static bool send_all(int fd, const void* p, size_t n) {
    const char* c = static_cast<const char*>(p);
    while (n > 0) {
      const ssize_t r = ::send(fd, c, n, MSG_NOSIGNAL);
      if (r < 0 && errno == EINTR) continue;
      if (r <= 0) return false;
      c += r;
      n -= (size_t)r;
    }
    return true;
  }

  // Dengan MSG_DONTWAIT, terkirim sebagian = bingkai rusak -> klien diputus.
  static bool send_frame(int fd, uint32_t type, const void* body, size_t len, int flags = 0) {
    const uint32_t hdr[2] = {type, (uint32_t)len};
    iovec iov[2] = {{(void*)hdr, 8}, {(void*)body, len}};
    msghdr m{};
    m.msg_iov = iov;
    m.msg_iovlen = 2;
    const ssize_t r = ::sendmsg(fd, &m, MSG_NOSIGNAL | flags);
    if (r == (ssize_t)(8 + len)) return true;
    if (r < 0 || (flags & MSG_DONTWAIT)) return false;
    if (r < 8) return send_all(fd, (const char*)hdr + r, 8 - (size_t)r) && send_all(fd, body, len);
    return send_all(fd, (const char*)body + (r - 8), len - (size_t)(r - 8));
  }

  void drop(Client& c) {
    c.live = false;
    ::shutdown(c.fd, SHUT_RDWR);
    if (!stop_) fprintf(stderr, "[live] klien diputus (lambat atau sudah tutup)\n");
    c.done = true;
  }

  void serve(Client& c, uint64_t cursor) {
    std::vector<Event> buf;
    uint64_t history_end = 0;
    bool history = false;
    bool ok = send_frame(c.fd, 1u, symbols_json_.data(), symbols_json_.size());

    pollfd p{c.fd, POLLIN, 0};
    char req[4] = {};
    if (ok && ::poll(&p, 1, 200) > 0 && ::recv(c.fd, req, 4, MSG_WAITALL) == 4 && !std::memcmp(req, "HIST", 4)) {
      {
        std::lock_guard<std::mutex> lk(mu_);
        for (const auto& e : base_)
          if (e.recv_us != 0) buf.push_back(e);
        cursor = first_;
        history_end = first_ + ring_.size();
      }
      history = true;
      fprintf(stderr, "[live] riwayat: %zu quote terakhir, %llu event cache\n", buf.size(),
              (unsigned long long)(history_end - cursor));
      if (!buf.empty()) ok = send_frame(c.fd, 3u, buf.data(), buf.size() * sizeof(Event));
    }

    while (ok) {
      if (history && cursor >= history_end) {
        ok = send_frame(c.fd, 4u, nullptr, 0);
        history = false;
        continue;
      }
      {
        std::lock_guard<std::mutex> lk(mu_);
        const uint64_t last = first_ + ring_.size();
        if (stop_ || cursor < first_) break;  // berhenti, atau klien tertinggal melewati cache
        if (cursor == last && !history) {     // sudah menyusul: selanjutnya dikirim publish_events
          c.live = true;
          return;
        }
        uint64_t end = std::min<uint64_t>(last, cursor + kChunk);
        if (history) end = std::min(end, history_end);
        buf.assign(ring_.begin() + (long)(cursor - first_), ring_.begin() + (long)(end - first_));
        cursor = end;
      }
      ok = send_frame(c.fd, 3u, buf.data(), buf.size() * sizeof(Event));
    }
    std::lock_guard<std::mutex> lk(mu_);
    drop(c);
  }

  void accept_loop() {
    for (;;) {
      int fd = ::accept(listen_fd_, nullptr, nullptr);
      std::unique_lock<std::mutex> lk(mu_);
      if (stop_) {
        if (fd >= 0) ::close(fd);
        return;
      }
      if (fd < 0) {
        lk.unlock();
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        continue;
      }
      for (auto it = clients_.begin(); it != clients_.end();) {
        if (!it->done) { ++it; continue; }
        it->th.join();
        ::close(it->fd);
        it = clients_.erase(it);
      }
      int one = 1;
      setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
      int sndbuf = 4 << 20;
      setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &sndbuf, sizeof sndbuf);
      timeval tv{5, 0};  // klien yang tidak membaca selama 5 detik diputus
      setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
      Client& c = clients_.emplace_back();
      c.fd = fd;
      const uint64_t cursor = first_ + ring_.size();
      c.th = std::thread([this, &c, cursor] { serve(c, cursor); });
      fprintf(stderr, "[live] klien terhubung (total %zu)\n", clients_.size());
    }
  }

  std::string symbols_json_;
  const int64_t cache_us_;
  int listen_fd_ = -1;
  std::thread th_;
  std::atomic<bool> stop_{false};
  std::mutex mu_;
  std::deque<Event> ring_;
  uint64_t first_ = 0;  // nomor urut ring_.front()
  std::vector<Event> base_;
  std::list<Client> clients_;
};
