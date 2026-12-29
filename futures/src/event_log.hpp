#pragma once
// Log event biner append-only per jam. Pengganti hot DB SQLite: collector hanya menambah ke ujung file,
// exporter hanya membaca file jam yang sudah tertutup lalu menghapusnya. Tidak ada kunci bersama.
//
// Berkas: DIR/ev-YYYYMMDDHH-NNN.evl  (jam UTC menurut recv_us; NNN = bagian, naik tiap proses start)
//
// Susunan berkas (semua little-endian, tiap blok mulai di batas 8 byte):
//   header berkas 32 byte : magic "VEGAEVL1", versi u32, ukuran record u32 (=56), awal jam i64 (mikrodetik),
//                           nomor bagian u32, cadangan u32
//   blok                  : header 24 byte {magic "BLK1" u32, jenis u32, jumlah u32, panjang u32, crc u32,
//                           cadangan u32} + isi (panjang byte) + padding nol sampai kelipatan 8
//     jenis 1 = tabel simbol : jumlah entri {id i32, panjang nama u16, nama}
//     jenis 2 = event        : jumlah x Event (56 byte, lihat types.hpp)
//   crc = CRC-32 (sama dengan zlib.crc32) atas {jenis, jumlah, panjang} (12 byte) diikuti isi, tanpa padding.
//
// Satu batch = satu blok = satu write(). Pembaca menerima blok selama magic dan crc cocok dan berhenti di
// blok pertama yang rusak, terpotong, atau berisi nol (mati listrik pada XFS dapat meninggalkan byte nol).
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <unistd.h>
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <map>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>
#include "types.hpp"

namespace evlog {

inline constexpr int64_t kHourUs = 3'600'000'000LL;
inline constexpr uint32_t kVersion = 1;
inline constexpr uint32_t kBlockMagic = 0x314B4C42u;  // byte 'B','L','K','1'
inline constexpr uint32_t kKindSymbols = 1, kKindEvents = 2;
inline constexpr size_t kFileHeaderBytes = 32, kBlockHeaderBytes = 24;
inline constexpr char kFileMagic[8] = {'V', 'E', 'G', 'A', 'E', 'V', 'L', '1'};

struct FileHeader {
  char magic[8];
  uint32_t version;
  uint32_t rec_size;
  int64_t hour_us;
  uint32_t part;
  uint32_t reserved;
};
static_assert(sizeof(FileHeader) == kFileHeaderBytes);

struct BlockHeader {
  uint32_t magic, kind, count, bytes, crc, reserved;
};
static_assert(sizeof(BlockHeader) == kBlockHeaderBytes);

using Symbols = std::vector<std::pair<int32_t, std::string>>;

// ---------------------------------------------------------------------------------------------
// CRC-32 (polinomial 0xEDB88320), slice-by-8; hasilnya sama dengan zlib.crc32(data, crc).
struct CrcTables {
  uint32_t t[8][256];
  constexpr CrcTables() : t{} {
    for (uint32_t i = 0; i < 256; ++i) {
      uint32_t c = i;
      for (int k = 0; k < 8; ++k) c = (c & 1) ? (0xEDB88320u ^ (c >> 1)) : (c >> 1);
      t[0][i] = c;
    }
    for (uint32_t i = 0; i < 256; ++i)
      for (int s = 1; s < 8; ++s) t[s][i] = (t[s - 1][i] >> 8) ^ t[0][t[s - 1][i] & 0xFF];
  }
};
inline constexpr CrcTables kCrc{};

inline uint32_t crc32(uint32_t crc, const void* data, size_t n) {
  const uint8_t* p = static_cast<const uint8_t*>(data);
  uint32_t c = ~crc;
  while (n >= 8) {
    uint32_t a, b;
    std::memcpy(&a, p, 4);
    std::memcpy(&b, p + 4, 4);
    a ^= c;
    c = kCrc.t[7][a & 0xFF] ^ kCrc.t[6][(a >> 8) & 0xFF] ^ kCrc.t[5][(a >> 16) & 0xFF] ^ kCrc.t[4][a >> 24] ^
        kCrc.t[3][b & 0xFF] ^ kCrc.t[2][(b >> 8) & 0xFF] ^ kCrc.t[1][(b >> 16) & 0xFF] ^ kCrc.t[0][b >> 24];
    p += 8;
    n -= 8;
  }
  while (n--) c = kCrc.t[0][(c ^ *p++) & 0xFF] ^ (c >> 8);
  return ~c;
}

inline uint32_t block_crc(const BlockHeader& h, const void* payload) {
  return crc32(crc32(0, &h.kind, 12), payload, h.bytes);
}
inline size_t padded(size_t n) { return (n + 7) & ~size_t(7); }

// ---------------------------------------------------------------------------------------------
// Nama berkas dan jam.
inline int64_t hour_floor(int64_t us) { return us - ((us % kHourUs) + kHourUs) % kHourUs; }

inline std::string hour_tag(int64_t hour_us) {
  time_t sec = (time_t)(hour_us / 1'000'000LL);
  struct tm tm{};
  gmtime_r(&sec, &tm);
  char b[48];
  snprintf(b, sizeof b, "%04d%02d%02d%02d", tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday, tm.tm_hour);
  return b;
}

struct FileEntry {
  std::string path;
  int64_t hour_us = 0;
  uint32_t part = 0;
};

// Urai "ev-YYYYMMDDHH-NNN.evl". Mengembalikan false bila bukan berkas log.
inline bool parse_name(const std::string& name, int64_t& hour_us, uint32_t& part) {
  if (name.size() != 21 || name.compare(0, 3, "ev-") != 0 || name[13] != '-' ||
      name.compare(17, 4, ".evl") != 0)
    return false;
  for (size_t i : {3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 14, 15, 16})
    if (name[i] < '0' || name[i] > '9') return false;
  struct tm tm{};
  tm.tm_year = atoi(name.substr(3, 4).c_str()) - 1900;
  tm.tm_mon = atoi(name.substr(7, 2).c_str()) - 1;
  tm.tm_mday = atoi(name.substr(9, 2).c_str());
  tm.tm_hour = atoi(name.substr(11, 2).c_str());
  hour_us = (int64_t)timegm(&tm) * 1'000'000LL;
  part = (uint32_t)atoi(name.substr(14, 3).c_str());
  return true;
}

// Semua berkas log di `dir`, urut (jam, bagian).
inline std::vector<FileEntry> list_files(const std::string& dir) {
  namespace fs = std::filesystem;
  std::vector<FileEntry> out;
  std::error_code ec;
  for (fs::directory_iterator it(dir, ec), end; !ec && it != end; it.increment(ec)) {
    FileEntry f;
    if (!it->is_regular_file(ec)) continue;
    if (!parse_name(it->path().filename().string(), f.hour_us, f.part)) continue;
    f.path = it->path().string();
    out.push_back(std::move(f));
  }
  std::sort(out.begin(), out.end(), [](const FileEntry& a, const FileEntry& b) {
    return a.hour_us != b.hour_us ? a.hour_us < b.hour_us : a.part < b.part;
  });
  return out;
}

inline void fsync_dir(const std::string& dir) {
  int fd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  if (fd < 0) return;
  ::fsync(fd);
  ::close(fd);
}

// ---------------------------------------------------------------------------------------------
// Pembaca.
struct FileInfo {
  bool header_ok = false;
  int64_t hour_us = 0;
  uint32_t part = 0;
  Symbols symbols;
  uint64_t file_bytes = 0, valid_bytes = 0, blocks = 0, events = 0;
  std::string error;  // alasan berhenti sebelum akhir berkas; kosong bila bersih
  bool clean() const { return header_ok && error.empty(); }
};

inline bool decode_symbols(const uint8_t* p, size_t bytes, uint32_t count, Symbols& out) {
  size_t off = 0;
  out.clear();
  for (uint32_t i = 0; i < count; ++i) {
    if (off + 6 > bytes) return false;
    int32_t id;
    uint16_t len;
    std::memcpy(&id, p + off, 4);
    std::memcpy(&len, p + off + 4, 2);
    off += 6;
    if (off + len > bytes) return false;
    out.emplace_back(id, std::string(reinterpret_cast<const char*>(p + off), len));
    off += len;
  }
  return off == bytes;
}

// Baca satu berkas. on_events(const FileInfo& sejauh_ini, const Event* e, size_t n) dipanggil per blok event
// yang sah, dengan info.symbols sudah terisi bila blok simbol sudah lewat. Pointer hanya berlaku selama callback.
// start: offset byte tempat pembacaan dimulai; harus batas blok (0 atau nilai valid_bytes dari pembacaan
// sebelumnya). Blok simbol sebelum start tidak diterjemahkan, jadi info.symbols kosong bila start > header.
template <class F>
FileInfo read_file(const std::string& path, F&& on_events, size_t start = 0) {
  FileInfo info;
  int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
  if (fd < 0) {
    info.error = std::string("open: ") + strerror(errno);
    return info;
  }
  struct stat sb{};
  if (::fstat(fd, &sb) != 0) {
    info.error = std::string("fstat: ") + strerror(errno);
    ::close(fd);
    return info;
  }
  info.file_bytes = (uint64_t)sb.st_size;
  if (info.file_bytes < kFileHeaderBytes) {
    info.error = "berkas lebih pendek dari header";
    ::close(fd);
    return info;
  }
  void* m = ::mmap(nullptr, (size_t)sb.st_size, PROT_READ, MAP_PRIVATE, fd, 0);
  ::close(fd);
  if (m == MAP_FAILED) {
    info.error = std::string("mmap: ") + strerror(errno);
    return info;
  }
  const uint8_t* base = static_cast<const uint8_t*>(m);
  const size_t size = (size_t)sb.st_size;
  FileHeader fh;
  std::memcpy(&fh, base, sizeof fh);
  if (std::memcmp(fh.magic, kFileMagic, 8) != 0 || fh.version != kVersion || fh.rec_size != sizeof(Event)) {
    info.error = "header tidak dikenal (magic, versi, atau ukuran record)";
    ::munmap(m, size);
    return info;
  }
  info.header_ok = true;
  info.hour_us = fh.hour_us;
  info.part = fh.part;

  size_t off = start > kFileHeaderBytes ? start : kFileHeaderBytes;
  while (off + kBlockHeaderBytes <= size) {
    BlockHeader bh;
    std::memcpy(&bh, base + off, sizeof bh);
    if (bh.magic != kBlockMagic) { info.error = "magic blok tidak cocok"; break; }
    if (bh.kind != kKindSymbols && bh.kind != kKindEvents) { info.error = "jenis blok tidak dikenal"; break; }
    const size_t pad = padded(bh.bytes);
    if (off + kBlockHeaderBytes + pad > size) { info.error = "blok terpotong"; break; }
    const uint8_t* payload = base + off + kBlockHeaderBytes;
    if (block_crc(bh, payload) != bh.crc) { info.error = "crc blok tidak cocok"; break; }
    if (bh.kind == kKindSymbols) {
      if (!decode_symbols(payload, bh.bytes, bh.count, info.symbols)) { info.error = "tabel simbol rusak"; break; }
    } else {
      if ((uint64_t)bh.count * sizeof(Event) != bh.bytes) { info.error = "ukuran blok event salah"; break; }
      on_events(static_cast<const FileInfo&>(info), reinterpret_cast<const Event*>(payload), (size_t)bh.count);
      info.events += bh.count;
    }
    ++info.blocks;
    off += kBlockHeaderBytes + pad;
  }
  if (info.error.empty() && off < size) info.error = "sisa byte lebih pendek dari header blok";
  info.valid_bytes = off;
  if (!info.error.empty() && off < size) {
    char tail[48];
    snprintf(tail, sizeof tail, " (%zu byte dibuang)", size - off);
    info.error += tail;
  }
  ::munmap(m, size);
  return info;
}

// ---------------------------------------------------------------------------------------------
// Id simbol yang stabil antar restart: berkas teks "id<TAB>nama". Nama baru mendapat max(id)+1;
// id tidak pernah dipakai ulang.
class SymbolRegistry {
 public:
  explicit SymbolRegistry(std::string path) : path_(std::move(path)) {
    FILE* f = fopen(path_.c_str(), "r");
    if (!f) return;
    char line[512];
    while (fgets(line, sizeof line, f)) {
      char* tab = strchr(line, '\t');
      if (!tab) continue;
      *tab = 0;
      std::string name(tab + 1);
      while (!name.empty() && (name.back() == '\n' || name.back() == '\r')) name.pop_back();
      int32_t id = atoi(line);
      if (name.empty()) continue;
      have_.emplace(name, id);
      if (id >= next_id_) next_id_ = id + 1;
    }
    fclose(f);
  }

  std::vector<int32_t> resolve(const std::vector<std::string>& names) {
    std::vector<int32_t> ids;
    ids.reserve(names.size());
    bool added = false;
    for (const auto& n : names) {
      auto it = have_.find(n);
      if (it == have_.end()) {
        it = have_.emplace(n, next_id_++).first;
        added = true;
      }
      ids.push_back(it->second);
    }
    if (added) save();
    return ids;
  }

 private:
  void save() const {
    const std::string tmp = path_ + ".tmp";
    FILE* f = fopen(tmp.c_str(), "w");
    if (!f) throw std::runtime_error("tidak bisa menulis " + tmp + ": " + strerror(errno));
    std::vector<std::pair<int32_t, const std::string*>> rows;
    rows.reserve(have_.size());
    for (const auto& kv : have_) rows.emplace_back(kv.second, &kv.first);
    std::sort(rows.begin(), rows.end());
    for (const auto& r : rows) fprintf(f, "%d\t%s\n", r.first, r.second->c_str());
    fflush(f);
    ::fsync(fileno(f));
    fclose(f);
    if (::rename(tmp.c_str(), path_.c_str()) != 0)
      throw std::runtime_error("rename " + tmp + ": " + strerror(errno));
    fsync_dir(std::filesystem::path(path_).parent_path().string());
  }

  std::string path_;
  std::unordered_map<std::string, int32_t> have_;
  int32_t next_id_ = 0;
};

// ---------------------------------------------------------------------------------------------
// Penulis. Dipanggil dari satu thread (append). Thread kecil di dalamnya memanggil fdatasync tiap detik
// supaya jalur tulis tidak menunggu disk.
class Writer {
 public:
  Writer(std::string dir, Symbols symbols, int64_t close_grace_us = 10'000'000LL)
      : dir_(std::move(dir)), symbols_(std::move(symbols)), close_grace_us_(close_grace_us) {
    std::filesystem::create_directories(dir_);
    sync_th_ = std::thread([this] { sync_loop(); });
  }
  ~Writer() {
    try { close(); } catch (...) {}
  }
  Writer(const Writer&) = delete;
  Writer& operator=(const Writer&) = delete;

  // Tulis satu batch. Event dipilah menurut jam recv_us-nya; tiap pecahan satu blok. Melempar std::runtime_error
  // bila write gagal (disk penuh, I/O error).
  void append(const Event* e, size_t n) {
    size_t i = 0;
    while (i < n) {
      const int64_t h = effective_hour(e[i].recv_us);
      size_t j = i + 1;
      while (j < n && effective_hour(e[j].recv_us) == h) ++j;
      write_events(file_for(h), e + i, j - i);
      i = j;
    }
    for (size_t k = 0; k < n; ++k)
      if (e[k].recv_us > high_us_) high_us_ = e[k].recv_us;
    close_expired();
  }

  // Tutup semua berkas terbuka (fdatasync lebih dulu). Aman dipanggil lebih dari sekali.
  void close() {
    {
      std::lock_guard<std::mutex> lk(mu_);
      if (stop_) return;
      stop_ = true;
    }
    cv_.notify_all();
    if (sync_th_.joinable()) sync_th_.join();
    std::lock_guard<std::mutex> lk(mu_);
    for (auto& kv : files_) {
      ::fdatasync(kv.second->fd);
      ::close(kv.second->fd);
    }
    files_.clear();
  }

  // Jumlah event yang terlambat melewati batas tutup berkas jamnya dan ditulis ke jam berikutnya.
  uint64_t clamped() const { return clamped_; }

 private:
  struct Open {
    int fd = -1;
    std::atomic<bool> dirty{false};
  };

  int64_t effective_hour(int64_t us) {
    if (us <= 0) us = high_us_ > 0 ? high_us_ : std::chrono::duration_cast<std::chrono::microseconds>(
                                                    std::chrono::system_clock::now().time_since_epoch()).count();
    int64_t h = hour_floor(us);
    if (have_closed_ && h <= closed_upto_) {
      h = closed_upto_ + kHourUs;
      ++clamped_;
    }
    return h;
  }

  static void write_all(int fd, struct iovec* iov, int cnt, const std::string& what) {
    int idx = 0;
    while (idx < cnt) {
      ssize_t r = ::writev(fd, iov + idx, cnt - idx);
      if (r < 0) {
        if (errno == EINTR) continue;
        throw std::runtime_error("tulis " + what + ": " + strerror(errno));
      }
      size_t left = (size_t)r;
      while (idx < cnt && left >= iov[idx].iov_len) left -= iov[idx++].iov_len;
      if (idx < cnt && left > 0) {
        iov[idx].iov_base = static_cast<char*>(iov[idx].iov_base) + left;
        iov[idx].iov_len -= left;
      }
    }
  }

  void write_events(Open& f, const Event* e, size_t n) {
    BlockHeader bh{};
    bh.magic = kBlockMagic;
    bh.kind = kKindEvents;
    bh.count = (uint32_t)n;
    bh.bytes = (uint32_t)(n * sizeof(Event));
    bh.crc = block_crc(bh, e);
    struct iovec iov[2] = {{&bh, sizeof bh}, {const_cast<Event*>(e), (size_t)bh.bytes}};
    write_all(f.fd, iov, 2, "event");
    f.dirty.store(true, std::memory_order_relaxed);
  }

  Open& file_for(int64_t hour_us) {
    auto it = files_.find(hour_us);
    if (it != files_.end()) return *it->second;

    const std::string tag = hour_tag(hour_us);
    uint32_t part = 0;
    for (const auto& f : list_files(dir_))
      if (f.hour_us == hour_us && f.part >= part) part = f.part + 1;
    int fd = -1;
    std::string path;
    for (int attempt = 0; attempt < 8 && fd < 0; ++attempt, ++part) {
      char name[32];
      snprintf(name, sizeof name, "ev-%s-%03u.evl", tag.c_str(), part);
      path = (std::filesystem::path(dir_) / name).string();
      fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_APPEND | O_CLOEXEC, 0644);
      if (fd < 0 && errno != EEXIST) throw std::runtime_error("buat " + path + ": " + strerror(errno));
    }
    if (fd < 0) throw std::runtime_error("tidak dapat membuat berkas bagian untuk jam " + tag);
    --part;  // nomor yang benar-benar dipakai

    FileHeader fh{};
    std::memcpy(fh.magic, kFileMagic, 8);
    fh.version = kVersion;
    fh.rec_size = (uint32_t)sizeof(Event);
    fh.hour_us = hour_us;
    fh.part = part;

    std::vector<uint8_t> sp;
    for (const auto& s : symbols_) {
      const uint16_t len = (uint16_t)std::min<size_t>(s.second.size(), 0xFFFF);
      const size_t at = sp.size();
      sp.resize(at + 6 + len);
      std::memcpy(sp.data() + at, &s.first, 4);
      std::memcpy(sp.data() + at + 4, &len, 2);
      std::memcpy(sp.data() + at + 6, s.second.data(), len);
    }
    BlockHeader bh{};
    bh.magic = kBlockMagic;
    bh.kind = kKindSymbols;
    bh.count = (uint32_t)symbols_.size();
    bh.bytes = (uint32_t)sp.size();
    bh.crc = block_crc(bh, sp.data());
    sp.resize(padded(sp.size()), 0);
    struct iovec iov[3] = {{&fh, sizeof fh}, {&bh, sizeof bh}, {sp.data(), sp.size()}};
    try {
      write_all(fd, iov, sp.empty() ? 2 : 3, "header");
    } catch (...) {
      ::close(fd);
      throw;
    }
    ::fdatasync(fd);
    fsync_dir(dir_);

    auto of = std::make_unique<Open>();
    of->fd = fd;
    std::lock_guard<std::mutex> lk(mu_);
    return *files_.emplace(hour_us, std::move(of)).first->second;
  }

  void close_expired() {
    for (;;) {
      std::unique_ptr<Open> victim;
      int64_t h = 0;
      {
        std::lock_guard<std::mutex> lk(mu_);
        for (auto it = files_.begin(); it != files_.end(); ++it) {
          if (it->first + kHourUs + close_grace_us_ <= high_us_) {
            h = it->first;
            victim = std::move(it->second);
            files_.erase(it);
            break;
          }
        }
        if (!victim) return;
        ::fdatasync(victim->fd);
        ::close(victim->fd);
      }
      if (!have_closed_ || h > closed_upto_) closed_upto_ = h;
      have_closed_ = true;
    }
  }

  void sync_loop() {
    std::unique_lock<std::mutex> lk(mu_);
    while (!stop_) {
      cv_.wait_for(lk, std::chrono::seconds(1), [this] { return stop_; });
      for (auto& kv : files_) {
        if (!kv.second->dirty.exchange(false)) continue;
        if (::fdatasync(kv.second->fd) != 0)
          fprintf(stderr, "WARN fdatasync gagal: %s\n", strerror(errno));
      }
    }
  }

  std::string dir_;
  Symbols symbols_;
  int64_t close_grace_us_;
  std::map<int64_t, std::unique_ptr<Open>> files_;  // struktur diubah hanya di bawah mu_
  int64_t closed_upto_ = 0;
  bool have_closed_ = false;
  int64_t high_us_ = 0;
  uint64_t clamped_ = 0;
  std::mutex mu_;
  std::condition_variable cv_;
  bool stop_ = false;
  std::thread sync_th_;
};

}  // namespace evlog
