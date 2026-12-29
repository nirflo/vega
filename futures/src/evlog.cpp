// evlog: periksa dan baca log event biner (event_log.hpp).
//
//   evlog check BERKAS|DIR...          validasi tiap berkas; keluar 0 bila semuanya bersih, 2 bila ada yang rusak
//   evlog dump BERKAS [--symbol S] [--limit N] [--type T]
//                                      cetak event (satu baris per event); --type: quote, keyframe, conn_up,
//                                      conn_down, dropped
//
// Berkas yang sedang ditulis collector boleh berakhir di tengah blok; check melaporkannya sebagai tidak bersih.
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <string>
#include <unordered_map>
#include <vector>
#include "event_log.hpp"

static const char* type_name(int t) {
  switch (t) {
    case kEvQuote: return "quote";
    case kEvConnUp: return "conn_up";
    case kEvConnDown: return "conn_down";
    case kEvDropped: return "dropped";
    case kEvKeyframe: return "keyframe";
    default: return "?";
  }
}

static int check_one(const std::string& path) {
  auto info = evlog::read_file(path, [](const evlog::FileInfo&, const Event*, size_t) {});
  printf("%s: jam=%s bagian=%u simbol=%zu blok=%llu event=%llu byte=%llu/%llu %s%s\n", path.c_str(),
         info.header_ok ? evlog::hour_tag(info.hour_us).c_str() : "-", info.part, info.symbols.size(),
         (unsigned long long)info.blocks, (unsigned long long)info.events, (unsigned long long)info.valid_bytes,
         (unsigned long long)info.file_bytes, info.clean() ? "bersih" : "TIDAK BERSIH: ", info.error.c_str());
  return info.clean() ? 0 : 2;
}

int main(int argc, char** argv) {
  if (argc < 3) {
    fprintf(stderr, "pakai: evlog check BERKAS|DIR... | evlog dump BERKAS [--symbol S] [--limit N] [--type T]\n");
    return 1;
  }
  const std::string cmd = argv[1];
  if (cmd == "check") {
    int rc = 0;
    for (int i = 2; i < argc; ++i) {
      if (std::filesystem::is_directory(argv[i])) {
        for (const auto& f : evlog::list_files(argv[i])) rc = std::max(rc, check_one(f.path));
      } else {
        rc = std::max(rc, check_one(argv[i]));
      }
    }
    return rc;
  }
  if (cmd == "dump") {
    std::string path = argv[2], symbol, type;
    long long limit = -1;
    for (int i = 3; i < argc; ++i) {
      if (!strcmp(argv[i], "--symbol") && i + 1 < argc) symbol = argv[++i];
      else if (!strcmp(argv[i], "--limit") && i + 1 < argc) limit = atoll(argv[++i]);
      else if (!strcmp(argv[i], "--type") && i + 1 < argc) type = argv[++i];
    }
    long long printed = 0;
    std::unordered_map<int32_t, std::string> names;
    bool built = false;
    auto info = evlog::read_file(path, [&](const evlog::FileInfo& fi, const Event* e, size_t n) {
      if (!built) {
        for (const auto& s : fi.symbols) names[s.first] = s.second;
        built = true;
      }
      for (size_t i = 0; i < n && (limit < 0 || printed < limit); ++i) {
        const int t = ev_type(e[i].flags);
        if (!type.empty() && type != type_name(t)) continue;
        std::string nm = "_conn";
        if (e[i].sym >= 0) {
          auto it = names.find(e[i].sym);
          nm = it != names.end() ? it->second : "_unknown";
        }
        if (!symbol.empty() && nm != symbol) continue;
        printf("%lld %lld %s %s conn=%d bid=%.8g ask=%.8g bidqty=%.8g askqty=%.8g\n", (long long)e[i].recv_us,
               (long long)e[i].ev_us, nm.c_str(), type_name(t), e[i].flags >> 8, (double)e[i].bid_px / 1e8,
               (double)e[i].ask_px / 1e8, (double)e[i].bid_qty / 1e8, (double)e[i].ask_qty / 1e8);
        ++printed;
      }
    });
    if (!info.clean()) fprintf(stderr, "WARN %s: %s\n", path.c_str(), info.error.c_str());
    return info.header_ok ? 0 : 2;
  }
  fprintf(stderr, "perintah tidak dikenal: %s\n", cmd.c_str());
  return 1;
}
