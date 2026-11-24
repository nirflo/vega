// collector: Feed -> SPSC queue -> writer thread -> SQLite hot (WAL)
// Mendeteksi detik yang terlewat (termasuk downtime saat restart) dan mencatatnya ke tabel gaps.
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <utility>
#include "feed.hpp"
#include "hot_store.hpp"

static constexpr int64_t NS_SEC = 1'000'000'000LL;

static std::atomic<bool> g_stop{false};
static void on_sig(int) { g_stop = true; }

int main(int argc, char** argv) {
  std::string db_path = "hot.db";
  int n_sym = 2500;
  for (int i = 1; i < argc; ++i) {
    if (!strcmp(argv[i], "--db") && i + 1 < argc) db_path = argv[++i];
    else if (!strcmp(argv[i], "--symbols") && i + 1 < argc) n_sym = atoi(argv[++i]);
  }
  std::signal(SIGINT, on_sig);
  std::signal(SIGTERM, on_sig);

  try {
    HotStore store(db_path);
    std::vector<std::string> names;
    for (int i = 0; i < n_sym; ++i) {
      char b[32];
      snprintf(b, sizeof b, "SYM%04dUSDT", i);
      names.emplace_back(b);
    }
    store.register_symbols(names);

    TickQueue q;
    std::unique_ptr<Feed> feed = std::make_unique<SimFeed>(n_sym);
    std::thread feed_th([&] { feed->run(q, g_stop); });

    // Writer: kumpulkan, flush tiap ~1 detik sebagai 1 transaksi.
    std::vector<Tick> batch;
    batch.reserve(n_sym * 2);
    auto last = std::chrono::steady_clock::now();
    uint64_t total = 0;
    // Mulai dari ts terakhir di DB, jadi downtime saat restart juga tercatat sebagai gap.
    int64_t last_ts = store.max_ts();
    Tick t;
    while (!g_stop.load() || !batch.empty()) {
      bool got = false;
      while (q.pop(t)) { batch.push_back(t); got = true; }
      auto now = std::chrono::steady_clock::now();
      bool stopping = g_stop.load();
      if (!batch.empty() && (stopping || now - last >= std::chrono::seconds(1))) {
        // Deteksi detik yang terlewat. Feed mengisi batch urut naik menurut ts.
        std::vector<std::pair<int64_t, int64_t>> gaps;  // [from,to] inklusif
        for (const auto& x : batch) {
          if (x.ts > last_ts) {
            if (last_ts && x.ts - last_ts > NS_SEC)
              gaps.emplace_back(last_ts + NS_SEC, x.ts - NS_SEC);
            last_ts = x.ts;
          }
        }

        auto t0 = std::chrono::steady_clock::now();
        store.insert_batch(batch.data(), batch.size());
        auto ms = std::chrono::duration<double, std::milli>(
                      std::chrono::steady_clock::now() - t0).count();

        // Gap dicatat setelah data berhasil ditulis.
        for (const auto& g : gaps) {
          store.insert_gap(-1, g.first, g.second);
          fprintf(stderr, "GAP %lld..%lld (%lld detik)\n",
                  (long long)(g.first / NS_SEC), (long long)(g.second / NS_SEC),
                  (long long)((g.second - g.first) / NS_SEC + 1));
        }

        total += batch.size();
        fprintf(stderr, "flush %zu rows in %.1f ms (total %llu)\n",
                batch.size(), ms, (unsigned long long)total);
        batch.clear();
        last = now;
      }
      if (!got) std::this_thread::sleep_for(std::chrono::milliseconds(5));
      if (stopping && batch.empty()) break;
    }
    feed_th.join();
  } catch (const std::exception& e) {
    fprintf(stderr, "fatal: %s\n", e.what());
    return 1;
  }
  return 0;
}