#pragma once
// Membagi simbol (urut alfabet) menjadi shard berurutan, tiap shard ≈ target_rows baris.
// Dipakai exporter supaya sort per file kecil (puncak memori ≈ ukuran satu shard, bukan satu jam penuh).
#include <cstdint>
#include <string>
#include <utility>
#include <vector>

struct Shard {
  std::string lo, hi;  // rentang nama simbol, inklusif
  int64_t rows = 0;
};

// `per_symbol` harus urut menurut nama. Satu simbol tidak pernah dipecah; shard baru dimulai bila
// menambah simbol berikutnya melewati target (kecuali shard itu masih kosong).
inline std::vector<Shard> plan_shards(const std::vector<std::pair<std::string, int64_t>>& per_symbol,
                                      int64_t target_rows) {
  std::vector<Shard> out;
  if (target_rows < 1) target_rows = 1;
  for (const auto& [name, c] : per_symbol) {
    if (out.empty() || (out.back().rows > 0 && out.back().rows + c > target_rows)) {
      Shard s;
      s.lo = name;
      out.push_back(std::move(s));
    }
    out.back().hi = name;
    out.back().rows += c;
  }
  return out;
}