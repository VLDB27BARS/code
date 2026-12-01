#pragma once
#include <cstddef>
#include <cstdint>

namespace hrkv {
// Block capacity and object size are separate limits. Existing small-object
// layouts and codec profile hashes retain their configured lengths.
inline constexpr std::uint64_t max_chunk_bytes = 10ULL * 1024 * 1024;
inline constexpr std::uint64_t max_codec_grid_bytes = 1024ULL * 1024 * 1024;
inline constexpr std::size_t max_chunk_members = 262144;
inline constexpr std::size_t max_pipeline_packets = 262144;
inline constexpr std::size_t max_worker_frame_bytes = 256ULL * 1024 * 1024;
inline constexpr std::size_t max_codec_json_bytes = 256ULL * 1024 * 1024;
inline constexpr std::size_t diagnostic_items_per_operation = 128;
inline constexpr std::uint32_t max_repair_budget_ms = 30U * 60 * 1000;
}
