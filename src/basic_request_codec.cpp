#include "hrkv/hash.hpp"
#include "hrkv/hierarchical_codec.hpp"

extern "C" {
#include <jerasure.h>
}

#include <cerrno>
#include <algorithm>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>
#include <unistd.h>

using hrkv::Bytes;

namespace {

bool read_exact(std::uint8_t* data, std::size_t size) {
    std::size_t position = 0;
    while (position < size) {
        const auto count = ::read(STDIN_FILENO, data + position, size - position);
        if (count > 0) {
            position += static_cast<std::size_t>(count);
        } else if (count == 0) {
            if (position == 0) return false;
            throw std::runtime_error("truncated coding request");
        } else if (errno != EINTR) {
            throw std::runtime_error("codec input failed");
        }
    }
    return true;
}

void write_exact(const Bytes& data) {
    std::size_t position = 0;
    while (position < data.size()) {
        const auto count = ::write(STDOUT_FILENO, data.data() + position,
                                  data.size() - position);
        if (count > 0) {
            position += static_cast<std::size_t>(count);
        } else if (count < 0 && errno == EINTR) {
            continue;
        } else {
            throw std::runtime_error("codec output failed");
        }
    }
}

std::vector<Bytes> encode_ec(const std::vector<Bytes>& data,
                            const hrkv::CodecProfile& profile) {
    const auto size = data.front().size();
    using Buffer = std::unique_ptr<char, decltype(&std::free)>;
    std::vector<Buffer> buffers;
    std::vector<char*> pointers;
    for (std::size_t index = 0; index < 6; ++index) {
        buffers.emplace_back(static_cast<char*>(std::aligned_alloc(64, size)),
                             &std::free);
        if (!buffers.back()) throw std::bad_alloc();
        pointers.push_back(buffers.back().get());
        if (index < 4) {
            std::copy(data[index].begin(), data[index].end(), pointers.back());
        }
    }
    std::vector<int> matrix(profile.row_generator.begin() + 16,
                            profile.row_generator.end());
    jerasure_matrix_encode(4, 2, 8, matrix.data(), pointers.data(),
                           pointers.data() + 4, static_cast<int>(size));
    std::vector<Bytes> parity;
    for (std::size_t index = 4; index < 6; ++index) {
        const auto* begin = reinterpret_cast<const std::uint8_t*>(pointers[index]);
        parity.emplace_back(begin, begin + size);
    }
    return parity;
}

}  // namespace

int main(int argc, char** argv) {
    try {
        if (argc != 3 && argc != 4) {
            throw std::invalid_argument("usage: hrkv-basic-codec EC|HRKV BLOCK_BYTES");
        }
        const std::string mode(argv[1]);
        const auto size = std::stoull(argv[2]);
        if ((mode != "EC" && mode != "HRKV") || size == 0 ||
            size > 10ULL * 1024 * 1024 || size % 64 != 0) {
            throw std::invalid_argument("invalid mode or block size");
        }
        const auto m2 = argc == 4 ? std::stoul(argv[3]) : 1;
        if (m2 != 1 && m2 != 2) throw std::invalid_argument("invalid m2");
        hrkv::CodingParameters parameters{4, 2, 2, static_cast<std::uint32_t>(m2), size};
        parameters.layout = hrkv::CodingLayout::HierarchicalDataOnly;
        hrkv::JerasureCodec codec;
        const auto profile = codec.profile(parameters);
        const auto identity = hrkv::sha256(
            "basic-request-codec-v1:" + mode + ":" +
            hrkv::hex_encode(profile.digest));
        write_exact(Bytes(identity.begin(), identity.end()));
        const std::size_t data_count = mode == "EC" ? 4 : 8;
        for (;;) {
            std::vector<Bytes> data(data_count, Bytes(size));
            if (!read_exact(data.front().data(), size)) break;
            for (std::size_t index = 1; index < data.size(); ++index) {
                if (!read_exact(data[index].data(), size)) {
                    throw std::runtime_error("incomplete coding group");
                }
            }
            if (mode == "EC") {
                for (const auto& parity : encode_ec(data, profile)) write_exact(parity);
            } else {
                const auto blocks = codec.encode(parameters, data);
                if (blocks.size() != 12 + 4 * m2) throw std::runtime_error("invalid HRKV layout");
                for (std::uint32_t row = 0; row < parameters.k2 + parameters.m2; ++row) {
                    for (std::uint32_t column = 0;
                         column < parameters.columns_in_row(row); ++column) {
                        if (row >= 2 || column >= 4) {
                            write_exact(blocks[hrkv::hrkv_block_index(
                                parameters, {row, column})]);
                        }
                    }
                }
            }
        }
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
