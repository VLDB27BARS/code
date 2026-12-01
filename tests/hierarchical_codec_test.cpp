#include "hrkv/hierarchical_codec.hpp"
#include "hrkv/limits.hpp"

#include <algorithm>
#include <atomic>
#include <functional>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <thread>

using namespace hrkv;
namespace {
std::size_t checks{};
void check(bool condition, const char* message) {
    ++checks;
    if (!condition) throw std::runtime_error(message);
}
void rejects(const std::function<void()>& action) {
    bool rejected = false;
    try { action(); } catch (const std::invalid_argument&) { rejected = true; }
    check(rejected, "invalid codec input was accepted or reported incorrectly");
}
std::uint8_t multiply(unsigned a, unsigned b) {
    unsigned result = 0;
    while (b) {
        if (b & 1) result ^= a;
        a <<= 1;
        if (a & 256) a ^= 0x11d;
        b >>= 1;
    }
    return static_cast<std::uint8_t>(result);
}
std::vector<Bytes> data_for(const CodingParameters& p) {
    std::vector<Bytes> result(p.k1 * p.k2, Bytes(p.chunk_bytes));
    for (std::size_t i = 0; i < result.size(); ++i)
        for (std::size_t b = 0; b < result[i].size(); ++b)
            result[i][b] = static_cast<std::uint8_t>((i * 71 + b * 19) ^ (b >> 2));
    return result;
}
std::vector<BlockCoordinate> column_helpers(const CodingParameters& p, BlockCoordinate target) {
    std::vector<BlockCoordinate> result;
    for (std::uint32_t r = 0; r < p.k2 + p.m2; ++r)
        if (r != target.row) result.push_back({r, target.column});
    return result;
}
std::vector<std::vector<BlockCoordinate>> row_helpers(const CodingParameters& p, BlockCoordinate target) {
    std::vector<std::vector<BlockCoordinate>> result;
    for (std::uint32_t omit = 0; omit < p.k1 + p.m1; ++omit) {
        if (omit == target.column) continue;
        std::vector<BlockCoordinate> row;
        for (std::uint32_t c = 0; c < p.k1 + p.m1; ++c)
            if (c != target.column && c != omit) row.push_back({target.row, c});
        result.push_back(row);
    }
    return result;
}
std::vector<HelperSlice> slices(const CodingParameters& p, const std::vector<Bytes>& survivors,
    const std::vector<BlockCoordinate>& positions, std::uint64_t offset, std::uint64_t length) {
    std::vector<HelperSlice> result;
    for (auto c : positions) {
        const auto& bytes = survivors.at(hrkv_block_index(p, c));
        if (offset > bytes.size() || length > bytes.size() - offset)
            throw std::runtime_error("test attempted to read failed helper or invalid interval");
        result.push_back({c, 7, offset, Bytes(bytes.begin() + offset, bytes.begin() + offset + length)});
    }
    return result;
}

void codec_test() {
    JerasureCodec codec;
    CodingParameters p;
    const auto profile = codec.profile(p);
    auto mutated=codec.profile(p); mutated.row_generator[0]^=1;
    check(codec.profile(p).row_generator==profile.row_generator,"caller mutated cached codec profile");
    auto alternate=p; alternate.chunk_bytes+=1;
    check(codec.profile(alternate).digest!=profile.digest,"cached profile ignored changed capacity");
    const std::vector<std::uint8_t> expected_row{
        1,0,0,0, 0,1,0,0, 0,0,1,0, 0,0,0,1, 1,1,1,1, 1,70,143,200};
    check(profile.row_generator == expected_row, "unexpected frozen row generator");
    check(profile.column_generator == std::vector<std::uint8_t>{1,0,0,1,1,1}, "unexpected column generator");
    auto data = data_for(p);
    const auto saved_data = data;
    const auto original = codec.encode(p, data);
    check(data == saved_data, "encoding mutated caller inputs");
    check(original.size() == 18, "incorrect hierarchical grid length");
    const unsigned coeff[2][4]{{1,1,1,1}, {1,70,143,200}};
    for (std::uint32_t r = 0; r < 2; ++r) {
        for (std::uint32_t c = 0; c < 4; ++c)
            check(original[r * 6 + c] == data[r * 4 + c], "data-only/full-grid coordinate conversion differs");
        for (std::uint32_t c = 0; c < 2; ++c)
            for (std::size_t b = 0; b < p.chunk_bytes; ++b) {
                std::uint8_t truth = 0;
                for (std::uint32_t d = 0; d < 4; ++d) truth ^= multiply(coeff[c][d], data[r * 4 + d][b]);
                check(original[r * 6 + 4 + c][b] == truth, "row parity differs from independent GF reference");
            }
    }
    for (std::uint32_t c = 0; c < 6; ++c)
        for (std::size_t b = 0; b < p.chunk_bytes; ++b)
            check(original[12 + c][b] == (original[c][b] ^ original[6 + c][b]), "column/cross parity differs");

    const std::pair<std::uint64_t, std::uint64_t> ranges[]{{0,5120}, {0,64}, {512,256},
        {7,13}, {31,65}, {5119,1}, {1003,301}};
    for (std::uint32_t r = 0; r < 3; ++r) {
        for (std::uint32_t c = 0; c < 6; ++c) {
            const BlockCoordinate target{r,c};
            auto survivors = original;
            survivors[hrkv_block_index(p, target)].clear();
            const auto rows = row_helpers(p, target);
            const auto columns = column_helpers(p, target);
            for (const auto& range : ranges) {
                const auto expected = Bytes(original[r * 6 + c].begin() + range.first,
                    original[r * 6 + c].begin() + range.first + range.second);
                for (auto helpers : rows) {
                    std::reverse(helpers.begin(), helpers.end());
                    auto inputs = slices(p, survivors, helpers, range.first, range.second);
                    const auto saved_inputs = inputs.front().value;
                    check(codec.decode_interval(p, 7, RepairAxis::Row, target,
                        range.first, range.second, inputs) == expected, "row interval recovery differs");
                    check(inputs.front().value == saved_inputs, "decoding mutated helper input");
                }
                check(codec.decode_interval(p, 7, RepairAxis::Column, target, range.first, range.second,
                    slices(p, survivors, columns, range.first, range.second)) == expected, "column interval recovery differs");
            }
            Bytes rebuilt;
            std::uint64_t offset = 0;
            unsigned part = 0;
            while (offset < p.chunk_bytes) {
                const auto length = std::min<std::uint64_t>(137, p.chunk_bytes - offset);
                const auto chosen = part++ % 2 ? RepairAxis::Column : RepairAxis::Row;
                const auto& helpers = chosen == RepairAxis::Row ? rows.front() : columns;
                const auto value = codec.decode_interval(p, 7, chosen, target, offset, length,
                    slices(p, survivors, helpers, offset, length));
                rebuilt.insert(rebuilt.end(), value.begin(), value.end());
                offset += length;
            }
            check(rebuilt == original[r * 6 + c], "mixed interval assembly differs from full decode");
        }
    }
    for (auto length : {1U, 63U, 65U, 257U, 5119U}) {
        auto small = p; small.chunk_bytes = length;
        const auto encoded = codec.encode(small, data_for(small));
        auto survivors = encoded; survivors.front().clear();
        check(codec.decode_interval(small, 7, RepairAxis::Column, {0,0}, 0, length,
            slices(small, survivors, column_helpers(small, {0,0}), 0, length)) == encoded.front(),
            "short/unaligned logical block length differs");
    }
}

void coefficient_test() {
    Bytes values(256);
    for (unsigned i = 0; i < 256; ++i) values[i] = static_cast<std::uint8_t>(i);
    for (unsigned c = 0; c < 256; ++c) {
        const auto result = hrkv_weighted_sum({static_cast<std::uint8_t>(c)}, {values});
        for (unsigned i = 0; i < 256; ++i)
            check(result[i] == multiply(c, i), "GF primitive differs over complete multiplication table");
    }
    check(hrkv_weighted_sum({1,1}, {values,values}) == Bytes(256,0), "XOR cancellation differs");
}

void invalid_test() {
    JerasureCodec codec;
    CodingParameters p;
    const auto data = data_for(p);
    const auto stripe = codec.encode(p, data);
    const auto positions = column_helpers(p, {0,0});
    const auto helpers = slices(p, stripe, positions, 7, 13);
    rejects([&] { codec.encode(p, {}); });
    auto unequal = data; unequal.back().pop_back();
    rejects([&] { codec.encode(p, unequal); });
    unequal = data; unequal.front().clear();
    rejects([&] { codec.encode(p, unequal); });
    for (unsigned field = 0; field < 4; ++field) {
        auto bad = p;
        std::uint32_t* values[] = {&bad.k1, &bad.m1, &bad.k2, &bad.m2};
        *values[field] = 0;
        rejects([&] { codec.profile(bad); });
        *values[field] = std::numeric_limits<std::uint32_t>::max();
        rejects([&] { codec.profile(bad); });
    }
    auto bad = p; bad.k1 = 255; bad.m1 = 2;
    rejects([&] { codec.profile(bad); });
    bad = p; bad.k1 = bad.k2 = 64; bad.m1 = bad.m2 = 1;
    rejects([&] { codec.profile(bad); });
    for (auto capacity : {std::uint64_t(0), max_chunk_bytes+1, std::numeric_limits<std::uint64_t>::max()}) {
        bad = p; bad.chunk_bytes = capacity;
        rejects([&] { codec.profile(bad); });
    }
    rejects([&] { codec.plan_decode(p, 0, RepairAxis::Column, {0,0}, 7, 13, positions); });
    rejects([&] { codec.plan_decode(p, 7, static_cast<RepairAxis>(99), {0,0}, 7, 13, positions); });
    for (const auto& range : {std::make_pair(7ULL,0ULL), std::make_pair(5119ULL,2ULL),
                            std::make_pair(5121ULL,1ULL), std::make_pair(~0ULL,2ULL)})
        rejects([&] { codec.plan_decode(p, 7, RepairAxis::Column, {0,0}, range.first, range.second, positions); });
    rejects([&] { hrkv_block_index(p, {3,0}); });
    rejects([&] { hrkv_block_role(p, {0,6}); });
    auto wrong = helpers; wrong.pop_back();
    rejects([&] { codec.decode_interval(p,7,RepairAxis::Column,{0,0},7,13,wrong); });
    wrong = helpers; wrong.push_back(helpers.front());
    rejects([&] { codec.decode_interval(p,7,RepairAxis::Column,{0,0},7,13,wrong); });
    for (unsigned variant = 0; variant < 8; ++variant) {
        wrong = helpers;
        if (variant == 0) wrong[1] = wrong[0];
        if (variant == 1) wrong[0].coordinate = {0,0};
        if (variant == 2) wrong[0].coordinate = {1,1};
        if (variant == 3) wrong[0].coordinate = {3,0};
        if (variant == 4) wrong[0].stripe_generation = 6;
        if (variant == 5) wrong[0].stripe_generation = 0;
        if (variant == 6) wrong[0].offset_bytes = 8;
        if (variant == 7) wrong[0].value.pop_back();
        rejects([&] { codec.decode_interval(p,7,RepairAxis::Column,{0,0},7,13,wrong); });
    }
    rejects([] { hrkv_weighted_sum({}, {}); });
    rejects([] { hrkv_weighted_sum({1}, {}); });
    rejects([] { hrkv_weighted_sum({1}, {Bytes{}}); });
    rejects([] { hrkv_weighted_sum({1,1}, {Bytes{1}, Bytes{1,2}}); });
    rejects([] { hrkv_weighted_sum({1}, {Bytes(max_chunk_bytes+1)}); });
    rejects([] { hrkv_weighted_sum(std::vector<std::uint8_t>(257,1), std::vector<Bytes>(257, Bytes{1})); });
}

void concurrency_test() {
    std::atomic<bool> okay{true};
    std::vector<std::thread> threads;
    for (unsigned i = 0; i < 4; ++i) threads.emplace_back([&] {
        try {
            JerasureCodec codec;
            CodingParameters p;
            const auto data = data_for(p);
            for (unsigned iteration = 0; iteration < 8; ++iteration) {
                auto stripe = codec.encode(p, data);
                stripe.front().clear();
                const auto recovered = codec.decode_interval(p,7,RepairAxis::Column,{0,0},0,5120,
                    slices(p,stripe,column_helpers(p,{0,0}),0,5120));
                if (recovered != data.front()) okay = false;
            }
        } catch (...) { okay = false; }
    });
    for (auto& thread : threads) thread.join();
    check(okay, "simultaneous standalone codec calls differ");
}

void large_block_test() {
    JerasureCodec codec; CodingParameters p; p.chunk_bytes=max_chunk_bytes;
    const auto data=data_for(p); const auto stripe=codec.encode(p,data);
    check(stripe.size()==18,"large basic hierarchical grid");
    const std::vector<BlockCoordinate> row{{0,1},{0,2},{0,3},{0,5}},column{{1,0},{2,0}};
    check(codec.decode_interval(p,7,RepairAxis::Row,{0,0},0,p.chunk_bytes,
        slices(p,stripe,row,0,p.chunk_bytes))==data.front(),"10 MiB weighted row recovery");
    check(codec.decode_interval(p,7,RepairAxis::Column,{0,0},0,p.chunk_bytes,
        slices(p,stripe,column,0,p.chunk_bytes))==data.front(),"10 MiB column recovery");
    const auto tail=p.chunk_bytes-13;
    check(codec.decode_interval(p,7,RepairAxis::Row,{0,0},tail,13,slices(p,stripe,row,tail,13))
        ==Bytes(data.front().begin()+tail,data.front().end()),"10 MiB tail interval");
    auto excessive=p; excessive.k1=32; excessive.k2=32; excessive.m1=excessive.m2=1;
    rejects([&] { codec.profile(excessive); });
}
}  // namespace

int main() {
    try {
        codec_test(); coefficient_test(); invalid_test(); concurrency_test(); large_block_test();
        std::cout << "PASS: " << checks << " checks; 18 targets, 90 row/18 column combinations, "
            << "7 intervals each, GF8 multiplication table, invalid inputs and concurrent callers\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "FAIL: " << error.what() << '\n';
        return 1;
    }
}
