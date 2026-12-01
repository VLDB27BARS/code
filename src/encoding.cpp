#include "hrkv/encoding.hpp"
#include "hrkv/hash.hpp"
#include <algorithm>
#include <stdexcept>
namespace hrkv {
namespace {
void append(Bytes& b,std::uint64_t v,int width) { for(int i=width-1;i>=0;--i) b.push_back(static_cast<std::uint8_t>(v>>(i*8))); }
Id128 short_digest(const Bytes& b) { auto sha=sha256(b); Id128 id{}; std::copy_n(sha.begin(),16,id.begin()); return id; }
}
Id128 encoding_stripe_id(const Id128& dataset,std::uint64_t sequence) {
    if (!sequence) throw std::invalid_argument("stripe sequence must be positive");
    const char domain[]="hrkv1:stripe\0"; Bytes b(domain,domain+sizeof(domain)-1);
    b.insert(b.end(),dataset.begin(),dataset.end()); append(b,sequence,8); return short_digest(b);
}
Id128 encoding_parity_id(const Id128& dataset,const Id128& stripe,BlockCoordinate c) {
    const char domain[]="hrkv1:parity\0"; Bytes b(domain,domain+sizeof(domain)-1);
    b.insert(b.end(),dataset.begin(),dataset.end()); b.insert(b.end(),stripe.begin(),stripe.end());
    append(b,c.row,4); append(b,c.column,4); return short_digest(b);
}
std::string parity_item_key(const Id128& dataset,const Id128& stripe,BlockCoordinate c) {
    return "hrkv1:p:"+hex_encode(dataset)+":"+hex_encode(stripe)+":g1:r"+std::to_string(c.row)+":c"+std::to_string(c.column);
}
}
