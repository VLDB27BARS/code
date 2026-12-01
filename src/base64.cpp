#include "hrkv/base64.hpp"
#include "hrkv/config.hpp"
namespace hrkv {
namespace {
constexpr char alphabet[]="ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
int digit(unsigned char c) {
    if (c>='A' && c<='Z') return c-'A';
    if (c>='a' && c<='z') return c-'a'+26;
    if (c>='0' && c<='9') return c-'0'+52;
    if (c=='+') return 62;
    if (c=='/') return 63;
    throw ConfigError("Invalid Base64");
}
}
std::string base64_encode(const Bytes& bytes) {
    std::string out; out.reserve((bytes.size()+2)/3*4);
    for (std::size_t i=0;i<bytes.size();i+=3) {
        unsigned a=bytes[i],b=i+1<bytes.size()?bytes[i+1]:0,c=i+2<bytes.size()?bytes[i+2]:0;
        out+=alphabet[a>>2]; out+=alphabet[((a&3)<<4)|(b>>4)];
        out+=i+1<bytes.size()?alphabet[((b&15)<<2)|(c>>6)]:'=';
        out+=i+2<bytes.size()?alphabet[c&63]:'=';
    }
    return out;
}
Bytes base64_decode(std::string_view text) {
    if (text.size()%4) throw ConfigError("Unpadded Base64");
    Bytes out; out.reserve(text.size()/4*3);
    for (std::size_t i=0;i<text.size();i+=4) {
        unsigned a=digit(text[i]),b=digit(text[i+1]);
        bool pad2=text[i+2]=='=',pad3=text[i+3]=='=';
        if ((pad2 || pad3) && i+4!=text.size()) throw ConfigError("Interior Base64 padding");
        if (pad2 && (!pad3 || (b&15))) throw ConfigError("Noncanonical Base64");
        unsigned c=pad2?0:digit(text[i+2]),d=pad3?0:digit(text[i+3]);
        if (!pad2 && pad3 && (c&3)) throw ConfigError("Noncanonical Base64");
        out.push_back((a<<2)|(b>>4));
        if (!pad2) out.push_back((b<<4)|(c>>2));
        if (!pad3) out.push_back((c<<6)|d);
    }
    return out;
}
}
