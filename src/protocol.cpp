#include "tickraft/protocol.hpp"
#include <stdexcept>
namespace tickraft {
namespace {
void put16(std::vector<std::uint8_t>& b, std::uint16_t v){ b.push_back(static_cast<std::uint8_t>(v>>8)); b.push_back(static_cast<std::uint8_t>(v)); }
void put32(std::vector<std::uint8_t>& b, std::uint32_t v){for(int n=24;n>=0;n-=8)b.push_back(static_cast<std::uint8_t>(v>>n));}
void put64(std::vector<std::uint8_t>& b, std::uint64_t v){for(int n=56;n>=0;n-=8)b.push_back(static_cast<std::uint8_t>(v>>n));}
std::uint16_t get16(const std::vector<std::uint8_t>& b,std::size_t i){return static_cast<std::uint16_t>((b[i]<<8)|b[i+1]);}
std::uint32_t get32(const std::vector<std::uint8_t>& b,std::size_t i){std::uint32_t v=0;for(int j=0;j<4;++j)v=(v<<8)|b[i+j];return v;}
std::uint64_t get64(const std::vector<std::uint8_t>& b,std::size_t i){std::uint64_t v=0;for(int j=0;j<8;++j)v=(v<<8)|b[i+j];return v;}
}
std::uint32_t crc32(const std::uint8_t* p,std::size_t n){std::uint32_t c=0xffffffffU;for(std::size_t i=0;i<n;++i){c^=p[i];for(int b=0;b<8;++b)c=(c>>1)^(0xedb88320U & (0U-(c&1U)));}return ~c;}
std::vector<std::uint8_t> encode(const Message& m){
 if(m.payload.size()>kMaxPayload)throw std::invalid_argument("payload too large");
 if(m.type<MessageType::Add || m.type>MessageType::Snapshot)throw std::invalid_argument("invalid type");
 if(m.sequence==0)throw std::invalid_argument("sequence must be positive");
 std::vector<std::uint8_t> b; b.reserve(kMinFrameSize+m.payload.size());
 put16(b,kMagic); b.push_back(kVersion); b.push_back(static_cast<std::uint8_t>(m.type));put16(b,static_cast<std::uint16_t>(m.payload.size()));put64(b,m.sequence);
 b.insert(b.end(),m.payload.begin(),m.payload.end());put32(b,crc32(b.data(),b.size()));return b;
}
Message decode(const std::vector<std::uint8_t>& b){
 if(b.size()<kMinFrameSize)throw std::runtime_error("truncated frame");
 if(get16(b,0)!=kMagic || b[2]!=kVersion)throw std::runtime_error("unsupported magic/version");
 if(b[3]<1 || b[3]>4)throw std::runtime_error("invalid type");
 std::size_t size=get16(b,4);if(b.size()!=kMinFrameSize+size)throw std::runtime_error("length mismatch");
 if(get64(b,6)==0)throw std::runtime_error("sequence must be positive");
 if(get32(b,b.size()-4)!=crc32(b.data(),b.size()-4))throw std::runtime_error("CRC mismatch");
 return {static_cast<MessageType>(b[3]),get64(b,6),std::vector<std::uint8_t>(b.begin()+14,b.end()-4)};
}
}
