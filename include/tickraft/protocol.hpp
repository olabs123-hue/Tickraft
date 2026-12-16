#pragma once
#include <cstdint>
#include <vector>
#include <string>

namespace tickraft {
constexpr std::uint16_t kMagic = 0x544b;
constexpr std::uint8_t kVersion = 1;
constexpr std::size_t kHeaderSize = 14;
constexpr std::size_t kMinFrameSize = 18;
constexpr std::size_t kMaxPayload = 65535;

enum class MessageType : std::uint8_t { Add = 1, Cancel = 2, Trade = 3, Snapshot = 4 };
struct Message {
    MessageType type;
    std::uint64_t sequence;
    std::vector<std::uint8_t> payload;
    bool operator==(const Message& rhs) const {return type==rhs.type && sequence==rhs.sequence && payload==rhs.payload;}
};
std::uint32_t crc32(const std::uint8_t* bytes, std::size_t n);
std::vector<std::uint8_t> encode(const Message& msg);
Message decode(const std::vector<std::uint8_t>& frame);
}
