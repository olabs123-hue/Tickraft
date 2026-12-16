#pragma once
#include "tickraft/protocol.hpp"
#include <cstdint>
#include <functional>
#include <map>
#include <vector>
namespace tickraft {
class FeedHandler {
public:
 using ReplayRequest = std::function<void(std::uint64_t,std::uint64_t)>;
 using Delivery = std::function<void(const Message&)>;
 FeedHandler(std::uint64_t initial_sequence,ReplayRequest replay,Delivery delivered,std::size_t max_buffer=1024);
 void ingest(const Message& m);
 std::uint64_t next_sequence() const {return next_;}
 std::size_t buffered() const {return pending_.size();}
private:
 void drain();
 std::uint64_t next_;
 ReplayRequest replay_; Delivery delivery_;
 std::size_t max_buffer_;
 std::map<std::uint64_t,Message> pending_;
};
std::vector<Message> generate_seeded_feed(std::uint64_t seed,std::size_t count);
}
