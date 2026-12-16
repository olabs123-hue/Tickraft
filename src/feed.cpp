#include "tickraft/feed.hpp"
#include <stdexcept>
#include <random>
namespace tickraft {
FeedHandler::FeedHandler(std::uint64_t start,ReplayRequest r,Delivery d,std::size_t cap):next_(start),replay_(std::move(r)),delivery_(std::move(d)),max_buffer_(cap){if(start==0||cap==0||!replay_||!delivery_)throw std::invalid_argument("invalid feed configuration");}
void FeedHandler::drain(){while(true){auto it=pending_.find(next_);if(it==pending_.end())break;auto m=it->second;pending_.erase(it);delivery_(m);++next_;}}
void FeedHandler::ingest(const Message& m){
 if(m.sequence<next_)return; // duplicate/already delivered
 if(m.sequence==next_){delivery_(m);++next_;drain();return;}
 if(pending_.count(m.sequence))return; // duplicate out of order
 if(pending_.size()>=max_buffer_)throw std::runtime_error("feed reorder buffer full: explicit resync required");
 pending_.emplace(m.sequence,m);
 // Callback may synchronously supply missing frames. Do not retain an iterator across callback.
 replay_(next_,m.sequence-1);
}
std::vector<Message> generate_seeded_feed(std::uint64_t seed,std::size_t count){std::mt19937_64 rng(seed);std::vector<Message> v;v.reserve(count);for(std::size_t i=0;i<count;++i){auto value=rng();std::vector<std::uint8_t> p;for(int j=0;j<8;++j)p.push_back(static_cast<std::uint8_t>(value>>(56-8*j)));v.push_back({MessageType::Add,static_cast<std::uint64_t>(i+1),std::move(p)});}return v;}
}
