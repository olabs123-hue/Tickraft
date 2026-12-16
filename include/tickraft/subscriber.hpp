#pragma once
#include "tickraft/idempotency.hpp"
#include <cstddef>
#include <cstdint>
#include <deque>
#include <stdexcept>
#include <string>
#include <vector>

namespace tickraft {

// Prototype subscriber projection: only committed Raft records are exposed.
// Log indexes are monotonically increasing cursors, not contiguous market-feed
// sequence numbers; internal current-term barriers are intentionally skipped.
struct SubscriberDelta {
 std::uint64_t log_index=0;
 std::uint64_t term=0;
 std::string payload;
 bool operator==(const SubscriberDelta& o)const{
  return log_index==o.log_index&&term==o.term&&payload==o.payload;
 }
};
struct SubscriberSnapshot {
 std::uint64_t committed_through=0;
 std::vector<SubscriberDelta> records;
};

inline bool subscriber_record(const RpcEntry& entry, std::uint64_t index,
                              SubscriberDelta& out){
 if(entry.data==internal_term_barrier())return false;
 std::string id,payload;
 if(decode_identified_entry(entry.data,id,payload))
  out={index,entry.term,std::move(payload)};
 else
  out={index,entry.term,entry.data};
 return true;
}

inline SubscriberSnapshot committed_snapshot(const std::vector<RpcEntry>& entries,
                                             std::uint64_t committed,
                                             std::size_t max_records=100000){
 if(committed>entries.size())throw std::out_of_range("subscriber commit beyond log");
 if(max_records==0)throw std::invalid_argument("zero subscriber snapshot capacity");
 SubscriberSnapshot snapshot;
 snapshot.committed_through=committed;
 for(std::uint64_t index=1;index<=committed;++index){
  SubscriberDelta delta;
  if(!subscriber_record(entries[static_cast<std::size_t>(index-1)],index,delta))
   continue;
  if(snapshot.records.size()>=max_records)
   throw std::length_error("snapshot too large: explicit paged resync required");
  snapshot.records.push_back(std::move(delta));
 }
 return snapshot;
}

// One subscriber's bounded delta queue. A slow consumer is never allowed to
// silently skip updates: once capacity is exceeded it must request a snapshot.
class SubscriberQueue {
public:
 explicit SubscriberQueue(std::uint64_t snapshot_cursor,std::size_t capacity=64)
  :cursor_(snapshot_cursor),capacity_(capacity){
  if(capacity_==0)throw std::invalid_argument("zero subscriber queue capacity");
 }
 std::uint64_t cursor()const{return cursor_;}
 bool resync_required()const{return resync_;}
 std::size_t queued()const{return pending_.size();}
 void advance(const std::vector<RpcEntry>& entries,std::uint64_t committed){
  if(committed>entries.size())throw std::out_of_range("subscriber commit beyond log");
  if(committed<cursor_)throw std::logic_error("committed index regressed");
  if(resync_)return;
  for(std::uint64_t index=cursor_+1;index<=committed;++index){
   SubscriberDelta delta;
   if(!subscriber_record(entries[static_cast<std::size_t>(index-1)],index,delta))
    continue;
   if(pending_.size()==capacity_){
    pending_.clear();
    resync_=true;
    return;
   }
   pending_.push_back(std::move(delta));
  }
  cursor_=committed;
 }
 bool pop(SubscriberDelta& out){
  if(resync_||pending_.empty())return false;
  out=std::move(pending_.front());
  pending_.pop_front();
  return true;
 }
 void reset_from_snapshot(std::uint64_t committed){
  pending_.clear();
  cursor_=committed;
  resync_=false;
 }
private:
 std::uint64_t cursor_;
 std::size_t capacity_;
 bool resync_=false;
 std::deque<SubscriberDelta> pending_;
};
}
