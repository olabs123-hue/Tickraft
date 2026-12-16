#include "tickraft/raft_rpc.hpp"
#include "tickraft/transport.hpp"
#include <stdexcept>
#include <type_traits>
namespace tickraft {
namespace {
constexpr unsigned char kVersion=1;
constexpr std::size_t kMaxEntries=4096,kMaxEntryLength=65535;
void put8(std::string& out,unsigned char n){out.push_back(static_cast<char>(n));}
void put32(std::string& out,std::uint32_t n){for(int k=24;k>=0;k-=8)put8(out,static_cast<unsigned char>(n>>k));}
void put64(std::string& out,std::uint64_t n){for(int k=56;k>=0;k-=8)put8(out,static_cast<unsigned char>(n>>k));}
class Reader {
public:
 explicit Reader(const std::string& s):s_(s){}
 unsigned char u8(){require(1);return static_cast<unsigned char>(s_[p_++]);}
 std::uint32_t u32(){std::uint32_t v=0;for(int i=0;i<4;++i)v=(v<<8)|u8();return v;}
 std::uint64_t u64(){std::uint64_t v=0;for(int i=0;i<8;++i)v=(v<<8)|u8();return v;}
 std::string bytes(std::size_t n){require(n);std::string out=s_.substr(p_,n);p_+=n;return out;}
 void finish()const{if(p_!=s_.size())throw std::runtime_error("trailing raft RPC bytes");}
private:
 void require(std::size_t n)const{if(n>s_.size()-p_)throw std::runtime_error("truncated raft RPC");}
 const std::string& s_;std::size_t p_=0;
};
}
std::string encode_raft_rpc(const WireRaftRpc& msg){
 std::string out;out.reserve(128);out.append("TRPC",4);put8(out,kVersion);
 std::visit([&out](const auto& m){
  using T=std::decay_t<decltype(m)>;
  if constexpr(std::is_same_v<T,VoteRequest>){put8(out,1);put64(out,m.term);put64(out,m.candidate_id);put64(out,m.last_log_index);put64(out,m.last_log_term);}
  else if constexpr(std::is_same_v<T,VoteResponse>){put8(out,2);put64(out,m.term);put8(out,m.granted?1:0);}
  else if constexpr(std::is_same_v<T,AppendRequest>){
   if(m.entries.size()>kMaxEntries)throw std::length_error("too many Raft entries");
   put8(out,3);put64(out,m.term);put64(out,m.leader_id);put64(out,m.prev_log_index);put64(out,m.prev_log_term);put64(out,m.leader_commit);
   put32(out,static_cast<std::uint32_t>(m.entries.size()));
   for(const auto& entry:m.entries){
    if(entry.data.size()>kMaxEntryLength)throw std::length_error("Raft entry too large");
    if(out.size()>kMaxTcpFrame-12-entry.data.size())throw std::length_error("Raft RPC exceeds TCP frame cap");
    put64(out,entry.term);put32(out,static_cast<std::uint32_t>(entry.data.size()));out+=entry.data;
   }
  }else if constexpr(std::is_same_v<T,AppendResponse>){put8(out,4);put64(out,m.term);put64(out,m.match_index);put8(out,m.success?1:0);}
  else if constexpr(std::is_same_v<T,ClientSubmit>){
   if(m.data.size()>kMaxEntryLength)throw std::length_error("client entry too large");
   put8(out,5);put32(out,static_cast<std::uint32_t>(m.data.size()));out+=m.data;
  }else if constexpr(std::is_same_v<T,ClientResult>){
   put8(out,6);put64(out,m.term);put64(out,m.commit_index);put8(out,m.committed?1:0);
  }else if constexpr(std::is_same_v<T,StatusRequest>){put8(out,7);}
  else if constexpr(std::is_same_v<T,IdentifiedSubmit>){
   if(m.request_id.empty()||m.request_id.size()>128||m.data.size()>kMaxEntryLength)
    throw std::length_error("invalid identified submission sizes");
   put8(out,9);put32(out,static_cast<std::uint32_t>(m.request_id.size()));
   out+=m.request_id;put32(out,static_cast<std::uint32_t>(m.data.size()));out+=m.data;
  }else if constexpr(std::is_same_v<T,SubscriberReadRequest>){
   if(m.max_records==0||m.max_records>32)throw std::invalid_argument("invalid subscriber page limit");
   put8(out,10);put64(out,m.after_index);put32(out,m.max_records);
  }else if constexpr(std::is_same_v<T,SubscriberReadResponse>){
   if(m.records.size()>32||m.next_index>m.committed_through)
    throw std::length_error("invalid subscriber response");
   put8(out,11);put64(out,m.committed_through);put64(out,m.next_index);
   put8(out,m.resync_required?1:0);
   put32(out,static_cast<std::uint32_t>(m.records.size()));
   for(const auto& record:m.records){
    if(record.payload.size()>kMaxEntryLength||out.size()+20+record.payload.size()>kMaxTcpFrame)
     throw std::length_error("subscriber page exceeds frame limit");
    put64(out,record.index);put64(out,record.term);
    put32(out,static_cast<std::uint32_t>(record.payload.size()));
    out+=record.payload;
   }
  }else if constexpr(std::is_same_v<T,StatusResponse>){
   if(m.last_committed_data.size()>kMaxEntryLength)throw std::length_error("status entry too large");
   put8(out,8);put64(out,m.term);put64(out,m.commit_index);put64(out,m.entry_count);
   put64(out,m.last_committed_term);put8(out,m.leader?1:0);
   put32(out,static_cast<std::uint32_t>(m.last_committed_data.size()));out+=m.last_committed_data;
  }
 },msg);
 if(out.size()>kMaxTcpFrame)throw std::length_error("Raft RPC exceeds TCP frame cap");
 return out;
}
WireRaftRpc decode_raft_rpc(const std::string& bytes){
 if(bytes.size()>kMaxTcpFrame)throw std::length_error("Raft RPC exceeds TCP frame cap");
 Reader r(bytes);if(r.bytes(4)!="TRPC")throw std::runtime_error("invalid Raft RPC magic");
 if(r.u8()!=kVersion)throw std::runtime_error("unsupported Raft RPC version");
 const auto kind=r.u8();
 switch(kind){
 case 1:{VoteRequest v;v.term=r.u64();v.candidate_id=r.u64();v.last_log_index=r.u64();v.last_log_term=r.u64();r.finish();return v;}
 case 2:{VoteResponse v;v.term=r.u64();auto b=r.u8();if(b>1)throw std::runtime_error("invalid vote boolean");v.granted=b!=0;r.finish();return v;}
 case 3:{AppendRequest v;v.term=r.u64();v.leader_id=r.u64();v.prev_log_index=r.u64();v.prev_log_term=r.u64();v.leader_commit=r.u64();
  auto count=r.u32();if(count>kMaxEntries)throw std::runtime_error("too many Raft entries");
  for(std::uint32_t i=0;i<count;++i){auto term=r.u64();auto len=r.u32();if(len>kMaxEntryLength)throw std::runtime_error("Raft entry too large");v.entries.push_back({term,r.bytes(len)});}
  r.finish();return v;}
 case 4:{AppendResponse v;v.term=r.u64();v.match_index=r.u64();auto b=r.u8();if(b>1)throw std::runtime_error("invalid append boolean");v.success=b!=0;r.finish();return v;}
 case 5:{ClientSubmit v;auto len=r.u32();if(len>kMaxEntryLength)throw std::runtime_error("client entry too large");v.data=r.bytes(len);r.finish();return v;}
 case 6:{ClientResult v;v.term=r.u64();v.commit_index=r.u64();auto b=r.u8();if(b>1)throw std::runtime_error("invalid result bool");v.committed=b!=0;r.finish();return v;}
 case 7:{r.finish();return StatusRequest{};}
 case 8:{StatusResponse v;v.term=r.u64();v.commit_index=r.u64();v.entry_count=r.u64();v.last_committed_term=r.u64();
  auto b=r.u8();if(b>1)throw std::runtime_error("invalid leader bool");v.leader=b!=0;
  auto len=r.u32();if(len>kMaxEntryLength)throw std::runtime_error("status entry too large");v.last_committed_data=r.bytes(len);
  if(v.commit_index>v.entry_count)throw std::runtime_error("invalid status indexes");
  r.finish();return v;}
 case 9:{IdentifiedSubmit v;auto id_len=r.u32();if(id_len==0||id_len>128)throw std::runtime_error("invalid request ID size");
  v.request_id=r.bytes(id_len);auto len=r.u32();if(len>kMaxEntryLength)throw std::runtime_error("client entry too large");
  v.data=r.bytes(len);r.finish();return v;}
 case 10:{SubscriberReadRequest v;v.after_index=r.u64();v.max_records=r.u32();
  if(v.max_records==0||v.max_records>32)throw std::runtime_error("invalid subscriber page limit");
  r.finish();return v;}
 case 11:{SubscriberReadResponse v;v.committed_through=r.u64();v.next_index=r.u64();
  auto flag=r.u8();if(flag>1||v.next_index>v.committed_through)
   throw std::runtime_error("invalid subscriber response");
  v.resync_required=flag!=0;
  const auto count=r.u32();if(count>32)throw std::runtime_error("subscriber page too large");
  for(std::uint32_t i=0;i<count;++i){
   SubscriberWireRecord record;record.index=r.u64();record.term=r.u64();
   const auto size=r.u32();if(size>kMaxEntryLength)throw std::runtime_error("subscriber record too large");
   record.payload=r.bytes(size);v.records.push_back(std::move(record));
  }
  r.finish();return v;}
 default:throw std::runtime_error("unknown Raft RPC type");
 }
}
}
