#include "tickraft/network_campaign.hpp"
#include "tickraft/idempotency.hpp"
#include "tickraft/partition_fault.hpp"
#include "tickraft/transport.hpp"
#include <stdexcept>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>
namespace tickraft {
namespace {
struct Socket{
 int fd;
 explicit Socket(int f):fd(f){}
 ~Socket(){if(fd>=0)::close(fd);}
};
}
NetworkCampaign::NetworkCampaign(PersistentRaftReplica& self,std::uint64_t id,
 std::vector<std::uint16_t> ports):self_(self),id_(id),ports_(std::move(ports)){
 if(ports_.size()<3||ports_.size()%2==0||id_>=ports_.size())
  throw std::invalid_argument("invalid cluster membership");
 for(auto p:ports_)if(!p)throw std::invalid_argument("invalid peer port");
}
WireRaftRpc NetworkCampaign::exchange(std::size_t peer,const WireRaftRpc& message){
 if(blocked_peer(id_,peer))throw std::runtime_error("injected peer partition");
 if(drop_peer(id_,peer))throw std::runtime_error("injected peer RPC loss");
 delay_peer(id_,peer);
 Socket sock(connect_loopback(ports_.at(peer)));
 timeval timeout{};timeout.tv_sec=1;
 if(::setsockopt(sock.fd,SOL_SOCKET,SO_RCVTIMEO,&timeout,sizeof(timeout))<0 ||
    ::setsockopt(sock.fd,SOL_SOCKET,SO_SNDTIMEO,&timeout,sizeof(timeout))<0)
  throw std::runtime_error("socket timeout setup failed");
 send_frame(sock.fd,encode_raft_rpc(message));
 std::string data;
 if(!recv_frame(sock.fd,data))throw std::runtime_error("missing RPC response");
 return decode_raft_rpc(data);
}
bool NetworkCampaign::elect(){
 leader_=false;
 const auto request=self_.begin_election(id_);
 term_=request.term;
 std::size_t votes=1;
 for(std::size_t peer=0;peer<ports_.size();++peer){
  if(peer==id_)continue;
  try{
   const auto response=std::get<VoteResponse>(exchange(peer,request));
   if(response.term>term_){self_.observe_term(response.term);return false;}
   if(response.term==term_&&response.granted)++votes;
  }catch(const std::exception&){/* unreachable peers cannot cast votes */}
 }
 leader_=votes>ports_.size()/2;
 return leader_;
}
// Bring a follower to the leader's complete log prefix using bounded one-entry
// AppendEntries RPCs. An unsuccessful reply causes a backward search.
// This is deliberately synchronous, with no long-lived nextIndex state.
bool NetworkCampaign::synchronize_peer(std::size_t peer){
 if(!leader())return false;
 const auto& log=self_.entries();
 std::size_t next=log.size()+1;
 // At most one backtrack per index plus one send per entry and commit update.
 for(std::size_t attempts=0;attempts<2*log.size()+3;++attempts){
  if(!leader())return false;
  const std::size_t preceding=next-1;
  AppendRequest request;
  request.term=term_;
  request.leader_id=id_;
  request.prev_log_index=preceding;
  request.prev_log_term=preceding?log[preceding-1].term:0;
  request.leader_commit=self_.commit_index();
  if(next<=log.size())request.entries.push_back(log[next-1]);
  const auto reply=std::get<AppendResponse>(exchange(peer,request));
  if(reply.term>term_){
   self_.observe_term(reply.term);
   leader_=false;
   return false;
  }
  if(reply.term!=term_)return false;
  if(!reply.success){
   if(next==1)return false;
   // A follower's match_index can shorten the search, but never advance it.
   next=std::min(next-1,static_cast<std::size_t>(reply.match_index)+1);
   continue;
  }
  if(next>log.size())return true;
  ++next;
 }
 return false;
}
bool NetworkCampaign::heartbeat(){
 if(!leader())return false;
 std::size_t acknowledgments=1;
 for(std::size_t peer=0;peer<ports_.size();++peer){
  if(peer==id_)continue;
  try{
   if(synchronize_peer(peer))++acknowledgments;
  }catch(const std::exception&){/* unreachable peers cannot acknowledge */}
  if(!leader())return false;
 }
 return acknowledgments>ports_.size()/2;
}
bool NetworkCampaign::propose(const std::string& data){
 if(!leader())return false;
 const auto index=self_.append_as_leader(id_,data);
 if(!heartbeat())return false;
 if(!leader())return false;
 self_.commit_through(index);
 // Propagate committed index. A failure to notify one follower does not
 // invalidate an already durable quorum commit.
 heartbeat();
 return true;
}
std::pair<bool,std::uint64_t> NetworkCampaign::propose_identified(
 const std::string& request_id,const std::string& data){
 if(!leader())return {false,0};
 // Lookup must precede append; duplicate IDs with different payloads are rejected.
 const auto found=find_request(self_.entries(),request_id,data);
 if(found.index&&!found.same_payload)return {false,found.index};
 if(found.index&&found.index<=self_.commit_index())return {true,found.index};
 std::uint64_t index=found.index;
 if(!index){
  const auto envelope=identified_entry(request_id,data);
  index=self_.append_as_leader(id_,envelope);
 }
 // Raft forbids directly committing an older-term entry, even when it
 // has been replicated to a majority. It needs a current-term commit first.
 std::uint64_t commit_target=index;
 if(self_.entries().at(static_cast<std::size_t>(index-1)).term!=self_.term()){
  // Committing a previous-term entry directly is forbidden. Replicate a
  // current-term barrier so prior entries become committed with that barrier.
  // This reserved internal marker is not a user-visible market-data event.
  static const std::string barrier=std::string("\\0TRB2:term-barrier",18);
  const auto& log=self_.entries();
  if(!log.empty()&&log.back().term==self_.term()&&log.back().data==barrier)
   commit_target=static_cast<std::uint64_t>(log.size());
  else commit_target=self_.append_as_leader(id_,barrier);
 }
 if(!heartbeat()||!leader())return {false,index};
 self_.commit_through(commit_target);
 heartbeat();
 return {true,index};
}

}
