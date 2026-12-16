#include "tickraft/election_timer.hpp"
#include "tickraft/idempotency.hpp"
#include "tickraft/network_campaign.hpp"
#include "tickraft/partition_fault.hpp"
#include "tickraft/network_replica.hpp"
#include "tickraft/raft_rpc.hpp"
#include "tickraft/subscriber.hpp"
#include "tickraft/transport.hpp"
#include <array>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <poll.h>
#include <random>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>
#include <vector>

namespace {
volatile std::sig_atomic_t running=1;
void shutdown_signal(int){running=0;}
struct Socket{
 explicit Socket(int value):fd(value){}
 ~Socket(){if(fd>=0)::close(fd);}
 int fd;
};
std::uint64_t parse_id(const char* text){
 const std::string s(text);
 if(s.empty())throw std::invalid_argument("empty node id");
 std::size_t used=0;auto n=std::stoull(s,&used);
 if(used!=s.size()||n>2)throw std::invalid_argument("node id must be 0, 1 or 2");
 return n;
}
std::uint16_t parse_port(const char* text){
 const std::string s(text);
 if(s.empty())throw std::invalid_argument("empty port");
 std::size_t used=0;auto n=std::stoul(s,&used);
 if(used!=s.size()||n==0||n>65535)throw std::invalid_argument("port out of range");
 return static_cast<std::uint16_t>(n);
}
using Clock=std::chrono::steady_clock;
std::uint64_t election_seed(std::uint64_t id){
 std::random_device source;
 const auto clock=static_cast<std::uint64_t>(Clock::now().time_since_epoch().count());
 return (static_cast<std::uint64_t>(source())<<32)^source()^
        clock^(static_cast<std::uint64_t>(::getpid())<<16)^id;
}
}
int main(int argc,char** argv){
 if(argc!=6){
  std::cerr<<"Usage: tickraft_auto_node <node-id:0..2> <port0> <port1> <port2> <state-file>\n";
  return 2;
 }
 try{
  std::signal(SIGTERM,shutdown_signal);
  std::signal(SIGINT,shutdown_signal);
  const auto id=parse_id(argv[1]);
  std::vector<std::uint16_t> ports;
  for(int i=2;i<5;++i)ports.push_back(parse_port(argv[i]));
  if(ports[0]==ports[1]||ports[0]==ports[2]||ports[1]==ports[2])
   throw std::invalid_argument("ports must be unique");
  tickraft::PersistentRaftReplica replica(argv[5]);
  tickraft::NetworkCampaign campaign(replica,id,ports);
  tickraft::ElectionTimeout election_timeout(election_seed(id));
  tickraft::TcpListener listener(ports[static_cast<std::size_t>(id)]);
  auto deadline=Clock::now()+election_timeout.next();
  auto heartbeat_at=Clock::now();
  std::cout<<"READY "<<id<<std::endl;
  while(running){
   const auto now=Clock::now();
   if(campaign.leader() && now>=heartbeat_at){
    const bool quorum=campaign.heartbeat();
    if(!quorum){
     campaign.step_down();
     deadline=Clock::now()+election_timeout.next();
     std::cout<<"QUORUM_LOST "<<id<<std::endl;
    }
    heartbeat_at=Clock::now()+std::chrono::milliseconds(110);
   } else if(!campaign.leader() && now>=deadline){
    const bool elected=campaign.elect();
    deadline=Clock::now()+election_timeout.next();
    if(elected){
     std::cout<<"LEADER "<<id<<" "<<replica.term()<<std::endl;
     heartbeat_at=Clock::now();
    }
   }
   pollfd wait{listener.native_handle(),POLLIN,0};
   const auto result=::poll(&wait,1,25);
   if(result<0){
    if(errno==EINTR)continue;
    throw std::runtime_error("poll failed");
   }
   if(result==0||!(wait.revents&POLLIN))continue;
   Socket peer(listener.accept_one());
   timeval timeout{};timeout.tv_sec=1;
   if(::setsockopt(peer.fd,SOL_SOCKET,SO_RCVTIMEO,&timeout,sizeof(timeout))<0||
      ::setsockopt(peer.fd,SOL_SOCKET,SO_SNDTIMEO,&timeout,sizeof(timeout))<0)
    throw std::runtime_error("socket timeout failure");
   try{
    std::string frame;
    if(!tickraft::recv_frame(peer.fd,frame))continue;
    const auto rpc=tickraft::decode_raft_rpc(frame);
    tickraft::WireRaftRpc response;
    if(const auto* req=std::get_if<tickraft::VoteRequest>(&rpc)){
     if(tickraft::blocked_peer(id,req->candidate_id))continue;
     tickraft::delay_peer(id,req->candidate_id);
     const auto answer=replica.on_vote(*req);
     response=answer;
     if(answer.granted){
      campaign.step_down();
      deadline=Clock::now()+election_timeout.next();
     }
    }else if(const auto* req=std::get_if<tickraft::AppendRequest>(&rpc)){
     if(tickraft::blocked_peer(id,req->leader_id))continue;
     tickraft::delay_peer(id,req->leader_id);
     const auto answer=replica.on_append(*req);
     response=answer;
     if(req->term>=replica.term() && answer.success){
      if(req->leader_id!=id)campaign.step_down();
      deadline=Clock::now()+election_timeout.next();
     }
    }else if(const auto* submit=std::get_if<tickraft::ClientSubmit>(&rpc)){
     // Only a currently elected leader can accept a proposal.
     // Ambiguous timeouts are not automatically retried or deduplicated.
     const bool committed=campaign.leader()&&
      !tickraft::reserved_internal_payload(submit->data)&&campaign.propose(submit->data);
     response=tickraft::ClientResult{replica.term(),replica.commit_index(),committed};
     if(!campaign.leader())deadline=Clock::now()+election_timeout.next();
    }else if(const auto* identified=std::get_if<tickraft::IdentifiedSubmit>(&rpc)){
     bool committed=false;
     std::uint64_t original_index=0;
     if(campaign.leader()){
      const auto result=campaign.propose_identified(identified->request_id,identified->data);
      committed=result.first;
      original_index=result.second;
     }
     response=tickraft::ClientResult{replica.term(),original_index,committed};
     if(!campaign.leader())deadline=Clock::now()+election_timeout.next();
    }else if(const auto* page=std::get_if<tickraft::SubscriberReadRequest>(&rpc)){
     // A follower may lag or report a stale prefix. Read pages only from
     // the elected leader; other nodes return an explicit resync signal.
     if(!campaign.leader()){
      tickraft::SubscriberReadResponse unavailable;
      unavailable.committed_through=replica.commit_index();
      unavailable.resync_required=true;
      response=std::move(unavailable);
     }else{
      response=tickraft::read_committed_page(
       replica.entries(),replica.commit_index(),page->after_index,page->max_records);
     }
    }else if(std::holds_alternative<tickraft::StatusRequest>(rpc)){
     tickraft::StatusResponse status;
     status.term=replica.term();status.commit_index=replica.commit_index();
     status.entry_count=replica.entries().size();status.leader=campaign.leader();
     if(status.commit_index){
      const auto& last=replica.entries().at(static_cast<std::size_t>(status.commit_index-1));
      status.last_committed_term=last.term;status.last_committed_data=last.data;
     }
     response=std::move(status);
    }else throw std::runtime_error("expected request");
    tickraft::send_frame(peer.fd,tickraft::encode_raft_rpc(response));
   }catch(const std::exception& e){
    std::cerr<<"RPC rejected: "<<e.what()<<'\n';
   }
  }
  return 0;
 }catch(const std::exception& e){
  std::cerr<<"TickRaft automatic node error: "<<e.what()<<'\n';
  return 1;
 }
}
