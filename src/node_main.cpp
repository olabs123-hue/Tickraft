#include "tickraft/network_replica.hpp"
#include "tickraft/raft_rpc.hpp"
#include "tickraft/transport.hpp"
#include <cerrno>
#include <cstdlib>
#include <iostream>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

namespace {
struct Socket {
 explicit Socket(int fd) : fd_(fd) {}
 ~Socket() { if (fd_>=0) ::close(fd_); }
 int get() const { return fd_; }
private:
 int fd_;
};
std::uint16_t parse_port(const std::string& s) {
 if(s.empty())throw std::invalid_argument("empty port");
 std::size_t used=0;auto n=std::stoul(s,&used,10);
 if(used!=s.size()||n==0||n>65535)throw std::invalid_argument("invalid port");
 return static_cast<std::uint16_t>(n);
}
void handle(int fd,tickraft::PersistentRaftReplica& replica){
 timeval limit{};limit.tv_sec=5;
 if(::setsockopt(fd,SOL_SOCKET,SO_RCVTIMEO,&limit,sizeof(limit))<0||
    ::setsockopt(fd,SOL_SOCKET,SO_SNDTIMEO,&limit,sizeof(limit))<0)
  throw std::runtime_error("failed to set socket timeout");
 std::string input;
 if(!tickraft::recv_frame(fd,input))return;
 const auto rpc=tickraft::decode_raft_rpc(input);
 tickraft::WireRaftRpc response;
 if(const auto* vote=std::get_if<tickraft::VoteRequest>(&rpc))response=replica.on_vote(*vote);
 else if(const auto* append=std::get_if<tickraft::AppendRequest>(&rpc))response=replica.on_append(*append);
 else throw std::runtime_error("server expected Raft request, not response");
 tickraft::send_frame(fd,tickraft::encode_raft_rpc(response));
}
}
int main(int argc,char** argv){
 if(argc!=3){std::cerr<<"Usage: tickraft_node <loopback-port> <persistent-state-file>\n";return 2;}
 try{
  const auto port=parse_port(argv[1]);
  tickraft::PersistentRaftReplica replica(argv[2]);
  tickraft::TcpListener listener(port);
  std::cout<<"TickRaft RPC follower ready on 127.0.0.1:"<<listener.port()<<std::endl;
  for(;;){
   Socket connection(listener.accept_one());
   try{handle(connection.get(),replica);}
   catch(const std::exception& e){std::cerr<<"RPC request rejected: "<<e.what()<<'\n';}
  }
 }catch(const std::exception& e){std::cerr<<"TickRaft node failed: "<<e.what()<<'\n';return 1;}
}
