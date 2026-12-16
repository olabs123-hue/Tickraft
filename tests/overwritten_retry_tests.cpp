#include "tickraft/idempotency.hpp"
#include "tickraft/network_campaign.hpp"
#include "tickraft/transport.hpp"
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <stdexcept>
#include <string>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
using namespace tickraft;
#define CHECK(x) do{if(!(x))throw std::runtime_error(std::string("failed ")+#x);}while(0)
struct Child {
 pid_t pid=-1;
 Child(const char* binary,std::uint16_t port,const std::string& state){
  pid=::fork();CHECK(pid>=0);
  if(pid==0){const auto s=std::to_string(port);
   ::execl(binary,binary,s.c_str(),state.c_str(),static_cast<char*>(nullptr));
   ::_exit(127);}
 }
 ~Child(){if(pid>0){::kill(pid,SIGTERM);int status;::waitpid(pid,&status,0);}}
};
std::string fresh(){
 char temp[]="/tmp/tickraft-lost-retry-XXXXXX";
 const int fd=::mkstemp(temp);CHECK(fd>=0);::close(fd);::unlink(temp);
 return temp;
}
std::uint16_t port(){TcpListener listener(0);return listener.port();}
int main(int argc,char** argv){
 if(argc!=2)return 2;
 const std::string states[]={fresh(),fresh(),fresh()};
 try{
  const std::vector<std::uint16_t> ports={port(),port(),port()};
  const std::string payload="retry-after-lost-suffix";
  // Original node 0 had only a local, uncommitted term-1 entry.
  {
   PersistentRaftReplica original(states[0]);
   CHECK(original.begin_election(0).term==1);
   CHECK(original.append_as_leader(0,identified_entry("retry-id",payload))==1);
   CHECK(original.commit_index()==0);
  }
  // Peers observed term 1 but never received the uncommitted entry.
  // Their next election must be in term 2, not a competing term 1.
  {
   PersistentRaftReplica peer1(states[1]),peer2(states[2]);
   CHECK(peer1.on_vote(VoteRequest{1,0,0,0}).granted);
   CHECK(peer2.on_vote(VoteRequest{1,0,0,0}).granted);
  }
  // A new leader is elected by the other two empty replicas.
  Child follower(argv[1],ports[2],states[2]);
  std::this_thread::sleep_for(std::chrono::milliseconds(160));
  {
   PersistentRaftReplica successor(states[1]);
   NetworkCampaign campaign(successor,1,ports);
   CHECK(campaign.elect());
   CHECK(campaign.propose_identified("retry-id",payload).first);
   CHECK(successor.entries().size()==1);
   CHECK(successor.commit_index()==1);
   CHECK(successor.entries()[0].term==successor.term());
   CHECK(campaign.heartbeat());
  }
  // Restore node 0 with stale uncommitted entry, and elect the same
  // successor in a newer term. Its committed entry must win.
  {
   Child restored(argv[1],ports[0],states[0]);
   std::this_thread::sleep_for(std::chrono::milliseconds(160));
   PersistentRaftReplica successor(states[1]);
   NetworkCampaign campaign(successor,1,ports);
   CHECK(campaign.elect());
   CHECK(campaign.heartbeat());
  }
  {
   PersistentRaftReplica old(states[0]),newer(states[1]),peer(states[2]);
   CHECK(old.entries()==newer.entries()&&peer.entries()==newer.entries());
   CHECK(old.commit_index()==1&&peer.commit_index()==1);
   CHECK(find_request(old.entries(),"retry-id",payload).index==1);
   CHECK(old.entries().size()==1);
  }
  std::cout<<"PASS forgotten uncommitted suffix replaced by committed retry "
              "on later leader; 3-node log converges\n";
 }catch(const std::exception& e){
  std::cerr<<"FAIL "<<e.what()<<'\n';
  for(const auto& f:states){::unlink(f.c_str());::unlink((f+".tmp").c_str());}
  return 1;
 }
 for(const auto& f:states){::unlink(f.c_str());::unlink((f+".tmp").c_str());}
}
