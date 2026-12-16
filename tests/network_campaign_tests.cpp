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
#define CHECK(x) do{if(!(x))throw std::runtime_error(std::string("failed ")+#x); }while(0)
struct Child{
 pid_t pid=-1;
 Child(const char* exe,std::uint16_t port,const std::string& file){
  pid=::fork();CHECK(pid>=0);
  if(pid==0){const auto s=std::to_string(port);
   ::execl(exe,exe,s.c_str(),file.c_str(),static_cast<char*>(nullptr));::_exit(127);}
 }
 ~Child(){if(pid>0){::kill(pid,SIGTERM);int status;::waitpid(pid,&status,0);}}
};
std::string make_state_path(){
 char name[]="/tmp/tickraft-campaign-XXXXXX";
 int fd=::mkstemp(name);CHECK(fd>=0);::close(fd);::unlink(name);
 return name;
}
std::uint16_t free_port(){TcpListener probe(0);return probe.port();}
int main(int argc,char** argv){
 if(argc!=2)return 2;
 const std::string files[]={make_state_path(),make_state_path(),make_state_path()};
 try{
  const std::vector<std::uint16_t> ports={free_port(),free_port(),free_port()};
  Child follower1(argv[1],ports[1],files[1]);
  Child follower2(argv[1],ports[2],files[2]);
  std::this_thread::sleep_for(std::chrono::milliseconds(150));
  PersistentRaftReplica self(files[0]);
  NetworkCampaign campaign(self,0,ports);
  CHECK(campaign.elect());
  CHECK(campaign.leader());
  CHECK(campaign.heartbeat());
  CHECK(campaign.propose("tick-one"));
  CHECK(campaign.propose(std::string("binary\0payload",14)));
  CHECK(self.commit_index()==2);
  CHECK(self.term()==1&&self.voted_for()==0);
  {
   PersistentRaftReplica first(files[1]), second(files[2]);
   CHECK(first.commit_index()==2&&second.commit_index()==2);
   CHECK(first.entries()==self.entries()&&second.entries()==self.entries());
  }
  // Lose one replica, keep a 2/3 majority, then bring the lagging peer back.
  CHECK(::kill(follower2.pid,SIGTERM)==0);
  int stopped=0;CHECK(::waitpid(follower2.pid,&stopped,0)==follower2.pid);
  follower2.pid=-1;
  CHECK(campaign.propose("during-peer-outage"));
  CHECK(self.commit_index()==3);
  {
   PersistentRaftReplica offline(files[2]);
   CHECK(offline.commit_index()==2);
  }
  {
   Child recovered(argv[1],ports[2],files[2]);
   std::this_thread::sleep_for(std::chrono::milliseconds(150));
   CHECK(campaign.heartbeat());
   PersistentRaftReplica follower(files[2]);
   CHECK(follower.entries()==self.entries());
   CHECK(follower.commit_index()==3);
  }
  // With both followers stopped, an appended entry must remain uncommitted.
  CHECK(::kill(follower1.pid,SIGTERM)==0);
  CHECK(::waitpid(follower1.pid,&stopped,0)==follower1.pid);
  follower1.pid=-1;
  CHECK(!campaign.propose("must-remain-uncommitted"));
  CHECK(self.commit_index()==3);
  CHECK(self.entries().size()==4);
  // A candidate with a different state file has no reachable followers.
  const std::string isolated=make_state_path();
  PersistentRaftReplica other(isolated);
  NetworkCampaign unavailable(other,0,{ports[0],free_port(),free_port()});
  CHECK(!unavailable.elect());
  CHECK(!unavailable.leader());
  ::unlink(isolated.c_str());::unlink((isolated+".tmp").c_str());
  std::cout<<"PASS cross-process election, quorum commit, offline follower catch-up and minority rejection\n";
 }catch(const std::exception& e){
  std::cerr<<"FAIL "<<e.what()<<'\n';
  for(const auto& f:files){::unlink(f.c_str());::unlink((f+".tmp").c_str());}
  return 1;
 }
 for(const auto& f:files){::unlink(f.c_str());::unlink((f+".tmp").c_str());}
}
