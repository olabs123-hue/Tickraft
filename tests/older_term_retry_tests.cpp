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
 Child(const char* executable,std::uint16_t port,const std::string& state) {
  pid=::fork();CHECK(pid>=0);
  if(pid==0){const auto s=std::to_string(port);
   ::execl(executable,executable,s.c_str(),state.c_str(),static_cast<char*>(nullptr));
   ::_exit(127);}
 }
 ~Child(){if(pid>0){::kill(pid,SIGTERM);int status;::waitpid(pid,&status,0);}}
};
std::string fresh_state(){
 char path[]="/tmp/tickraft-old-term-XXXXXX";
 const auto fd=::mkstemp(path);CHECK(fd>=0);
 ::close(fd);::unlink(path);return path;
}
int main(int argc,char** argv){
 if(argc!=2)return 2;
 const std::string paths[]={fresh_state(),fresh_state(),fresh_state()};
 try{
  std::vector<std::uint16_t> ports;
  for(int i=0;i<3;++i){TcpListener temp(0);ports.push_back(temp.port());}
  // Stage a term-1 entry durably without committing it.
  const std::string payload=std::string("prior",5)+char(0)+"term";
  {
   PersistentRaftReplica self(paths[0]);
   CHECK(self.begin_election(0).term==1);
   CHECK(self.append_as_leader(0,identified_entry("same-id",payload))==1);
   CHECK(self.commit_index()==0);
  }
  Child peer1(argv[1],ports[1],paths[1]);
  Child peer2(argv[1],ports[2],paths[2]);
  std::this_thread::sleep_for(std::chrono::milliseconds(150));
  {
   PersistentRaftReplica self(paths[0]);
   NetworkCampaign campaign(self,0,ports);
   CHECK(campaign.elect());CHECK(self.term()==2);
   const auto result=campaign.propose_identified("same-id",payload);
   CHECK(result.first&&result.second==1);
   CHECK(self.commit_index()==2&&self.entries().size()==2);
   CHECK(self.entries()[0].term==1&&self.entries()[1].term==2);
   const auto again=campaign.propose_identified("same-id",payload);
   CHECK(again.first&&again.second==1);
   CHECK(self.entries().size()==2);
   const auto conflict=campaign.propose_identified("same-id","changed");
   CHECK(!conflict.first&&conflict.second==1);
   CHECK(campaign.heartbeat());
  }
  {
   PersistentRaftReplica peer_state1(paths[1]),peer_state2(paths[2]);
   CHECK(peer_state1.entries()==peer_state2.entries());
   CHECK(peer_state1.entries().size()==2);
   CHECK(peer_state1.commit_index()==2&&peer_state2.commit_index()==2);
  }
  {
   PersistentRaftReplica restarted(paths[0]);
   CHECK(restarted.commit_index()==2&&restarted.entries().size()==2);
   CHECK(find_request(restarted.entries(),"same-id",payload).index==1);
  }
  std::cout<<"PASS older-term request committed via current-term barrier, "
              "no duplicates, peer convergence, restart\n";
 }catch(const std::exception& e){
  std::cerr<<"FAIL "<<e.what()<<'\n';
  for(const auto& path:paths){::unlink(path.c_str());::unlink((path+".tmp").c_str());}
  return 1;
 }
 for(const auto& path:paths){::unlink(path.c_str());::unlink((path+".tmp").c_str());}
}
