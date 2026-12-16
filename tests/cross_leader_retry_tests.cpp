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
 Child(const char* binary,std::uint16_t port,const std::string& path){
  pid=::fork();CHECK(pid>=0);
  if(pid==0){const auto p=std::to_string(port);
   ::execl(binary,binary,p.c_str(),path.c_str(),static_cast<char*>(nullptr));
   ::_exit(127);}
 }
 ~Child(){if(pid>0){::kill(pid,SIGTERM);int status;::waitpid(pid,&status,0);}}
};
std::string state_path(){
 char name[]="/tmp/tickraft-failover-retry-XXXXXX";
 const auto fd=::mkstemp(name);CHECK(fd>=0);::close(fd);::unlink(name);
 return name;
}
std::uint16_t unused_port(){TcpListener socket(0);return socket.port();}
int main(int argc,char** argv){
 if(argc!=2)return 2;
 const std::string paths[]={state_path(),state_path(),state_path()};
 try{
  std::vector<std::uint16_t> ports={unused_port(),unused_port(),unused_port()};
  const std::string data=std::string("uncommitted",11)+char(0)+"tick";
  // Original leader (node 0) persists an entry in term 1. The entry
  // reaches node 1 but is NOT committed by either node.
  {
   PersistentRaftReplica old_leader(paths[0]);
   CHECK(old_leader.begin_election(0).term==1);
   CHECK(old_leader.append_as_leader(0,identified_entry("client:77",data))==1);
   CHECK(old_leader.commit_index()==0);
   PersistentRaftReplica successor(paths[1]);
   auto reply=successor.on_append(AppendRequest{
    1,0,0,0,0,old_leader.entries()});
   CHECK(reply.success&&reply.match_index==1);
   CHECK(successor.commit_index()==0);
  }
  // Original leader becomes unavailable. Node 1 has the freshest log
  // and wins term 2 with node 2, which has no entry yet.
  Child third(argv[1],ports[2],paths[2]);
  std::this_thread::sleep_for(std::chrono::milliseconds(160));
  {
   PersistentRaftReplica new_leader(paths[1]);
   NetworkCampaign campaign(new_leader,1,ports);
   CHECK(campaign.elect()&&new_leader.term()==2);
   CHECK(campaign.heartbeat());
   const auto recovered=campaign.propose_identified("client:77",data);
   CHECK(recovered.first&&recovered.second==1);
   CHECK(new_leader.commit_index()==2);
   CHECK(new_leader.entries().size()==2);
   CHECK(new_leader.entries()[0].term==1);
   CHECK(new_leader.entries()[1].term==2);
   const auto repeated=campaign.propose_identified("client:77",data);
   CHECK(repeated.first&&repeated.second==1);
   CHECK(new_leader.entries().size()==2);
   const auto conflict=campaign.propose_identified("client:77","wrong");
   CHECK(!conflict.first&&conflict.second==1);
   CHECK(campaign.heartbeat());
  }
  {
   PersistentRaftReplica follower(paths[2]);
   PersistentRaftReplica successor(paths[1]);
   CHECK(follower.entries()==successor.entries());
   CHECK(follower.commit_index()==2);
   CHECK(find_request(follower.entries(),"client:77",data).index==1);
  }
  // Restart the original leader: a newer leader's log must catch it up.
  {
   Child old(argv[1],ports[0],paths[0]);
   std::this_thread::sleep_for(std::chrono::milliseconds(160));
   PersistentRaftReplica successor(paths[1]);
   NetworkCampaign campaign(successor,1,ports);
   CHECK(campaign.elect());
   CHECK(campaign.heartbeat());
  }
  {
   PersistentRaftReplica old(paths[0]),newer(paths[1]),third_state(paths[2]);
   CHECK(old.entries()==newer.entries()&&third_state.entries()==newer.entries());
   CHECK(old.commit_index()==newer.commit_index()&&old.commit_index()==2);
  }
  std::cout<<"PASS new leader commits prior-term client retry once; "
              "old leader restart catches up\n";
 }catch(const std::exception& e){
  std::cerr<<"FAIL "<<e.what()<<'\n';
  for(const auto& p:paths){::unlink(p.c_str());::unlink((p+".tmp").c_str());}
  return 1;
 }
 for(const auto& p:paths){::unlink(p.c_str());::unlink((p+".tmp").c_str());}
}
