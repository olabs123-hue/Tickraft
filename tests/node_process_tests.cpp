#include "tickraft/raft_rpc.hpp"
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
#define CHECK(x) do{if(!(x))throw std::runtime_error(std::string("failed: ")+#x+" line "+std::to_string(__LINE__));}while(0)
struct Child {
 pid_t pid=-1;
 Child(const std::string& executable,std::uint16_t port,const std::string& state){
  pid=::fork();CHECK(pid>=0);
  if(pid==0){const auto p=std::to_string(port);::execl(executable.c_str(),executable.c_str(),p.c_str(),state.c_str(),static_cast<char*>(nullptr));::_exit(127);}
 }
 ~Child(){if(pid>0){::kill(pid,SIGTERM);int status=0;::waitpid(pid,&status,0);}}
};
struct Socket {int fd;explicit Socket(int value):fd(value){}~Socket(){::close(fd);}};
WireRaftRpc rpc(std::uint16_t port,const WireRaftRpc& message){
 for(int attempt=0;attempt<40;++attempt){
  try{
   Socket socket(connect_loopback(port));
   send_frame(socket.fd,encode_raft_rpc(message));
   std::string payload;
   CHECK(recv_frame(socket.fd,payload));
   return decode_raft_rpc(payload);
  }catch(const std::system_error&){std::this_thread::sleep_for(std::chrono::milliseconds(25));}
 }
 throw std::runtime_error("node did not accept loopback RPC");
}
int main(int argc,char** argv){
 if(argc!=2)return 2;
 char name[]="/tmp/tickraft-node-state-XXXXXX";const int fd=::mkstemp(name);CHECK(fd>=0);::close(fd);::unlink(name);
 const std::string path=name;
 try{
  std::uint16_t port;
  {TcpListener probe(0);port=probe.port();}
  {
   Child child(argv[1],port,path);
   const auto vote=std::get<VoteResponse>(rpc(port,VoteRequest{3,1,0,0}));
   CHECK(vote.term==3&&vote.granted);
   const auto append=std::get<AppendResponse>(rpc(port,AppendRequest{3,1,0,0,1,{{3,"tick"}}}));
   CHECK(append.success&&append.match_index==1);
   CHECK(!std::get<VoteResponse>(rpc(port,VoteRequest{3,2,1,3})).granted);
  }
  {
   Child child(argv[1],port,path);
   const auto vote=std::get<VoteResponse>(rpc(port,VoteRequest{3,1,1,3}));
   CHECK(vote.term==3&&vote.granted);
   const auto append=std::get<AppendResponse>(rpc(port,AppendRequest{3,1,1,3,1,{}}));
   CHECK(append.success&&append.match_index==1);
   CHECK(!std::get<VoteResponse>(rpc(port,VoteRequest{4,2,0,0})).granted);
  }
  ::unlink(path.c_str());::unlink((path+".tmp").c_str());
  std::cout<<"PASS TCP process request and persistent restart\n";
 }catch(const std::exception& e){
  ::unlink(path.c_str());::unlink((path+".tmp").c_str());
  std::cerr<<"FAIL TCP process: "<<e.what()<<'\n';return 1;
 }
}
