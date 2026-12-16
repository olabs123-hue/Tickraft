#pragma once
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <string>
#include <chrono>
#include <thread>

namespace tickraft {
// Test-only dynamic link-fault hook. If TICKRAFT_PARTITION_DIR is unset,
// networking is unchanged. Files node<N>.block contain peer ids (whitespace
// separated), and can be modified while processes are running.
inline bool blocked_peer(std::uint64_t self,std::uint64_t peer){
 const char* dir=std::getenv("TICKRAFT_PARTITION_DIR");
 if(!dir||!*dir)return false;
 const std::string path=std::string(dir)+"/node"+std::to_string(self)+".block";
 std::ifstream file(path);
 std::uint64_t id=0;
 while(file>>id)if(id==peer)return true;
 return false;
}
// Test-only bounded per-link delay. Each file node<N>.delay contains rows
// "peer_id delay_ms". Delays of 0..100 ms are accepted; invalid rows ignored.
// Injected before send or on receiving a Raft RPC, not on client requests.
inline void delay_peer(std::uint64_t self,std::uint64_t peer){
 const char* dir=std::getenv("TICKRAFT_PARTITION_DIR");
 if(!dir||!*dir)return;
 std::ifstream file(std::string(dir)+"/node"+std::to_string(self)+".delay");
 std::uint64_t id=0,ms=0;
 while(file>>id>>ms){
  if(id==peer&&ms<=100){
   std::this_thread::sleep_for(std::chrono::milliseconds(ms));
   return;
  }
 }
}
}
}
