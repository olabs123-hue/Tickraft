#pragma once
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <string>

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
}
