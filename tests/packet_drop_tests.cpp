#include "tickraft/partition_fault.hpp"
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <unistd.h>
using tickraft::drop_peer;
#define CHECK(x) do{if(!(x))throw std::runtime_error(std::string("failed: ")+#x);}while(0)
int main(){
 char dir[]="/tmp/tickraft-drop-XXXXXX";
 CHECK(::mkdtemp(dir)!=nullptr);
 const std::string path=std::string(dir)+"/node0.drop";
 try{
  CHECK(::setenv("TICKRAFT_PARTITION_DIR",dir,1)==0);
  CHECK(!drop_peer(0,1));
  {std::ofstream out(path);CHECK(static_cast<bool>(out));out<<"1 3\n";}
  CHECK(!drop_peer(0,1));
  CHECK(!drop_peer(0,1));
  CHECK(drop_peer(0,1));
  CHECK(!drop_peer(0,1));
  CHECK(!drop_peer(0,2));
  CHECK(!drop_peer(0,1));
  CHECK(drop_peer(0,1));
  {std::ofstream out(path);CHECK(static_cast<bool>(out));out<<"1 0\n";}
  CHECK(!drop_peer(0,1));
  {std::ofstream out(path);CHECK(static_cast<bool>(out));out<<"1 1\n";}
  CHECK(drop_peer(0,1));
  CHECK(drop_peer(0,1));
  CHECK(::unlink(path.c_str())==0);
  CHECK(!drop_peer(0,1));
  CHECK(::unsetenv("TICKRAFT_PARTITION_DIR")==0);
  CHECK(!drop_peer(0,1));
  CHECK(::rmdir(dir)==0);
  std::cout<<"PASS periodic drop, ignored peers, disabled rules, recovery\n";
 }catch(const std::exception& e){
  ::unlink(path.c_str());::rmdir(dir);
  std::cerr<<"FAIL "<<e.what()<<'\n';return 1;
 }
}
