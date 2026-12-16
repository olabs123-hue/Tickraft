#include "tickraft/idempotency.hpp"
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>
using namespace tickraft;
#define CHECK(x) do{if(!(x))throw std::runtime_error(std::string("failed ")+#x);}while(0)
int main(){
 try{
  const std::string bytes=std::string("zero",4)+char(0)+"binary";
  const auto encoded=identified_entry("client:sequence-42",bytes);
  std::string id,decoded;
  CHECK(decode_identified_entry(encoded,id,decoded));
  CHECK(id=="client:sequence-42"&&decoded==bytes);
  CHECK(!decode_identified_entry("anonymous",id,decoded));
  CHECK(reserved_internal_payload(encoded));
  CHECK(reserved_internal_payload(internal_term_barrier()));
  CHECK(!reserved_internal_payload("anonymous"));
  CHECK(!reserved_internal_payload("TID2-invalid-header"));
  CHECK(!reserved_internal_payload(encoded.substr(0,encoded.size()-1)));
  CHECK(!decode_identified_entry("TID2",id,decoded));
  CHECK(!decode_identified_entry(encoded.substr(0,encoded.size()-1),id,decoded));
  std::vector<RpcEntry> log={{1,"ordinary-data"},{2,encoded}};
  auto match=find_request(log,"client:sequence-42",bytes);
  CHECK(match.index==2&&match.same_payload);
  auto conflict=find_request(log,"client:sequence-42","different");
  CHECK(conflict.index==2&&!conflict.same_payload);
  CHECK(find_request(log,"new-request",bytes).index==0);
  bool invalid=false;
  try{(void)identified_entry("",bytes);}catch(const std::length_error&){invalid=true;}
  CHECK(invalid);
  std::cout<<"PASS binary identified log envelope, retry index, conflicts and truncation\n";
 }catch(const std::exception& e){std::cerr<<"FAIL "<<e.what()<<'\n';return 1;}
}
