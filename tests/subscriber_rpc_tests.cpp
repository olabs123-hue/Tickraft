#include "tickraft/raft_rpc.hpp"
#include "tickraft/subscriber.hpp"
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>
using namespace tickraft;
#define CHECK(x) do{if(!(x))throw std::runtime_error(std::string("failed ")+#x);}while(0)
template<class T> void roundtrip(const T& input){
 auto bytes=encode_raft_rpc(input);
 auto decoded=decode_raft_rpc(bytes);
 CHECK(std::get<T>(decoded)==input);
}
int main(){
 try{
  roundtrip(SubscriberReadRequest{0,16});
  roundtrip(SubscriberReadRequest{123,1});
  roundtrip(SubscriberReadResponse{8,8,false,{{1,2,"hello"},{8,4,std::string("a",1)+char(0)+"b"}}});
  roundtrip(SubscriberReadResponse{3,0,true,{}});
  bool invalid=false;
  try{(void)encode_raft_rpc(SubscriberReadRequest{0,0});}
  catch(const std::invalid_argument&){invalid=true;}
  CHECK(invalid);
  invalid=false;
  try{(void)encode_raft_rpc(SubscriberReadRequest{0,33});}
  catch(const std::invalid_argument&){invalid=true;}
  CHECK(invalid);
  std::vector<RpcEntry> log={
   {1,"first"},{2,identified_entry("clientX",std::string("N",1)+char(0)+"UL")},
   {2,internal_term_barrier()},{3,"third"},{3,"uncommitted"}
  };
  const auto first=read_committed_page(log,4,0,2);
  CHECK(!first.resync_required&&first.committed_through==4);
  CHECK(first.next_index==3&&first.records.size()==2);
  CHECK(first.records[1].payload==std::string("N",1)+char(0)+"UL");
  roundtrip(first);
  // Cursor 3 skips the internal Raft barrier without exposing it.
  const auto second=read_committed_page(log,4,first.next_index,2);
  CHECK(second.records.size()==1&&second.records[0].index==4);
  CHECK(second.next_index==4);
  roundtrip(second);
  const auto empty=read_committed_page(log,4,4,2);
  CHECK(empty.records.empty()&&empty.next_index==4&&!empty.resync_required);
  const auto stale=read_committed_page(log,4,5,2);
  CHECK(stale.resync_required&&stale.next_index==0);
  const auto barrier_tail=read_committed_page(log,3,2,2);
  CHECK(barrier_tail.records.empty()&&barrier_tail.next_index==3);
  // Never reveal entries beyond committed_through.
  CHECK(first.records[0].payload=="first");
  CHECK(second.records[0].payload=="third");
  bool oversized=false;
  try{(void)read_committed_page(log,6,0,2);}
  catch(const std::out_of_range&){oversized=true;}
  CHECK(oversized);
  std::cout<<"PASS subscriber wire pages, binary deltas, cursor pagination, "
              "barrier filtering, follower resync and invalid requests\n";
 }catch(const std::exception& e){std::cerr<<"FAIL "<<e.what()<<'\n';return 1;}
}
