#include "tickraft/subscriber.hpp"
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>
using namespace tickraft;
#define CHECK(x) do{if(!(x))throw std::runtime_error(std::string("failed ")+#x);}while(0)
int main(){
 try{
  std::vector<RpcEntry> log{
   {1,"first"},
   {2,identified_entry("client-1",std::string("b",1)+char(0)+"inary")},
   {2,internal_term_barrier()},
   {3,"last"},
   {3,"not-committed"}
  };
  const auto snapshot=committed_snapshot(log,4);
  CHECK(snapshot.committed_through==4);
  CHECK(snapshot.records.size()==3);
  CHECK(snapshot.records[0].log_index==1&&snapshot.records[0].term==1&&snapshot.records[0].payload=="first");
  CHECK(snapshot.records[1].log_index==2);
  CHECK(snapshot.records[1].payload==std::string("b",1)+char(0)+"inary");
  CHECK(snapshot.records[2].log_index==4&&snapshot.records[2].payload=="last");
  CHECK(snapshot.records[2].term==3);
  bool over_limit=false;
  try{(void)committed_snapshot(log,4,2);}
  catch(const std::length_error&){over_limit=true;}
  CHECK(over_limit);
  bool invalid_commit=false;
  try{(void)committed_snapshot(log,6);}
  catch(const std::out_of_range&){invalid_commit=true;}
  CHECK(invalid_commit);
  SubscriberQueue client(1,2);
  client.advance(log,3);
  CHECK(client.cursor()==3&&client.queued()==1);
  SubscriberDelta delta;
  CHECK(client.pop(delta)&&delta.log_index==2);
  CHECK(!client.pop(delta));
  client.advance(log,4);
  CHECK(client.cursor()==4&&client.queued()==1);
  CHECK(client.pop(delta)&&delta.log_index==4);
  CHECK(!client.pop(delta));
  client.advance(log,4);
  CHECK(!client.resync_required()&&client.queued()==0);
  // A slow consumer must fail closed, never silently lose an entry.
  SubscriberQueue slow(0,2);
  slow.advance(log,4);
  CHECK(slow.resync_required()&&slow.queued()==0);
  CHECK(!slow.pop(delta));
  slow.advance(log,5);
  CHECK(slow.resync_required());
  const auto fresh=committed_snapshot(log,5);
  CHECK(fresh.records.size()==4);
  slow.reset_from_snapshot(fresh.committed_through);
  CHECK(!slow.resync_required()&&slow.cursor()==5);
  log.push_back({3,"after-resync"});
  slow.advance(log,6);
  CHECK(slow.pop(delta)&&delta.log_index==6&&delta.payload=="after-resync");
  CHECK(!slow.pop(delta));
  bool backwards=false;
  try{slow.advance(log,4);}catch(const std::logic_error&){backwards=true;}
  CHECK(backwards);
  std::cout<<"PASS committed snapshots, binary identified data, internal barrier "
              "filter, ordered deltas, bounded queue and forced resync\n";
 }catch(const std::exception& e){
  std::cerr<<"FAIL "<<e.what()<<'\n';return 1;
 }
}
