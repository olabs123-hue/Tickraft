#include "tickraft/network_replica.hpp"
#include "tickraft/raft.hpp"
#include "tickraft/raft_rpc.hpp"
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <iostream>
#include <stdexcept>
#include <string>
#include <unistd.h>
#include <vector>
using namespace tickraft;
#define CHECK(x) do{if(!(x))throw std::runtime_error(std::string("failed: ")+#x+" line "+std::to_string(__LINE__));}while(0)
struct Temp {std::string path;Temp(){char name[]="/tmp/tickraft-replica-XXXXXX";int fd=::mkstemp(name);CHECK(fd>=0);::close(fd);::unlink(name);path=name;}~Temp(){::unlink(path.c_str());::unlink((path+".tmp").c_str());}};
void vote_durable(){Temp tmp;{PersistentRaftReplica n(tmp.path);CHECK((n.on_vote({2,1,0,0})==VoteResponse{2,true}));CHECK((n.on_vote({2,2,0,0})==VoteResponse{2,false}));}PersistentRaftReplica restored(tmp.path);CHECK(restored.term()==2);CHECK(restored.voted_for()==1);CHECK(restored.on_vote({2,1,0,0}).granted);CHECK(restored.on_vote({3,2,0,0}).granted);}
void append_durable(){Temp tmp;{PersistentRaftReplica n(tmp.path);CHECK(n.on_append({2,0,0,0,1,{{2,"a"},{2,"b"}}}).success);CHECK(n.commit_index()==1);CHECK(n.entries().size()==2);}PersistentRaftReplica n(tmp.path);CHECK(n.commit_index()==1);CHECK(n.entries().at(0).data=="a");CHECK(n.on_append({2,0,2,2,2,{}}).success);CHECK(n.commit_index()==2);}
void reject_stale_and_conflicts(){Temp tmp;PersistentRaftReplica n(tmp.path);CHECK(n.on_append({4,0,0,0,1,{{4,"keep"},{4,"lost"}}}).success);CHECK(!n.on_vote({3,2,9,9}).granted);CHECK(!n.on_vote({4,1,0,0}).granted);CHECK(!n.on_append({4,0,1,3,0,{{4,"bad"}}}).success);CHECK(!n.on_append({4,0,0,0,0,{{4,"rewrite"}}}).success);CHECK(n.entries().at(0).data=="keep");CHECK(n.on_append({5,2,1,4,2,{{5,"replacement"}}}).success);CHECK(n.entries().at(1).data=="replacement");CHECK(n.commit_index()==2);}
void invalid_file(){Temp tmp;{FILE* f=std::fopen(tmp.path.c_str(),"wb");CHECK(f!=nullptr);CHECK(std::fwrite("bad",1,3,f)==3);CHECK(std::fclose(f)==0);}bool threw=false;try{PersistentRaftReplica n(tmp.path);}catch(const std::runtime_error&){threw=true;}CHECK(threw);}
void matching_not_overcommit(){Temp tmp;PersistentRaftReplica n(tmp.path);CHECK(n.on_append({1,0,0,0,50,{{1,"a"},{1,"b"}}}).success);CHECK(n.commit_index()==2);CHECK(n.on_append({1,0,1,1,50,{}}).success);CHECK(n.commit_index()==2);}
int main(){std::vector<std::pair<std::string,std::function<void()>>> tests={{"durable term and votes",vote_durable},{"durable entries and commits",append_durable},{"stale candidate and conflict handling",reject_stale_and_conflicts},{"corrupted file rejected",invalid_file},{"commit index bounded",matching_not_overcommit}};for(const auto& t:tests){try{t.second();std::cout<<"PASS "<<t.first<<'\n';}catch(const std::exception& e){std::cerr<<"FAIL "<<t.first<<": "<<e.what()<<'\n';return 1;}}std::cout<<tests.size()<<"/"<<tests.size()<<" passed\n";}
