#include "tickraft/replication.hpp"
#include <iostream>
#include <functional>
#include <stdexcept>
#include <string>
#include <vector>
using namespace tickraft;
#define CHECK(x) do{if(!(x))throw std::runtime_error(std::string("failed: ")+#x+" line "+std::to_string(__LINE__));}while(0)
void basic(){ReplicatedCluster s;CHECK(s.elect(0));CHECK(s.propose("tick1"));CHECK(s.commit_index(0)==1);CHECK(s.commit_index(1)==1);CHECK(s.committed(2)==s.committed(0));}
void many_entries(){ReplicatedCluster s;CHECK(s.elect(0));for(int i=0;i<60;++i)CHECK(s.propose(std::to_string(i)));for(int i=0;i<3;++i){CHECK(s.commit_index(i)==60);CHECK(s.log(i)==s.log(0));}}
void no_majority(){ReplicatedCluster s;CHECK(s.elect(0));s.isolate(0,1);s.isolate(0,2);CHECK(!s.propose("uncommitted"));CHECK(s.commit_index(0)==0);CHECK(s.log_size(0)==1);}
void stale_candidate_rejected(){ReplicatedCluster s;CHECK(s.elect(0));s.isolate(0,2);CHECK(s.propose("committed"));s.isolate(0,1);s.isolate(0,2,false);s.isolate(1,2);CHECK(!s.elect(2));CHECK(s.commit_index(0)==1);}
void follower_rejoin(){ReplicatedCluster s;CHECK(s.elect(0));s.isolate(0,2);CHECK(s.propose("a"));CHECK(s.propose("b"));s.isolate(0,2,false);s.synchronize();CHECK(s.committed(2)==s.committed(0));}
void crash_recovery(){ReplicatedCluster s;CHECK(s.elect(0));CHECK(s.propose("a"));s.stop(2);CHECK(s.propose("b"));s.restart(2);s.synchronize();CHECK(s.commit_index(2)==2);CHECK(s.committed(2)==s.committed(0));}
void conflict_repair(){ReplicatedCluster s;CHECK(s.elect(0));CHECK(s.propose("base"));s.isolate(0,1);s.isolate(0,2);CHECK(!s.propose("abandoned"));CHECK(s.elect(1));CHECK(s.propose("replacement"));s.isolate(0,1,false);s.isolate(0,2,false);s.synchronize();CHECK(s.committed(0)==s.committed(1));CHECK(s.log(0)==s.log(1));CHECK(s.committed(0).at(1).data=="replacement");}
void leader_crash_election(){ReplicatedCluster s;CHECK(s.elect(0));CHECK(s.propose("persisted"));s.stop(0);CHECK(s.elect(1));CHECK(s.propose("more"));s.restart(0);s.synchronize();CHECK(s.committed(0)==s.committed(1));}
void minority_no_election(){ReplicatedCluster s;s.isolate(0,1);s.isolate(0,2);CHECK(!s.elect(0));CHECK(s.leader()==-1);}
void old_term_commit_rule(){ReplicatedCluster s;CHECK(s.elect(0));s.isolate(0,1);s.isolate(0,2);CHECK(!s.propose("old-uncommitted"));s.isolate(0,1,false);s.isolate(0,2,false);CHECK(s.elect(0));CHECK(s.commit_index(0)==0);CHECK(s.propose("new-term"));CHECK(s.commit_index(0)==2);}
int main(){std::vector<std::pair<std::string,std::function<void()>>> tests={{"basic majority commit",basic},{"ordered repeated entries",many_entries},{"minority uncommitted",no_majority},{"reject stale candidate",stale_candidate_rejected},{"follower catches up",follower_rejoin},{"restart durable state",crash_recovery},{"divergent suffix repair",conflict_repair},{"leader death new term",leader_crash_election},{"minority cannot elect",minority_no_election},{"current-term commit restriction",old_term_commit_rule}};int ok=0;for(const auto& t:tests){try{t.second();++ok;std::cout<<"PASS "<<t.first<<'\n';}catch(const std::exception& e){std::cerr<<"FAIL "<<t.first<<": "<<e.what()<<'\n';return 1;}}std::cout<<ok<<"/"<<tests.size()<<" passed\n";}
