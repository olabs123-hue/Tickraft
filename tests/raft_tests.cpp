#include "tickraft/raft.hpp"
#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>
#include <unistd.h>
using namespace tickraft;
#define CHECK(x) do{if(!(x))throw std::runtime_error(std::string("failed ")+#x+" at line "+std::to_string(__LINE__));}while(0)
int leader(ElectionSimulator& s){for(int i=0;i<3;++i){try{if(s.node(i).role()==RaftRole::Leader)return i;}catch(const std::runtime_error&){}}return -1;}
void test_election(){ElectionSimulator s(17);s.step(300);CHECK(s.leaders()==1);CHECK(s.node(leader(s)).term()>0);}
void test_stable_heartbeats(){ElectionSimulator s(8);s.step(100);CHECK(s.leaders()==1);auto l=leader(s);auto term=s.node(l).term();s.step(250);CHECK(s.leaders()==1);CHECK(s.node(l).role()==RaftRole::Leader);CHECK(s.node(l).term()==term);}
void test_kill_and_failover(){ElectionSimulator s(83);s.step(120);auto l=leader(s);CHECK(l>=0);auto previous=s.node(l).term();s.stop(l);s.step(300);CHECK(s.leaders()==1);CHECK(leader(s)!=l);CHECK(s.node(leader(s)).term()>previous);}
void test_isolated_candidate(){ElectionSimulator s(35);s.block(0,1);s.block(0,2);s.step(350);CHECK(s.leaders()==1);CHECK(leader(s)!=0);}
void test_no_majority(){ElectionSimulator s(35);s.block(0,1);s.block(0,2);s.block(1,2);s.step(250);CHECK(s.leaders()==0);}
void test_seeded_drops(){ElectionSimulator s(23);s.set_drop_every(4);s.step(500);CHECK(s.leaders()>=1);}
void test_persist_vote_on_restart(){char name[]="/tmp/tickraft-hard-XXXXXX";int fd=mkstemp(name);CHECK(fd>=0);::close(fd);::unlink(name);std::vector<RaftRpc> messages;
 {RaftElectionNode n(0,3,name,3,[&](const RaftRpc& r){messages.push_back(r);});n.receive({RpcKind::RequestVote,1,0,7,false});CHECK(n.term()==7);CHECK(n.voted_for()==1);CHECK(messages.back().vote_granted);}
 {RaftElectionNode n(0,3,name,4,[&](const RaftRpc& r){messages.push_back(r);});CHECK(n.term()==7);CHECK(n.voted_for()==1);n.receive({RpcKind::RequestVote,2,0,7,false});CHECK(!messages.back().vote_granted);n.receive({RpcKind::RequestVote,2,0,8,false});CHECK(messages.back().vote_granted);CHECK(n.voted_for()==2);}
 ::unlink(name);
}
void test_higher_term_stepdown(){char name[]="/tmp/tickraft-hard-XXXXXX";int fd=mkstemp(name);CHECK(fd>=0);::close(fd);::unlink(name);std::vector<RaftRpc> messages;
 {RaftElectionNode n(0,3,name,3,[&](const RaftRpc& r){messages.push_back(r);});for(int i=0;i<100&&n.role()!=RaftRole::Candidate;++i)n.tick();CHECK(n.role()==RaftRole::Candidate);auto old=n.term();n.receive({RpcKind::Heartbeat,1,0,old+3,false});CHECK(n.role()==RaftRole::Follower);CHECK(n.term()==old+3);CHECK(n.voted_for()==-1);}
 ::unlink(name);
}
void test_duplicate_vote_response(){char name[]="/tmp/tickraft-hard-XXXXXX";int fd=mkstemp(name);CHECK(fd>=0);::close(fd);::unlink(name);std::vector<RaftRpc> outgoing;
 {RaftElectionNode n(0,5,name,13,[&](const RaftRpc& r){outgoing.push_back(r);});for(int i=0;i<100&&n.role()!=RaftRole::Candidate;++i)n.tick();CHECK(n.role()==RaftRole::Candidate);auto term=n.term();n.receive({RpcKind::VoteResponse,1,0,term,true});n.receive({RpcKind::VoteResponse,1,0,term,true});CHECK(n.role()==RaftRole::Candidate);n.receive({RpcKind::VoteResponse,2,0,term,true});CHECK(n.role()==RaftRole::Leader);}
 ::unlink(name);
}
int main(){const std::vector<std::pair<const char*,void(*)()>> tests={{"3-node election",test_election},{"stable heartbeats",test_stable_heartbeats},{"leader kill and new election",test_kill_and_failover},{"minority cannot win",test_isolated_candidate},{"no quorum no leader",test_no_majority},{"seeded packet drops",test_seeded_drops},{"durable vote and term across restart",test_persist_vote_on_restart},{"higher term stepdown",test_higher_term_stepdown},{"duplicate votes not counted",test_duplicate_vote_response}};for(auto& t:tests){try{t.second();std::cout<<"PASS "<<t.first<<'\n';}catch(const std::exception& e){std::cerr<<"FAIL "<<t.first<<": "<<e.what()<<'\n';return 1;}}std::cout<<tests.size()<<"/"<<tests.size()<<" passed\n";}
