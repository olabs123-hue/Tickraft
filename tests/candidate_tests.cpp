#include "tickraft/network_replica.hpp"
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <iostream>
#include <stdexcept>
#include <string>
#include <unistd.h>
using namespace tickraft;
#define CHECK(x) do { if(!(x)) throw std::runtime_error(std::string("failed ")+#x); } while(0)
template<class F>void throws(F fn){bool yes=false;try{fn();}catch(const std::exception&){yes=true;}CHECK(yes);}
int main(){
 char tmp[]="/tmp/tickraft-election-XXXXXX";
 int fd=::mkstemp(tmp);CHECK(fd>=0);::close(fd);::unlink(tmp);
 std::string path=tmp;
 try{
  {
   PersistentRaftReplica r(path);
   throws([&]{r.begin_election(3);});
   throws([&]{r.append_as_leader(0,"not a leader");});
   auto vote=r.begin_election(1);
   CHECK(vote.term==1&&vote.candidate_id==1&&vote.last_log_index==0&&vote.last_log_term==0);
   CHECK(r.voted_for()==1);
   CHECK(!r.on_vote(VoteRequest{1,2,0,0}).granted);
   auto index=r.append_as_leader(1,"first");
   CHECK(index==1&&r.commit_index()==0);
   throws([&]{r.commit_through(2);});
   r.commit_through(1);CHECK(r.commit_index()==1);
   throws([&]{r.append_as_leader(2,"not candidate");});
  }
  {
   PersistentRaftReplica r(path);
   CHECK(r.term()==1&&r.voted_for()==1&&r.commit_index()==1);
   CHECK(r.entries().size()==1&&r.entries()[0].data=="first");
   auto vote=r.begin_election(2);
   CHECK(vote.term==2&&vote.last_log_index==1&&vote.last_log_term==1);
   CHECK(r.append_as_leader(2,"second")==2);
   r.commit_through(2);CHECK(r.commit_index()==2);
  }
  {
   PersistentRaftReplica r(path);
   CHECK(r.term()==2&&r.commit_index()==2&&r.entries().size()==2);
   CHECK(r.entries()[1].term==2);
   CHECK(!r.on_vote(VoteRequest{2,0,0,0}).granted);
  }
  ::unlink(path.c_str());::unlink((path+".tmp").c_str());
  std::cout<<"PASS candidate persistence, self-vote, local append, guarded commit and restart\n";
 }catch(const std::exception& e){
  ::unlink(path.c_str());::unlink((path+".tmp").c_str());
  std::cerr<<"FAIL "<<e.what()<<'\n';return 1;
 }
}
