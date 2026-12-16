#include "tickraft/raft.hpp"
#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <fcntl.h>
#include <stdexcept>
#include <system_error>
#include <unistd.h>
#include <sys/stat.h>
namespace tickraft {
namespace {
void check(bool ok,const char* msg){if(!ok)throw std::system_error(errno,std::generic_category(),msg);}
void all_write(int fd,const char* p,std::size_t n){while(n){auto x=::write(fd,p,n);if(x<0&&errno==EINTR)continue;check(x>0,"write hard state");n-=static_cast<std::size_t>(x);p+=x;}}
std::uint64_t next_rand(std::uint64_t& seed){seed^=seed>>12;seed^=seed<<25;seed^=seed>>27;return seed*2685821657736338717ULL;}
std::string parent_directory(const std::string& p){auto at=p.find_last_of('/');return at==std::string::npos?".":(at==0?"/":p.substr(0,at));}
}
RaftElectionNode::RaftElectionNode(int id,int count,std::string path,std::uint64_t seed,Send send):
 id_(id),cluster_size_(count),rng_(seed?seed:1),path_(std::move(path)),send_(std::move(send)),counted_(static_cast<std::size_t>(count),false){
 if(id<0||id>=count||count<3||count%2==0||!send_)throw std::invalid_argument("invalid election cluster");
 int fd=::open(path_.c_str(),O_RDONLY|O_CLOEXEC);
 if(fd>=0){char b[80]={};ssize_t n=::read(fd,b,sizeof(b));int saved_vote=-1;unsigned long long saved_term=0;int suffix=0;::close(fd);
  if(n<=0||n==static_cast<ssize_t>(sizeof(b))||std::sscanf(b,"TR1 %llu %d %d",&saved_term,&saved_vote,&suffix)!=3||suffix!=7919||saved_vote>=count||saved_vote< -1)throw std::runtime_error("invalid persistent Raft election hard state");
  term_=static_cast<std::uint64_t>(saved_term);voted_for_=saved_vote;
 }else if(errno!=ENOENT)check(false,"read hard state");
 reset_timer();
}
void RaftElectionNode::persist(std::uint64_t t,int vote){
 const std::string temp=path_+".tmp";
 int fd=::open(temp.c_str(),O_WRONLY|O_CREAT|O_TRUNC|O_CLOEXEC,0600);check(fd>=0,"create hard state");
 try{
 auto s=std::string("TR1 ")+std::to_string(t)+" "+std::to_string(vote)+" 7919\n";
 all_write(fd,s.data(),s.size());check(::fsync(fd)==0,"sync hard state");check(::close(fd)==0,"close hard state");fd=-1;
 check(::rename(temp.c_str(),path_.c_str())==0,"rename hard state");
 const auto dir=parent_directory(path_);int d=::open(dir.c_str(),O_RDONLY|O_DIRECTORY|O_CLOEXEC);check(d>=0,"open hard state directory");
 int status=::fsync(d);int saved_errno=errno;::close(d);errno=saved_errno;check(status==0,"sync hard state directory");
 }catch(...){if(fd>=0)::close(fd);::unlink(temp.c_str());throw;}
 term_=t;voted_for_=vote;
}
void RaftElectionNode::reset_timer(){elapsed_=0;timeout_=15+static_cast<int>(next_rand(rng_)%15);}
void RaftElectionNode::become_follower(std::uint64_t higher){if(higher>term_)persist(higher,-1);role_=RaftRole::Follower;votes_=0;std::fill(counted_.begin(),counted_.end(),false);reset_timer();}
void RaftElectionNode::begin_election(){persist(term_+1,id_);role_=RaftRole::Candidate;votes_=1;std::fill(counted_.begin(),counted_.end(),false);counted_[static_cast<std::size_t>(id_)]=true;reset_timer();for(int peer=0;peer<cluster_size_;++peer)if(peer!=id_)send_({RpcKind::RequestVote,id_,peer,term_,false});}
void RaftElectionNode::broadcast_heartbeat(){for(int peer=0;peer<cluster_size_;++peer)if(peer!=id_)send_({RpcKind::Heartbeat,id_,peer,term_,false});}
void RaftElectionNode::tick(){++elapsed_;if(role_==RaftRole::Leader){if(elapsed_>=5){elapsed_=0;broadcast_heartbeat();}return;}if(elapsed_>=timeout_)begin_election();}
void RaftElectionNode::receive(const RaftRpc& rpc){
 if(rpc.to!=id_||rpc.from<0||rpc.from>=cluster_size_||rpc.from==id_)return;
 if(rpc.term>term_)become_follower(rpc.term);
 if(rpc.kind==RpcKind::RequestVote){bool grant=false;
  if(rpc.term==term_&&(voted_for_==-1||voted_for_==rpc.from)){
   if(voted_for_!=rpc.from)persist(term_,rpc.from);
   grant=true;role_=RaftRole::Follower;reset_timer();
  }
  send_({RpcKind::VoteResponse,id_,rpc.from,term_,grant});return;
 }
 if(rpc.term<term_)return;
 if(rpc.kind==RpcKind::Heartbeat){if(role_!=RaftRole::Follower)role_=RaftRole::Follower;reset_timer();return;}
 if(rpc.kind==RpcKind::VoteResponse&&role_==RaftRole::Candidate&&rpc.term==term_&&rpc.vote_granted){
  if(!counted_[static_cast<std::size_t>(rpc.from)]){
   counted_[static_cast<std::size_t>(rpc.from)]=true;++votes_;
   if(votes_>cluster_size_/2){role_=RaftRole::Leader;elapsed_=0;broadcast_heartbeat();}
  }
 }
}
ElectionSimulator::ElectionSimulator(std::uint64_t seed,int size):blocked_(static_cast<std::size_t>(size),std::vector<bool>(static_cast<std::size_t>(size),false)),seed_(seed?seed:1){
 if(size<3||size%2==0)throw std::invalid_argument("need odd cluster size >=3");
 for(int i=0;i<size;++i){char name[]="/tmp/tickraft-raft-XXXXXX";int fd=::mkstemp(name);check(fd>=0,"mkstemp");::close(fd);::unlink(name);paths_.emplace_back(name);}
 for(int i=0;i<size;++i)nodes_.push_back(make_node(i));
}
ElectionSimulator::~ElectionSimulator(){for(auto& p:paths_){::unlink(p.c_str());::unlink((p+".tmp").c_str());}}
std::unique_ptr<RaftElectionNode> ElectionSimulator::make_node(int id){return std::make_unique<RaftElectionNode>(id,static_cast<int>(paths_.size()),paths_[static_cast<std::size_t>(id)],seed_+static_cast<std::uint64_t>(id)*7919+17,[this](const RaftRpc& rpc){enqueue(rpc);});}
void ElectionSimulator::enqueue(const RaftRpc& rpc){if(blocked_[static_cast<std::size_t>(rpc.from)][static_cast<std::size_t>(rpc.to)])return;if(drop_every_&&++sent_%drop_every_==0)return;pending_.push_back({now_+1+(order_%3),order_,rpc});++order_;}
void ElectionSimulator::step(int ticks){if(ticks<0)throw std::invalid_argument("negative ticks");for(int t=0;t<ticks;++t){++now_;for(auto& n:nodes_)if(n)n->tick();
 std::stable_sort(pending_.begin(),pending_.end(),[](const Pending&a,const Pending&b){return a.when<b.when||(a.when==b.when&&a.order<b.order);});
 while(!pending_.empty()&&pending_.front().when<=now_){auto m=pending_.front();pending_.erase(pending_.begin());if(!nodes_[static_cast<std::size_t>(m.rpc.from)]||!nodes_[static_cast<std::size_t>(m.rpc.to)])continue;if(blocked_[static_cast<std::size_t>(m.rpc.from)][static_cast<std::size_t>(m.rpc.to)])continue;nodes_[static_cast<std::size_t>(m.rpc.to)]->receive(m.rpc);}
 }}
void ElectionSimulator::block(int a,int b,bool val){auto n=static_cast<int>(nodes_.size());if(a<0||b<0||a>=n||b>=n||a==b)throw std::invalid_argument("invalid network link");blocked_[static_cast<std::size_t>(a)][static_cast<std::size_t>(b)]=val;blocked_[static_cast<std::size_t>(b)][static_cast<std::size_t>(a)]=val;}
void ElectionSimulator::stop(int id){if(id<0||id>=static_cast<int>(nodes_.size()))throw std::invalid_argument("invalid node");nodes_[static_cast<std::size_t>(id)].reset();}
void ElectionSimulator::restart(int id){if(id<0||id>=static_cast<int>(nodes_.size())||nodes_[static_cast<std::size_t>(id)])throw std::invalid_argument("invalid restart");nodes_[static_cast<std::size_t>(id)]=make_node(id);}
const RaftElectionNode& ElectionSimulator::node(int id)const{if(id<0||id>=static_cast<int>(nodes_.size())||!nodes_[static_cast<std::size_t>(id)])throw std::runtime_error("node is down");return *nodes_[static_cast<std::size_t>(id)];}
int ElectionSimulator::leaders()const{int count=0;for(auto& n:nodes_)if(n&&n->role()==RaftRole::Leader)++count;return count;}
}
