#include "tickraft/replication.hpp"
#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <fstream>
#include <stdexcept>
#include <system_error>
#include <unistd.h>
#include <sys/stat.h>
namespace tickraft {
namespace {
void check(bool ok,const char* what){if(!ok)throw std::system_error(errno,std::generic_category(),what);}
void put64(std::string& s,std::uint64_t n){for(int i=7;i>=0;--i)s.push_back(static_cast<char>(n>>(8*i)));}
std::uint64_t take64(const std::string& s,std::size_t& i){if(s.size()-i<8)throw std::runtime_error("truncated raft state");std::uint64_t n=0;for(int j=0;j<8;++j)n=(n<<8)|static_cast<unsigned char>(s[i++]);return n;}
void write_all(int f,const char* p,std::size_t n){while(n){auto w=::write(f,p,n);if(w<0&&errno==EINTR)continue;check(w>0,"write raft state");p+=w;n-=static_cast<std::size_t>(w);}}
void durable_replace(const std::string& path,const std::string& contents){
 const auto tmp=path+".tmp";int fd=::open(tmp.c_str(),O_WRONLY|O_CREAT|O_TRUNC|O_CLOEXEC,0600);check(fd>=0,"open temp state");
 try {write_all(fd,contents.data(),contents.size());check(::fsync(fd)==0,"fsync state");check(::close(fd)==0,"close state");fd=-1;check(::rename(tmp.c_str(),path.c_str())==0,"rename state");
 auto at=path.find_last_of('/');std::string dir=at==std::string::npos?".":(at==0?"/":path.substr(0,at));int d=::open(dir.c_str(),O_RDONLY|O_DIRECTORY|O_CLOEXEC);check(d>=0,"open parent");int ret=::fsync(d);int e=errno;::close(d);errno=e;check(ret==0,"fsync parent");}
 catch(...){if(fd>=0)::close(fd);::unlink(tmp.c_str());throw;}
}
}
struct ReplicatedCluster::Node {
 explicit Node(std::string file):path(std::move(file)){
  std::ifstream in(path,std::ios::binary);if(!in)return;
  const std::string s((std::istreambuf_iterator<char>(in)),std::istreambuf_iterator<char>());
  if(s.substr(0,4)!="TR4A")throw std::runtime_error("invalid Raft state magic");
  std::size_t p=4;term=take64(s,p);std::uint64_t vote=take64(s,p);if(vote>1000)throw std::runtime_error("bad persisted vote");voted=static_cast<int>(vote)-1;
  commit=take64(s,p);auto count=take64(s,p);if(count>100000||commit>count)throw std::runtime_error("invalid persisted indexes");
  for(std::uint64_t i=0;i<count;++i){auto t=take64(s,p);auto len=take64(s,p);if(len>s.size()-p||len>65535)throw std::runtime_error("invalid persisted entry");entries.push_back({t,s.substr(p,static_cast<std::size_t>(len))});p+=static_cast<std::size_t>(len);}
  if(p!=s.size())throw std::runtime_error("trailing persisted bytes");
 }
 void save()const{
  std::string s="TR4A";put64(s,term);put64(s,static_cast<std::uint64_t>(voted+1));put64(s,commit);put64(s,entries.size());
  for(const auto& e:entries){put64(s,e.term);put64(s,e.data.size());s+=e.data;}durable_replace(path,s);
 }
 std::uint64_t last_term()const{return entries.empty()?0:entries.back().term;}
 std::string path;std::uint64_t term=0,commit=0;int voted=-1;std::vector<LogEntry> entries;
};
ReplicatedCluster::ReplicatedCluster(int size):cut_(static_cast<std::size_t>(size),std::vector<bool>(static_cast<std::size_t>(size),false)),next_(static_cast<std::size_t>(size),1),matched_(static_cast<std::size_t>(size),0){
 if(size<3||size%2==0)throw std::invalid_argument("odd cluster size >=3 required");
 for(int i=0;i<size;++i){char tmp[]="/tmp/tickraft-m4-XXXXXX";int f=::mkstemp(tmp);check(f>=0,"mkstemp");::close(f);::unlink(tmp);paths_.emplace_back(tmp);nodes_.push_back(std::make_unique<Node>(paths_.back()));}
}
ReplicatedCluster::~ReplicatedCluster(){for(const auto& p:paths_){::unlink(p.c_str());::unlink((p+".tmp").c_str());}}
bool ReplicatedCluster::connected(int a,int b)const{return nodes_[static_cast<std::size_t>(a)]&&nodes_[static_cast<std::size_t>(b)]&&!cut_[static_cast<std::size_t>(a)][static_cast<std::size_t>(b)];}
void ReplicatedCluster::isolate(int a,int b,bool on){int n=static_cast<int>(nodes_.size());if(a<0||b<0||a>=n||b>=n||a==b)throw std::invalid_argument("invalid link");cut_[static_cast<std::size_t>(a)][static_cast<std::size_t>(b)]=cut_[static_cast<std::size_t>(b)][static_cast<std::size_t>(a)]=on;}
void ReplicatedCluster::stop(int id){if(id<0||id>=static_cast<int>(nodes_.size()))throw std::invalid_argument("invalid node");nodes_[static_cast<std::size_t>(id)].reset();if(leader_==id)leader_=-1;}
void ReplicatedCluster::restart(int id){if(id<0||id>=static_cast<int>(nodes_.size())||nodes_[static_cast<std::size_t>(id)])throw std::invalid_argument("invalid restart");nodes_[static_cast<std::size_t>(id)]=std::make_unique<Node>(paths_[static_cast<std::size_t>(id)]);}
bool ReplicatedCluster::elect(int id){
 if(id<0||id>=static_cast<int>(nodes_.size())||!nodes_[static_cast<std::size_t>(id)])return false;
 auto& c=*nodes_[static_cast<std::size_t>(id)];
 for(int p=0;p<static_cast<int>(nodes_.size());++p)if(connected(id,p))c.term=std::max(c.term,nodes_[static_cast<std::size_t>(p)]->term);
 ++c.term;c.voted=id;c.save();leader_=-1;int votes=1;
 for(int p=0;p<static_cast<int>(nodes_.size());++p){if(p==id||!connected(id,p))continue;auto& f=*nodes_[static_cast<std::size_t>(p)];
  if(c.term>f.term){f.term=c.term;f.voted=-1;f.save();}
  bool fresh=c.last_term()>f.last_term()||(c.last_term()==f.last_term()&&c.entries.size()>=f.entries.size());
  if(fresh&&(f.voted==-1||f.voted==id)){f.voted=id;f.save();++votes;}
 }
 if(votes<=static_cast<int>(nodes_.size())/2)return false;
 leader_=id;for(std::size_t p=0;p<nodes_.size();++p){next_[p]=c.entries.size()+1;matched_[p]=0;}
 matched_[static_cast<std::size_t>(id)]=c.entries.size();synchronize();return true;
}
void ReplicatedCluster::replicate_one(int peer){
 if(leader_<0||peer==leader_||!connected(leader_,peer))return;
 auto& l=*nodes_[static_cast<std::size_t>(leader_)];auto& f=*nodes_[static_cast<std::size_t>(peer)];
 if(f.term>l.term){leader_=-1;return;}
 if(f.term<l.term){f.term=l.term;f.voted=-1;f.save();}
 std::size_t& next=next_[static_cast<std::size_t>(peer)];
 if(next>f.entries.size()+1){next=f.entries.size()+1;return;}
 if(next>1&&f.entries[next-2].term!=l.entries[next-2].term){--next;return;}
 const std::size_t match=next-1;
 std::size_t same=match;
 while(same<f.entries.size()&&same<l.entries.size()&&f.entries[same]==l.entries[same])++same;
 if(same<f.commit)throw std::runtime_error("attempted to rewrite committed log prefix");
 if(same<f.entries.size())f.entries.resize(same);
 if(same<l.entries.size())f.entries.insert(f.entries.end(),l.entries.begin()+static_cast<std::ptrdiff_t>(same),l.entries.end());
 f.commit=std::max(f.commit,std::min(l.commit,static_cast<std::uint64_t>(f.entries.size())));f.save();
 matched_[static_cast<std::size_t>(peer)]=f.entries.size();next=f.entries.size()+1;
}
void ReplicatedCluster::advance_commit(){
 if(leader_<0)return;
 auto& l=*nodes_[static_cast<std::size_t>(leader_)];
 for(std::uint64_t i=l.entries.size();i>l.commit;--i){
  if(l.entries[static_cast<std::size_t>(i-1)].term!=l.term)continue;
  int votes=1;for(int p=0;p<static_cast<int>(nodes_.size());++p)if(p!=leader_&&matched_[static_cast<std::size_t>(p)]>=i)++votes;
  if(votes>static_cast<int>(nodes_.size())/2){l.commit=i;l.save();return;}
 }
}
void ReplicatedCluster::synchronize(){if(leader_<0)return;for(int round=0;round<100;++round){
 auto before=matched_;auto previous=next_;auto prevcommit=nodes_[static_cast<std::size_t>(leader_)]->commit;
 for(int peer=0;peer<static_cast<int>(nodes_.size());++peer)if(peer!=leader_)replicate_one(peer);
 advance_commit();if(leader_<0)return;
 if(matched_==before&&next_==previous&&nodes_[static_cast<std::size_t>(leader_)]->commit==prevcommit)break;
 }
 if(leader_>=0)for(int peer=0;peer<static_cast<int>(nodes_.size());++peer)if(peer!=leader_)replicate_one(peer);
}
bool ReplicatedCluster::propose(const std::string& data){
 if(leader_<0||data.size()>65535)throw std::runtime_error("leader unavailable or oversized entry");
 auto& l=*nodes_[static_cast<std::size_t>(leader_)];l.entries.push_back({l.term,data});l.save();matched_[static_cast<std::size_t>(leader_)]=l.entries.size();
 const auto index=l.entries.size();synchronize();return l.commit>=index;
}
std::size_t ReplicatedCluster::log_size(int id)const{return nodes_.at(static_cast<std::size_t>(id))->entries.size();}
std::uint64_t ReplicatedCluster::commit_index(int id)const{return nodes_.at(static_cast<std::size_t>(id))->commit;}
std::vector<LogEntry> ReplicatedCluster::log(int id)const{return nodes_.at(static_cast<std::size_t>(id))->entries;}
std::vector<LogEntry> ReplicatedCluster::committed(int id)const{const auto& n=*nodes_.at(static_cast<std::size_t>(id));return {n.entries.begin(),n.entries.begin()+static_cast<std::ptrdiff_t>(n.commit)};}
}
