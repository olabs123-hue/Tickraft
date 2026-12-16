#include "tickraft/network_replica.hpp"
#include <algorithm>
#include <cerrno>
#include <fcntl.h>
#include <fstream>
#include <iterator>
#include <limits>
#include <stdexcept>
#include <system_error>
#include <sys/stat.h>
#include <unistd.h>
namespace tickraft {
namespace {
void fail(const char* msg){throw std::system_error(errno,std::generic_category(),msg);}
void write_all(int fd,const char* ptr,std::size_t size){
 while(size){auto n=::write(fd,ptr,size);if(n<0&&errno==EINTR)continue;if(n<=0)fail("write replica state");ptr+=n;size-=static_cast<std::size_t>(n);}
}
void put64(std::string& s,std::uint64_t n){for(int i=56;i>=0;i-=8)s.push_back(static_cast<char>(n>>i));}
std::uint64_t read64(const std::string& s,std::size_t& p){
 if(p>s.size()||s.size()-p<8)throw std::runtime_error("truncated replica state");
 std::uint64_t v=0;for(int i=0;i<8;++i)v=(v<<8)|static_cast<unsigned char>(s[p++]);return v;
}
void replace_durable(const std::string& path,const std::string& bytes){
 const auto temp=path+".tmp";int fd=::open(temp.c_str(),O_CREAT|O_TRUNC|O_WRONLY|O_CLOEXEC,0600);
 if(fd<0)fail("open replica state");
 try{
  write_all(fd,bytes.data(),bytes.size());
  if(::fsync(fd)<0)fail("fsync replica state");
  if(::close(fd)<0){fd=-1;fail("close replica state");}fd=-1;
  if(::rename(temp.c_str(),path.c_str())<0)fail("rename replica state");
  const auto slash=path.find_last_of('/');
  const auto dir=slash==std::string::npos?std::string("."):(slash==0?std::string("/"):path.substr(0,slash));
  int parent=::open(dir.c_str(),O_RDONLY|O_DIRECTORY|O_CLOEXEC);
  if(parent<0)fail("open replica directory");
  const int result=::fsync(parent);const int saved=errno;::close(parent);errno=saved;
  if(result<0)fail("fsync replica directory");
 }catch(...){if(fd>=0)::close(fd);::unlink(temp.c_str());throw;}
}
}
PersistentRaftReplica::PersistentRaftReplica(std::string path,std::uint64_t cluster_size):
 path_(std::move(path)),cluster_size_(cluster_size){
 if(path_.empty()||cluster_size_<3||cluster_size_%2==0)throw std::invalid_argument("invalid replica configuration");
 std::ifstream in(path_,std::ios::binary);
 if(!in){if(::access(path_.c_str(),F_OK)==0)throw std::runtime_error("cannot read replica state");return;}
 const std::string bytes((std::istreambuf_iterator<char>(in)),std::istreambuf_iterator<char>());
 if(bytes.size()<36||bytes.substr(0,4)!="TRN1")throw std::runtime_error("invalid replica file");
 std::size_t pos=4;term_=read64(bytes,pos);const auto voted=read64(bytes,pos);
 if(voted>cluster_size_)throw std::runtime_error("invalid persisted vote");
 voted_for_=static_cast<std::int64_t>(voted)-1;commit_=read64(bytes,pos);const auto count=read64(bytes,pos);
 if(count>100000||commit_>count)throw std::runtime_error("invalid persisted indexes");
 for(std::uint64_t i=0;i<count;++i){
  auto term=read64(bytes,pos),size=read64(bytes,pos);
  if(size>65535||pos>bytes.size()||size>bytes.size()-pos)throw std::runtime_error("invalid persisted entry");
  entries_.push_back({term,bytes.substr(pos,static_cast<std::size_t>(size))});pos+=static_cast<std::size_t>(size);
 }
 if(pos!=bytes.size())throw std::runtime_error("trailing replica bytes");
}
void PersistentRaftReplica::save()const{
 std::string bytes="TRN1";put64(bytes,term_);put64(bytes,static_cast<std::uint64_t>(voted_for_+1));
 put64(bytes,commit_);put64(bytes,entries_.size());
 for(const auto& e:entries_){put64(bytes,e.term);put64(bytes,e.data.size());bytes+=e.data;}
 replace_durable(path_,bytes);
}
void PersistentRaftReplica::observe_term(std::uint64_t observed){
 if(observed>term_){term_=observed;voted_for_=-1;save();}
}
VoteRequest PersistentRaftReplica::begin_election(std::uint64_t own_id){
 if(own_id>=cluster_size_)throw std::invalid_argument("candidate outside cluster");
 if(term_==std::numeric_limits<std::uint64_t>::max())throw std::overflow_error("Raft term overflow");
 ++term_;voted_for_=static_cast<std::int64_t>(own_id);save();
 return {term_,own_id,static_cast<std::uint64_t>(entries_.size()),
         entries_.empty()?0:entries_.back().term};
}
std::uint64_t PersistentRaftReplica::append_as_leader(std::uint64_t own_id,const std::string& data){
 if(own_id>=cluster_size_||term_==0||voted_for_!=static_cast<std::int64_t>(own_id))
  throw std::logic_error("local node has not started an election in current term");
 if(data.size()>65535||entries_.size()>=100000)throw std::length_error("Raft log entry limit");
 entries_.push_back({term_,data});save();
 return static_cast<std::uint64_t>(entries_.size());
}
void PersistentRaftReplica::commit_through(std::uint64_t index){
 if(index<=commit_)return;
 if(index>entries_.size())throw std::out_of_range("commit exceeds local log");
 // Raft leaders advance commitment by counting replicas only for an entry
 // in their current term. Earlier entries become committed along with it.
 if(entries_[static_cast<std::size_t>(index-1)].term!=term_)
  throw std::logic_error("cannot directly commit prior-term entry");
 commit_=index;save();
}
VoteResponse PersistentRaftReplica::on_vote(const VoteRequest& req){
 if(req.candidate_id>=cluster_size_)return {term_,false};
 if(req.term<term_)return {term_,false};
 if(req.term>term_){term_=req.term;voted_for_=-1;save();}
 const std::uint64_t last_term=entries_.empty()?0:entries_.back().term;
 const bool fresh=req.last_log_term>last_term||
  (req.last_log_term==last_term&&req.last_log_index>=entries_.size());
 const bool grant=fresh&&(voted_for_==-1||voted_for_==static_cast<std::int64_t>(req.candidate_id));
 if(grant&&voted_for_!=static_cast<std::int64_t>(req.candidate_id)){
  voted_for_=static_cast<std::int64_t>(req.candidate_id);save();
 }
 return {term_,grant};
}
AppendResponse PersistentRaftReplica::on_append(const AppendRequest& req){
 if(req.leader_id>=cluster_size_||req.term<term_)return {term_,0,false};
 if(req.term>term_){term_=req.term;voted_for_=-1;save();}
 if(req.prev_log_index>entries_.size())return {term_,static_cast<std::uint64_t>(entries_.size()),false};
 if(req.prev_log_index>0&&entries_[static_cast<std::size_t>(req.prev_log_index-1)].term!=req.prev_log_term)
  return {term_,req.prev_log_index-1,false};
 if(req.entries.size()>4096)throw std::length_error("append entry batch too large");
 for(const auto& e:req.entries)if(e.data.size()>65535||e.term>req.term)throw std::invalid_argument("invalid replicated entry");
 std::size_t index=static_cast<std::size_t>(req.prev_log_index);
 std::size_t offset=0;
 for(;offset<req.entries.size()&&index<entries_.size();++offset,++index){
  if(entries_[index]==req.entries[offset])continue;
  if(index<commit_)return {term_,static_cast<std::uint64_t>(index),false};
  entries_.resize(index);break;
 }
 if(offset<req.entries.size())entries_.insert(entries_.end(),req.entries.begin()+static_cast<std::ptrdiff_t>(offset),req.entries.end());
 const auto matched=req.prev_log_index+req.entries.size();
 const auto commit=std::min(req.leader_commit,matched);
 if(commit>commit_)commit_=commit;
 save();
 return {term_,matched,true};
}
}
