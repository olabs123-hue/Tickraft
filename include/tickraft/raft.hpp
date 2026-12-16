#pragma once
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>
namespace tickraft {
enum class RaftRole { Follower, Candidate, Leader };
enum class RpcKind { RequestVote, VoteResponse, Heartbeat };
struct RaftRpc { RpcKind kind; int from; int to; std::uint64_t term; bool vote_granted=false; };
class RaftElectionNode {
public:
 using Send=std::function<void(const RaftRpc&)>;
 RaftElectionNode(int id,int cluster_size,std::string hard_state_path,std::uint64_t random_seed,Send send);
 int id()const{return id_;} RaftRole role()const{return role_;}
 std::uint64_t term()const{return term_;} int voted_for()const{return voted_for_;}
 void tick(); void receive(const RaftRpc& rpc);
private:
 void begin_election(); void become_follower(std::uint64_t higher_term);
 void reset_timer(); void persist(std::uint64_t new_term,int vote); void broadcast_heartbeat();
 int id_,cluster_size_,voted_for_=-1,elapsed_=0,timeout_=0,votes_=0;
 std::uint64_t term_=0,rng_; RaftRole role_=RaftRole::Follower;
 std::string path_; Send send_; std::vector<bool> counted_;
};
class ElectionSimulator {
public:
 explicit ElectionSimulator(std::uint64_t seed,int size=3); ~ElectionSimulator();
 ElectionSimulator(const ElectionSimulator&)=delete; ElectionSimulator& operator=(const ElectionSimulator&)=delete;
 void step(int ticks=1); void block(int a,int b,bool value=true); void stop(int id); void restart(int id);
 void set_drop_every(std::uint64_t n){drop_every_=n;}
 const RaftElectionNode& node(int id)const; int leaders()const;
 std::uint64_t now()const{return now_;}
private:
 struct Pending{std::uint64_t when,order;RaftRpc rpc;};
 void enqueue(const RaftRpc& rpc);
 std::unique_ptr<RaftElectionNode> make_node(int id);
 std::vector<std::unique_ptr<RaftElectionNode>> nodes_;
 std::vector<std::string> paths_;
 std::vector<std::vector<bool>> blocked_;
 std::vector<Pending> pending_;
 std::uint64_t seed_,now_=0,order_=0,drop_every_=0,sent_=0;
};
}
