#pragma once
#include "tickraft/raft_rpc.hpp"
#include <cstdint>
#include <string>
#include <vector>
namespace tickraft {
// Single persistent follower-side Raft state machine. A caller serializes access.
class PersistentRaftReplica {
public:
 explicit PersistentRaftReplica(std::string path, std::uint64_t cluster_size=3);
 VoteResponse on_vote(const VoteRequest& request);
 AppendResponse on_append(const AppendRequest& request);
 std::uint64_t term() const {return term_;}
 std::int64_t voted_for() const {return voted_for_;}
 std::uint64_t commit_index() const {return commit_;}
 const std::vector<RpcEntry>& entries() const {return entries_;}
private:
 void save() const;
 std::string path_;
 std::uint64_t cluster_size_,term_=0,commit_=0;
 std::int64_t voted_for_=-1;
 std::vector<RpcEntry> entries_;
};
}
