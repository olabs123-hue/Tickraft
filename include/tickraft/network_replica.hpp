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
 // Persist an election term and self-vote before sending any RPCs.
 VoteRequest begin_election(std::uint64_t own_id);
 // Step down durably if a peer advertises a higher term.
 void observe_term(std::uint64_t term);
 // Stage an entry locally after a successful external quorum election.
 // These calls do not establish leadership or quorum by themselves.
 std::uint64_t append_as_leader(std::uint64_t own_id, const std::string& data);
 // Caller must verify majority replication and current-term commit rule.
 void commit_through(std::uint64_t index);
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
