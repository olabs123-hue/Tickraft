#pragma once
#include <cstdint>
#include <string>
#include <variant>
#include <vector>
namespace tickraft {
struct VoteRequest {
 std::uint64_t term=0,candidate_id=0,last_log_index=0,last_log_term=0;
 bool operator==(const VoteRequest& o)const{return term==o.term&&candidate_id==o.candidate_id&&last_log_index==o.last_log_index&&last_log_term==o.last_log_term;}
};
struct VoteResponse {
 std::uint64_t term=0;bool granted=false;
 bool operator==(const VoteResponse& o)const{return term==o.term&&granted==o.granted;}
};
struct RpcEntry {
 std::uint64_t term=0;std::string data;
 bool operator==(const RpcEntry& o)const{return term==o.term&&data==o.data;}
};
struct AppendRequest {
 std::uint64_t term=0,leader_id=0,prev_log_index=0,prev_log_term=0,leader_commit=0;
 std::vector<RpcEntry> entries;
 bool operator==(const AppendRequest& o)const{return term==o.term&&leader_id==o.leader_id&&prev_log_index==o.prev_log_index&&prev_log_term==o.prev_log_term&&leader_commit==o.leader_commit&&entries==o.entries;}
};
struct AppendResponse {
 std::uint64_t term=0,match_index=0;bool success=false;
 bool operator==(const AppendResponse& o)const{return term==o.term&&match_index==o.match_index&&success==o.success;}
};
using WireRaftRpc=std::variant<VoteRequest,VoteResponse,AppendRequest,AppendResponse>;
std::string encode_raft_rpc(const WireRaftRpc& msg);
WireRaftRpc decode_raft_rpc(const std::string& bytes);
}
