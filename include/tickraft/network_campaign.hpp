#pragma once
#include "tickraft/network_replica.hpp"
#include <cstdint>
#include <vector>
#include <utility>
namespace tickraft {
// A manually invoked, synchronous TCP election/heartbeat driver.
// All peers are loopback endpoints. Not a timer-driven Raft runtime.
class NetworkCampaign {
public:
 NetworkCampaign(PersistentRaftReplica& self,std::uint64_t id,
                 std::vector<std::uint16_t> ports);
 bool elect();
 bool heartbeat();
 // Append locally then replicate; returns true only after majority acknowledgement.
 bool propose(const std::string& data);
 // Idempotent within retained log history. Result is {committed, original index}.
 std::pair<bool,std::uint64_t> propose_identified(const std::string& request_id,
                                                   const std::string& data);
 bool leader()const{return leader_ && term_==self_.term();}
 void step_down()noexcept{leader_=false;}
private:
 WireRaftRpc exchange(std::size_t peer,const WireRaftRpc& rpc);
 bool synchronize_peer(std::size_t peer);
 PersistentRaftReplica& self_;
 std::uint64_t id_,term_=0;
 std::vector<std::uint16_t> ports_;
 bool leader_=false;
};
}
