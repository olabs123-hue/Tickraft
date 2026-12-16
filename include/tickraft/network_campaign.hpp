#pragma once
#include "tickraft/network_replica.hpp"
#include <cstdint>
#include <vector>
namespace tickraft {
// A manually invoked, synchronous TCP election/heartbeat driver.
// All peers are loopback endpoints. Not a timer-driven Raft runtime.
class NetworkCampaign {
public:
 NetworkCampaign(PersistentRaftReplica& self,std::uint64_t id,
                 std::vector<std::uint16_t> ports);
 bool elect();
 bool heartbeat();
 bool leader()const{return leader_ && term_==self_.term();}
private:
 WireRaftRpc exchange(std::size_t peer,const WireRaftRpc& rpc);
 PersistentRaftReplica& self_;
 std::uint64_t id_,term_=0;
 std::vector<std::uint16_t> ports_;
 bool leader_=false;
};
}
