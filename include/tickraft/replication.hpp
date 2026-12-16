#pragma once
#include <cstdint>
#include <memory>
#include <string>
#include <vector>
namespace tickraft {
struct LogEntry {
 std::uint64_t term=0;
 std::string data;
 bool operator==(const LogEntry& o) const {return term==o.term && data==o.data;}
};
class ReplicatedCluster {
public:
 explicit ReplicatedCluster(int size=3);
 ~ReplicatedCluster();
 ReplicatedCluster(const ReplicatedCluster&)=delete;
 ReplicatedCluster& operator=(const ReplicatedCluster&)=delete;
 bool elect(int candidate);
 bool propose(const std::string& data);
 void synchronize();
 void isolate(int a,int b,bool on=true);
 void stop(int id);
 void restart(int id);
 int leader() const {return leader_;}
 std::size_t log_size(int id) const;
 std::uint64_t commit_index(int id) const;
 std::vector<LogEntry> committed(int id) const;
 std::vector<LogEntry> log(int id) const;
private:
 struct Node;
 bool connected(int a,int b) const;
 void replicate_one(int peer);
 void advance_commit();
 std::vector<std::unique_ptr<Node>> nodes_;
 std::vector<std::string> paths_;
 std::vector<std::vector<bool>> cut_;
 std::vector<std::size_t> next_,matched_;
 int leader_=-1;
};
}
