#pragma once
#include "tickraft/protocol.hpp"
#include <string>
#include <vector>
namespace tickraft {
class WriteAheadLog {
public:
 explicit WriteAheadLog(const std::string& path);
 ~WriteAheadLog();
 WriteAheadLog(const WriteAheadLog&)=delete;
 WriteAheadLog& operator=(const WriteAheadLog&)=delete;
 void append(const Message& m);
 std::vector<Message> recover(); // trims an incomplete trailing record
private:
 int fd_=-1;
};
}
