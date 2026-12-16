#pragma once
#include <cstdint>
#include <string>

namespace tickraft {
// Length-prefixed TCP messages. All payloads are binary-safe, with a 1 MiB limit.
constexpr std::uint32_t kMaxTcpFrame = 1024 * 1024;
void send_frame(int fd, const std::string& payload);
// false means clean EOF before a new frame; truncated frames throw.
bool recv_frame(int fd, std::string& payload);

class TcpListener {
public:
 explicit TcpListener(std::uint16_t port = 0);
 ~TcpListener();
 TcpListener(const TcpListener&) = delete;
 TcpListener& operator=(const TcpListener&) = delete;
 int accept_one() const;
 int native_handle() const noexcept {return fd_;}
 std::uint16_t port() const noexcept { return port_; }
private:
 int fd_ = -1;
 std::uint16_t port_ = 0;
};
// Connects to loopback only; caller owns the returned socket descriptor.
int connect_loopback(std::uint16_t port);
}
