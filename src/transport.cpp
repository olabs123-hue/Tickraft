#include "tickraft/transport.hpp"
#include <arpa/inet.h>
#include <cerrno>
#include <cstring>
#include <netinet/in.h>
#include <stdexcept>
#include <system_error>
#include <sys/socket.h>
#include <unistd.h>

namespace tickraft {
namespace {
[[noreturn]] void fail(const char* op) { throw std::system_error(errno, std::generic_category(), op); }
void send_all(int fd, const char* data, std::size_t length) {
 while (length) {
  const auto n = ::send(fd, data, length, MSG_NOSIGNAL);
  if (n < 0 && errno == EINTR) continue;
  if (n <= 0) fail("send TCP frame");
  data += n;
  length -= static_cast<std::size_t>(n);
 }
}
// Returns false only for clean EOF at the start of a frame.
bool read_exact(int fd, char* data, std::size_t length, bool allow_eof) {
 std::size_t read = 0;
 while (read < length) {
  const auto n = ::recv(fd, data + read, length - read, 0);
  if (n < 0 && errno == EINTR) continue;
  if (n < 0) fail("recv TCP frame");
  if (n == 0) {
   if (read == 0 && allow_eof) return false;
   throw std::runtime_error("truncated TCP frame");
  }
  read += static_cast<std::size_t>(n);
 }
 return true;
}
}
void send_frame(int fd, const std::string& payload) {
 if (payload.size() > kMaxTcpFrame) throw std::length_error("TCP frame too large");
 const auto len = static_cast<std::uint32_t>(payload.size());
 char header[4] = {static_cast<char>(len >> 24), static_cast<char>(len >> 16),
                   static_cast<char>(len >> 8), static_cast<char>(len)};
 send_all(fd, header, 4);
 if (!payload.empty()) send_all(fd, payload.data(), payload.size());
}
bool recv_frame(int fd, std::string& payload) {
 char header[4];
 if (!read_exact(fd, header, 4, true)) return false;
 const auto len = (static_cast<std::uint32_t>(static_cast<unsigned char>(header[0])) << 24) |
                  (static_cast<std::uint32_t>(static_cast<unsigned char>(header[1])) << 16) |
                  (static_cast<std::uint32_t>(static_cast<unsigned char>(header[2])) << 8) |
                  static_cast<std::uint32_t>(static_cast<unsigned char>(header[3]));
 if (len > kMaxTcpFrame) throw std::length_error("received oversized TCP frame");
 std::string result(len, '\0');
 if (len) read_exact(fd, &result[0], len, false);
 payload = std::move(result);
 return true;
}
TcpListener::TcpListener(std::uint16_t port) {
 fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
 if (fd_ < 0) fail("create listening socket");
 try {
  const int reuse = 1;
  if (::setsockopt(fd_, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) < 0) fail("setsockopt");
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = htons(port);
  if (::bind(fd_, reinterpret_cast<sockaddr*>(&address), sizeof(address)) < 0) fail("bind loopback");
  if (::listen(fd_, 16) < 0) fail("listen");
  socklen_t length = sizeof(address);
  if (::getsockname(fd_, reinterpret_cast<sockaddr*>(&address), &length) < 0) fail("getsockname");
  port_ = ntohs(address.sin_port);
 } catch (...) { ::close(fd_); fd_ = -1; throw; }
}
TcpListener::~TcpListener() { if (fd_ >= 0) ::close(fd_); }
int TcpListener::accept_one() const {
 for (;;) {
  const int fd = ::accept(fd_, nullptr, nullptr);
  if (fd >= 0) return fd;
  if (errno != EINTR) fail("accept");
 }
}
int connect_loopback(std::uint16_t port) {
 int fd = ::socket(AF_INET, SOCK_STREAM, 0);
 if (fd < 0) fail("create client socket");
 sockaddr_in addr{};
 addr.sin_family = AF_INET;
 addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
 addr.sin_port = htons(port);
 if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
  const auto error = errno;
  ::close(fd);
  errno = error;
  fail("connect loopback");
 }
 return fd;
}
}
