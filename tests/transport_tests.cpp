#include "tickraft/transport.hpp"
#include <sys/socket.h>
#include <unistd.h>
#include <functional>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
using namespace tickraft;
#define CHECK(x) do { if (!(x)) throw std::runtime_error(std::string("failed: ") + #x); } while(0)
struct Socket { int fd; explicit Socket(int f) : fd(f) {} ~Socket() { if(fd >= 0) ::close(fd); } };
void framed_socketpair() {
 int pair[2]; CHECK(::socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0);
 Socket first(pair[0]), second(pair[1]);
 send_frame(first.fd, std::string("a\0b", 3)); send_frame(first.fd, ""); send_frame(first.fd, "third");
 std::string payload; CHECK(recv_frame(second.fd, payload) && payload == std::string("a\0b", 3));
 CHECK(recv_frame(second.fd, payload) && payload.empty());
 CHECK(recv_frame(second.fd, payload) && payload == "third");
 ::shutdown(first.fd, SHUT_WR); CHECK(!recv_frame(second.fd, payload));
}
void fragmented_frame() {
 int pair[2]; CHECK(::socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0);
 Socket first(pair[0]), second(pair[1]);
 const char a[] = {0, 0}; const char b[] = {0, 3, 'a', 'b', 'c'};
 CHECK(::write(first.fd, a, sizeof(a)) == 2);
 CHECK(::write(first.fd, b, sizeof(b)) == 5);
 std::string payload; CHECK(recv_frame(second.fd, payload) && payload == "abc");
}
void truncated_frame() {
 int pair[2]; CHECK(::socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0);
 Socket first(pair[0]), second(pair[1]);
 const char truncated[] = {0,0,0,4,'a'};
 CHECK(::write(first.fd, truncated, sizeof(truncated)) == 5);
 ::shutdown(first.fd, SHUT_WR);
 std::string payload; bool threw = false;
 try { recv_frame(second.fd, payload); } catch (const std::runtime_error&) { threw = true; }
 CHECK(threw);
}
void oversize_rejected() {
 int pair[2]; CHECK(::socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0);
 Socket first(pair[0]), second(pair[1]);
 bool threw = false;
 try { send_frame(first.fd, std::string(kMaxTcpFrame + 1, 'x')); } catch (const std::length_error&) { threw = true; }
 CHECK(threw);
 const char oversized[] = {0x00,0x10,0x00,0x01};
 CHECK(::write(first.fd, oversized, sizeof(oversized)) == 4);
 threw = false; std::string payload;
 try { recv_frame(second.fd, payload); } catch (const std::length_error&) { threw = true; }
 CHECK(threw);
}
void loopback_roundtrip() {
 TcpListener listener(0); CHECK(listener.port() != 0);
 std::thread server([&listener] {
  Socket peer(listener.accept_one());
  std::string input;
  if (!recv_frame(peer.fd, input) || input != "request") return;
  send_frame(peer.fd, "response");
 });
 Socket client(connect_loopback(listener.port()));
 send_frame(client.fd, "request");
 std::string result;
 CHECK(recv_frame(client.fd, result) && result == "response");
 server.join();
}
int main() {
 std::vector<std::pair<std::string, std::function<void()>>> tests = {
  {"framing and binary payload", framed_socketpair},
  {"fragmented reads", fragmented_frame},
  {"truncated frames", truncated_frame},
  {"oversize guard", oversize_rejected},
  {"TCP loopback exchange", loopback_roundtrip},
 };
 for (const auto& t : tests) { try { t.second(); std::cout << "PASS " << t.first << '\n'; }
  catch (const std::exception& e) { std::cerr << "FAIL " << t.first << ": " << e.what() << '\n'; return 1; } }
 std::cout << tests.size() << "/" << tests.size() << " passed\n";
}
