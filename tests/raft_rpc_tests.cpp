#include "tickraft/raft_rpc.hpp"
#include "tickraft/transport.hpp"
#include <functional>
#include <iostream>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <unistd.h>
#include <vector>
using namespace tickraft;
#define CHECK(x) do{if(!(x))throw std::runtime_error(std::string("failed: ")+#x+" line "+std::to_string(__LINE__));}while(0)
template<class T> void round_trip(const T& v){const auto wire=encode_raft_rpc(v);CHECK(std::get<T>(decode_raft_rpc(wire))==v);}
template<class F> void rejects(F f){bool thrown=false;try{f();}catch(const std::exception&){thrown=true;}CHECK(thrown);}
void vote(){round_trip(VoteRequest{5,2,99,4});round_trip(VoteResponse{5,true});round_trip(VoteResponse{6,false});}
void append(){round_trip(AppendRequest{7,1,42,6,35,{{7,std::string("a\0b",3)},{7,""}}});round_trip(AppendRequest{2,1,0,0,0,{}});round_trip(AppendResponse{7,44,true});round_trip(AppendResponse{8,0,false});}
void malformed(){auto b=encode_raft_rpc(VoteResponse{2,true});rejects([&]{decode_raft_rpc(b.substr(0,b.size()-1));});b[0]='X';rejects([&]{decode_raft_rpc(b);});b=encode_raft_rpc(VoteResponse{2,true});b[4]=2;rejects([&]{decode_raft_rpc(b);});b[5]=99;rejects([&]{decode_raft_rpc(b);});b=encode_raft_rpc(VoteResponse{2,true});b.back()=2;rejects([&]{decode_raft_rpc(b);});b=encode_raft_rpc(VoteRequest{1,2,3,4});b.push_back('x');rejects([&]{decode_raft_rpc(b);});}
void bounds(){rejects([]{encode_raft_rpc(AppendRequest{1,0,0,0,0,{{1,std::string(65536,'z')}}});});rejects([]{encode_raft_rpc(AppendRequest{1,0,0,0,0,std::vector<RpcEntry>(4097)});});auto b=encode_raft_rpc(AppendRequest{1,0,0,0,0,{}});b[46]=static_cast<char>(0x10);b[47]=static_cast<char>(0x01);rejects([&]{decode_raft_rpc(b);});}
void tcp_exchange(){int fds[2];CHECK(::socketpair(AF_UNIX,SOCK_STREAM,0,fds)==0);try{auto data=encode_raft_rpc(AppendRequest{9,1,2,8,2,{{9,"tick"}}});send_frame(fds[0],data);std::string received;CHECK(recv_frame(fds[1],received));CHECK(std::get<AppendRequest>(decode_raft_rpc(received)).entries[0].data=="tick");send_frame(fds[1],encode_raft_rpc(AppendResponse{9,3,true}));CHECK(recv_frame(fds[0],received));CHECK(std::get<AppendResponse>(decode_raft_rpc(received)).match_index==3);}catch(...){::close(fds[0]);::close(fds[1]);throw;}::close(fds[0]);::close(fds[1]);}
int main(){const std::vector<std::pair<std::string,std::function<void()>>> tests={{"vote messages",vote},{"append messages",append},{"invalid wire data",malformed},{"bounds",bounds},{"TCP framed RPC",tcp_exchange}};for(const auto& t:tests){try{t.second();std::cout<<"PASS "<<t.first<<'\n';}catch(const std::exception& e){std::cerr<<"FAIL "<<t.first<<": "<<e.what()<<'\n';return 1;}}std::cout<<tests.size()<<"/"<<tests.size()<<" passed\n";}
