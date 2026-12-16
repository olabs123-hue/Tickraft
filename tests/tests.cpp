#include "tickraft/protocol.hpp"
#include "tickraft/feed.hpp"
#include "tickraft/wal.hpp"
#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>
#include <unistd.h>
using namespace tickraft;
#define CHECK(e) do{if(!(e))throw std::runtime_error(std::string("CHECK failed: ")+ #e +" line "+std::to_string(__LINE__));}while(0)
template<typename F> void throws(F f){bool did=false;try{f();}catch(const std::exception&){did=true;}CHECK(did);}
std::string unique_path(){char p[]="/tmp/tickraft-wal-XXXXXX";int fd=mkstemp(p);CHECK(fd>=0);close(fd);return p;}
void test_crc(){const std::string s="123456789";CHECK(crc32(reinterpret_cast<const std::uint8_t*>(s.data()),s.size())==0xcbf43926U);}
void test_roundtrip(){for(int i=1;i<=4;++i){Message m{static_cast<MessageType>(i),42,{0,255,128,10}};CHECK(decode(encode(m))==m);}}
void test_bad_frames(){Message m{MessageType::Add,1,{1,2,3}};auto b=encode(m);b[14]^=1;throws([&]{decode(b);});b=encode(m);b[2]=2;throws([&]{decode(b);});b=encode(m);b.pop_back();throws([&]{decode(b);});b=encode(m);b[3]=99;throws([&]{decode(b);});throws([]{encode({MessageType::Add,0,{}});});}
void test_seeded(){auto a=generate_seeded_feed(97,100),b=generate_seeded_feed(97,100);CHECK(a==b);CHECK(a!=generate_seeded_feed(98,100));CHECK(a.front().sequence==1&&a.back().sequence==100);}
void test_gap_and_replay(){std::vector<std::uint64_t> delivered;std::vector<std::pair<std::uint64_t,std::uint64_t>> gaps;FeedHandler f(1,[&](auto a,auto b){gaps.emplace_back(a,b);},[&](const Message&m){delivered.push_back(m.sequence);});auto feed=generate_seeded_feed(4,5);f.ingest(feed[0]);f.ingest(feed[3]);f.ingest(feed[3]);CHECK(f.buffered()==1&&gaps.size()==1&&gaps[0].first==2&&gaps[0].second==3);f.ingest(feed[1]);f.ingest(feed[2]);f.ingest(feed[4]);f.ingest(feed[1]);CHECK((delivered==std::vector<std::uint64_t>{1,2,3,4,5}));CHECK(f.next_sequence()==6);}
void test_bounded(){FeedHandler f(1,[](auto,auto){},[](const Message&){},2);auto a=generate_seeded_feed(2,5);f.ingest(a[2]);f.ingest(a[3]);throws([&]{f.ingest(a[4]);});}
void test_wal_reopen(){auto path=unique_path();auto feed=generate_seeded_feed(44,12);{WriteAheadLog w(path);for(const auto&m:feed)w.append(m);} {WriteAheadLog w(path);CHECK(w.recover()==feed);}std::remove(path.c_str());}
void test_wal_torn_tail(){auto path=unique_path();auto feed=generate_seeded_feed(22,2);{WriteAheadLog w(path);w.append(feed[0]);w.append(feed[1]);}auto file_size=[](const std::string& p){std::ifstream i(p,std::ios::binary|std::ios::ate);return static_cast<off_t>(i.tellg());};auto orig=file_size(path);CHECK(::truncate(path.c_str(),orig-5)==0);{WriteAheadLog w(path);auto recovered=w.recover();CHECK(recovered.size()==1&&recovered[0]==feed[0]);w.append(feed[1]);CHECK(w.recover()==feed);}std::remove(path.c_str());}
void test_wal_corruption(){auto path=unique_path();Message m{MessageType::Trade,9,{7,8,9}};{WriteAheadLog w(path);w.append(m);} {std::fstream f(path,std::ios::in|std::ios::out|std::ios::binary);f.seekp(4+14);char b=1;f.write(&b,1);} {WriteAheadLog w(path);throws([&]{w.recover();});}std::remove(path.c_str());}
void test_wal_header_tail(){auto path=unique_path();auto feed=generate_seeded_feed(13,1);{WriteAheadLog w(path);w.append(feed[0]);} {std::ofstream f(path,std::ios::app|std::ios::binary);char c=0;f.write(&c,1);} {WriteAheadLog w(path);CHECK(w.recover()==feed);CHECK(w.recover()==feed);}std::remove(path.c_str());}
int main(){struct Test{const char*name;void(*fn)();};std::vector<Test> tests={{"CRC32 standard vector",test_crc},{"binary protocol roundtrip",test_roundtrip},{"invalid frame rejection",test_bad_frames},{"deterministic generator",test_seeded},{"gap buffering and replay request",test_gap_and_replay},{"bounded reorder buffer",test_bounded},{"durable WAL restart",test_wal_reopen},{"torn WAL tail recovery",test_wal_torn_tail},{"WAL corruption detection",test_wal_corruption},{"trailing partial header",test_wal_header_tail}};int passed=0;for(const auto&t:tests){try{t.fn();++passed;std::cout<<"PASS "<<t.name<<'\n';}catch(const std::exception&e){std::cerr<<"FAIL "<<t.name<<": "<<e.what()<<'\n';return 1;}}std::cout<<passed<<"/"<<tests.size()<<" passed\n";return 0;}
