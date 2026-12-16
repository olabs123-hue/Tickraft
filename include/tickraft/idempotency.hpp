#pragma once
#include "tickraft/raft_rpc.hpp"
#include <cstdint>
#include <stdexcept>
#include <string>
#include <vector>

namespace tickraft {
// Envelope reserved for identified submissions. Legacy anonymous payloads
// are treated as opaque bytes unless they have an exact, valid envelope.
inline std::string identified_entry(const std::string& id,const std::string& data){
 if(id.empty()||id.size()>128||data.size()>65535||
    id.size()+data.size()+10>65535)
  throw std::length_error("identified Raft entry size");
 std::string result="TID2";
 result.push_back(static_cast<char>(id.size()));
 result.push_back(static_cast<char>((data.size()>>24)&255));
 result.push_back(static_cast<char>((data.size()>>16)&255));
 result.push_back(static_cast<char>((data.size()>>8)&255));
 result.push_back(static_cast<char>(data.size()&255));
 result+=id;result+=data;
 return result;
}
inline bool decode_identified_entry(const std::string& data,std::string& id,
                                    std::string& payload){
 if(data.size()<9||data.compare(0,4,"TID2")!=0)return false;
 const auto id_len=static_cast<unsigned char>(data[4]);
 const std::size_t len=(static_cast<std::size_t>(static_cast<unsigned char>(data[5]))<<24)|
                       (static_cast<std::size_t>(static_cast<unsigned char>(data[6]))<<16)|
                       (static_cast<std::size_t>(static_cast<unsigned char>(data[7]))<<8)|
                        static_cast<unsigned char>(data[8]);
 if(id_len==0||id_len>128||data.size()!=9+id_len+len)return false;
 id=data.substr(9,id_len);
 payload=data.substr(9+id_len,len);
 return true;
}
// Identified envelopes and term barriers occupy a reserved internal namespace.
// Anonymous client submissions must not create these bytes directly.
inline const std::string& internal_term_barrier(){
 static const std::string barrier=std::string("\0TRB2:term-barrier",18);
 return barrier;
}
inline bool reserved_internal_payload(const std::string& data){
 if(data==internal_term_barrier())return true;
 std::string id,payload;
 return decode_identified_entry(data,id,payload);
}
struct RequestMatch {
 std::uint64_t index=0;
 bool same_payload=false;
};
// Scans full log, including uncommitted entries, avoiding appending the same
// ID twice while the corresponding uncommitted suffix remains present.
inline RequestMatch find_request(const std::vector<RpcEntry>& entries,
                                const std::string& id,const std::string& payload){
 for(std::size_t i=0;i<entries.size();++i){
  std::string existing_id,existing_payload;
  if(decode_identified_entry(entries[i].data,existing_id,existing_payload)&&existing_id==id)
   return {static_cast<std::uint64_t>(i+1),existing_payload==payload};
 }
 return {};
}
}
