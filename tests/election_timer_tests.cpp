#include "tickraft/election_timer.hpp"
#include <iostream>
#include <stdexcept>
#include <string>
using namespace tickraft;
#define CHECK(x) do{if(!(x))throw std::runtime_error(std::string("failed ")+#x);}while(0)
int main(){
 try{
  ElectionTimeout first(42),repeat(42),other(43);
  bool distinct_seed=false,different_intervals=false;
  auto previous=first.next();
  CHECK(previous.count()>=350&&previous.count()<=750);
  CHECK(previous==repeat.next());
  if(previous!=other.next())distinct_seed=true;
  for(int i=0;i<1000;++i){
   auto next=first.next();
   CHECK(next.count()>=350&&next.count()<=750);
   CHECK(next==repeat.next());
   if(next!=previous)different_intervals=true;
   if(next!=other.next())distinct_seed=true;
   previous=next;
  }
  CHECK(distinct_seed&&different_intervals);
  ElectionTimeout fixed(1,550,550);
  CHECK(fixed.next().count()==550);
  bool rejected=false;
  try{ElectionTimeout invalid(1,900,500);(void)invalid;}catch(const std::invalid_argument&){rejected=true;}
  CHECK(rejected);
  std::cout<<"PASS election jitter range, determinism, variation, invalid bounds\n";
 }catch(const std::exception& e){std::cerr<<"FAIL "<<e.what()<<'\n';return 1;}
}
