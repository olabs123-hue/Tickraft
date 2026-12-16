#pragma once
#include <chrono>
#include <cstdint>
#include <random>
#include <stdexcept>

namespace tickraft {
// Independent bounded jitter for each election deadline.
// Injecting a seed makes the schedule reproducible in tests.
class ElectionTimeout {
public:
 explicit ElectionTimeout(std::uint64_t seed,
                          std::uint32_t minimum_ms=350,
                          std::uint32_t maximum_ms=750)
  :engine_(seed),distribution_(minimum_ms,maximum_ms>=minimum_ms?maximum_ms:minimum_ms){
  if(minimum_ms==0||maximum_ms<minimum_ms)
   throw std::invalid_argument("invalid election timeout range");
 }
 std::chrono::milliseconds next(){
  return std::chrono::milliseconds(distribution_(engine_));
 }
private:
 std::mt19937_64 engine_;
 std::uniform_int_distribution<std::uint32_t> distribution_;
};
}
