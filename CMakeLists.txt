cmake_minimum_required(VERSION 3.16)
project(TickRaft VERSION 0.1 LANGUAGES CXX)
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
add_library(tickraft STATIC src/protocol.cpp src/feed.cpp src/wal.cpp src/raft.cpp src/replication.cpp src/transport.cpp src/raft_rpc.cpp src/network_replica.cpp src/network_campaign.cpp)
target_include_directories(tickraft PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_compile_options(tickraft PRIVATE -Wall -Wextra -Wpedantic -Werror)
add_executable(tickraft_tests tests/tests.cpp)
target_link_libraries(tickraft_tests PRIVATE tickraft)
target_compile_options(tickraft_tests PRIVATE -Wall -Wextra -Wpedantic -Werror)
enable_testing()
add_test(NAME tickraft_tests COMMAND tickraft_tests)

add_executable(tickraft_raft_tests tests/raft_tests.cpp)
target_link_libraries(tickraft_raft_tests PRIVATE tickraft)
target_compile_options(tickraft_raft_tests PRIVATE -Wall -Wextra -Wpedantic -Werror)
add_test(NAME raft_election_tests COMMAND tickraft_raft_tests)
add_executable(tickraft_replication_tests tests/replication_tests.cpp)
target_link_libraries(tickraft_replication_tests PRIVATE tickraft)
target_compile_options(tickraft_replication_tests PRIVATE -Wall -Wextra -Wpedantic -Werror)
add_test(NAME raft_replication_tests COMMAND tickraft_replication_tests)

find_package(Threads REQUIRED)
add_executable(tickraft_transport_tests tests/transport_tests.cpp)
target_link_libraries(tickraft_transport_tests PRIVATE tickraft Threads::Threads)
target_compile_options(tickraft_transport_tests PRIVATE -Wall -Wextra -Wpedantic -Werror)
add_test(NAME tcp_transport_tests COMMAND tickraft_transport_tests)

add_executable(tickraft_raft_rpc_tests tests/raft_rpc_tests.cpp)
target_link_libraries(tickraft_raft_rpc_tests PRIVATE tickraft)
target_compile_options(tickraft_raft_rpc_tests PRIVATE -Wall -Wextra -Wpedantic -Werror)
add_test(NAME raft_rpc_tests COMMAND tickraft_raft_rpc_tests)

add_executable(tickraft_network_replica_tests tests/network_replica_tests.cpp)
target_link_libraries(tickraft_network_replica_tests PRIVATE tickraft)
target_compile_options(tickraft_network_replica_tests PRIVATE -Wall -Wextra -Wpedantic -Werror)
add_test(NAME network_replica_tests COMMAND tickraft_network_replica_tests)

add_executable(tickraft_candidate_tests tests/candidate_tests.cpp)
target_link_libraries(tickraft_candidate_tests PRIVATE tickraft)
target_compile_options(tickraft_candidate_tests PRIVATE -Wall -Wextra -Wpedantic -Werror)
add_test(NAME raft_candidate_tests COMMAND tickraft_candidate_tests)

add_executable(tickraft_node src/node_main.cpp)
target_link_libraries(tickraft_node PRIVATE tickraft Threads::Threads)
target_compile_options(tickraft_node PRIVATE -Wall -Wextra -Wpedantic -Werror)

add_executable(tickraft_node_process_tests tests/node_process_tests.cpp)
target_link_libraries(tickraft_node_process_tests PRIVATE tickraft Threads::Threads)
target_compile_options(tickraft_node_process_tests PRIVATE -Wall -Wextra -Wpedantic -Werror)
add_test(NAME raft_node_process_tests COMMAND tickraft_node_process_tests $<TARGET_FILE:tickraft_node>)

add_executable(tickraft_network_campaign_tests tests/network_campaign_tests.cpp)
target_link_libraries(tickraft_network_campaign_tests PRIVATE tickraft Threads::Threads)
target_compile_options(tickraft_network_campaign_tests PRIVATE -Wall -Wextra -Wpedantic -Werror)
add_test(NAME network_campaign_tests COMMAND tickraft_network_campaign_tests $<TARGET_FILE:tickraft_node>)

add_executable(tickraft_auto_node src/auto_node_main.cpp)
target_link_libraries(tickraft_auto_node PRIVATE tickraft Threads::Threads)
target_compile_options(tickraft_auto_node PRIVATE -Wall -Wextra -Wpedantic -Werror)

find_package(Python3 COMPONENTS Interpreter REQUIRED)
add_test(NAME automatic_leader_failover
         COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/auto_cluster_test.py $<TARGET_FILE:tickraft_auto_node>)
set_tests_properties(automatic_leader_failover PROPERTIES TIMEOUT 30)

add_test(NAME client_commit_survives_failover
         COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/client_failover_test.py $<TARGET_FILE:tickraft_auto_node>)
set_tests_properties(client_commit_survives_failover PROPERTIES TIMEOUT 40)

add_executable(tickraft_election_timer_tests tests/election_timer_tests.cpp)
target_link_libraries(tickraft_election_timer_tests PRIVATE tickraft)
target_compile_options(tickraft_election_timer_tests PRIVATE -Wall -Wextra -Wpedantic -Werror)
add_test(NAME randomized_election_timer_tests COMMAND tickraft_election_timer_tests)

add_test(NAME repeated_network_failover_trials
         COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/repeated_failover_test.py $<TARGET_FILE:tickraft_auto_node>)
set_tests_properties(repeated_network_failover_trials PROPERTIES TIMEOUT 90)

add_test(NAME raft_partition_healing
         COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/partition_healing_test.py $<TARGET_FILE:tickraft_auto_node>)
set_tests_properties(raft_partition_healing PROPERTIES TIMEOUT 65)

add_executable(tickraft_packet_drop_tests tests/packet_drop_tests.cpp)
target_link_libraries(tickraft_packet_drop_tests PRIVATE tickraft)
target_compile_options(tickraft_packet_drop_tests PRIVATE -Wall -Wextra -Wpedantic -Werror)
add_test(NAME deterministic_packet_drop_tests COMMAND tickraft_packet_drop_tests)

add_test(NAME quorum_commit_with_packet_loss
         COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/packet_drop_test.py $<TARGET_FILE:tickraft_auto_node>)
set_tests_properties(quorum_commit_with_packet_loss PROPERTIES TIMEOUT 45)

add_test(NAME concurrent_client_committed_history
         COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/concurrent_clients_test.py $<TARGET_FILE:tickraft_auto_node>)
set_tests_properties(concurrent_client_committed_history PROPERTIES TIMEOUT 55)

add_test(NAME identified_client_retry_failover
         COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/idempotency_failover_test.py $<TARGET_FILE:tickraft_auto_node>)
set_tests_properties(identified_client_retry_failover PROPERTIES TIMEOUT 55)

add_executable(tickraft_idempotency_tests tests/idempotency_tests.cpp)
target_link_libraries(tickraft_idempotency_tests PRIVATE tickraft)
target_compile_options(tickraft_idempotency_tests PRIVATE -Wall -Wextra -Wpedantic -Werror)
add_test(NAME identified_log_envelope_tests COMMAND tickraft_idempotency_tests)

add_executable(tickraft_older_term_retry_tests tests/older_term_retry_tests.cpp)
target_link_libraries(tickraft_older_term_retry_tests PRIVATE tickraft Threads::Threads)
target_compile_options(tickraft_older_term_retry_tests PRIVATE -Wall -Wextra -Wpedantic -Werror)
add_test(NAME older_term_identified_retry
         COMMAND tickraft_older_term_retry_tests $<TARGET_FILE:tickraft_node>)

add_executable(tickraft_cross_leader_retry_tests tests/cross_leader_retry_tests.cpp)
target_link_libraries(tickraft_cross_leader_retry_tests PRIVATE tickraft Threads::Threads)
target_compile_options(tickraft_cross_leader_retry_tests PRIVATE -Wall -Wextra -Wpedantic -Werror)
add_test(NAME cross_leader_ambiguous_retry
         COMMAND tickraft_cross_leader_retry_tests $<TARGET_FILE:tickraft_node>)

add_executable(tickraft_overwritten_retry_tests tests/overwritten_retry_tests.cpp)
target_link_libraries(tickraft_overwritten_retry_tests PRIVATE tickraft Threads::Threads)
target_compile_options(tickraft_overwritten_retry_tests PRIVATE -Wall -Wextra -Wpedantic -Werror)
add_test(NAME overwritten_uncommitted_retry
         COMMAND tickraft_overwritten_retry_tests $<TARGET_FILE:tickraft_node>)

add_test(NAME measured_leader_crash_recovery
         COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/scripts/benchmark_failover.py
                 $<TARGET_FILE:tickraft_auto_node> --trials 3)
set_tests_properties(measured_leader_crash_recovery PROPERTIES TIMEOUT 100)

add_executable(tickraft_subscriber_tests tests/subscriber_tests.cpp)
target_link_libraries(tickraft_subscriber_tests PRIVATE tickraft)
target_compile_options(tickraft_subscriber_tests PRIVATE -Wall -Wextra -Wpedantic -Werror)
add_test(NAME subscriber_snapshot_delta_resync COMMAND tickraft_subscriber_tests)

add_executable(tickraft_subscriber_rpc_tests tests/subscriber_rpc_tests.cpp)
target_link_libraries(tickraft_subscriber_rpc_tests PRIVATE tickraft)
target_compile_options(tickraft_subscriber_rpc_tests PRIVATE -Wall -Wextra -Wpedantic -Werror)
add_test(NAME subscriber_page_rpc_tests COMMAND tickraft_subscriber_rpc_tests)

add_test(NAME subscriber_three_node_tcp_pages
         COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/subscriber_network_test.py $<TARGET_FILE:tickraft_auto_node>)
set_tests_properties(subscriber_three_node_tcp_pages PROPERTIES TIMEOUT 65)

add_test(NAME persistent_subscriber_stream_failover
         COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/stream_gateway_test.py
                 $<TARGET_FILE:tickraft_auto_node>)
set_tests_properties(persistent_subscriber_stream_failover PROPERTIES TIMEOUT 80)

add_test(NAME subscriber_stream_backpressure_sockets
         COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/stream_backpressure_test.py)
set_tests_properties(subscriber_stream_backpressure_sockets PROPERTIES TIMEOUT 20)

add_test(NAME subscriber_slow_tcp_socket_isolation
         COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/stream_slow_socket_test.py)
set_tests_properties(subscriber_slow_tcp_socket_isolation PROPERTIES TIMEOUT 25)

add_test(NAME subscriber_fanout_benchmark_smoke
         COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/scripts/benchmark_subscribers.py
                 $<TARGET_FILE:tickraft_auto_node> --subscribers 1 2 --events 5 --interval-ms 40)
set_tests_properties(subscriber_fanout_benchmark_smoke PROPERTIES TIMEOUT 90)

add_test(NAME subscriber_eight_client_closed_loop_smoke
         COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/scripts/benchmark_subscribers.py
                 $<TARGET_FILE:tickraft_auto_node> --subscribers 8 --events 12 --interval-ms 0)
set_tests_properties(subscriber_eight_client_closed_loop_smoke PROPERTIES TIMEOUT 75)

add_test(NAME subscriber_scheduled_offered_load_smoke
         COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/scripts/benchmark_offered_load.py
                 $<TARGET_FILE:tickraft_auto_node> --subscribers 2 --rates 12 --events 8 --workers 2)
set_tests_properties(subscriber_scheduled_offered_load_smoke PROPERTIES TIMEOUT 55)

add_test(NAME measurement_acceptance_validation
         COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/measurement_acceptance_tests.py)
set_tests_properties(measurement_acceptance_validation PROPERTIES TIMEOUT 10)

add_test(NAME operational_monitor_alert_classification
         COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/monitor_cluster_tests.py)
set_tests_properties(operational_monitor_alert_classification PROPERTIES TIMEOUT 10)

add_test(NAME operational_monitor_live_outage_detection
         COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/monitor_live_test.py
                 $<TARGET_FILE:tickraft_auto_node>)
set_tests_properties(operational_monitor_live_outage_detection PROPERTIES TIMEOUT 55)

add_test(NAME operational_health_watch_alert_transitions
         COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/watch_cluster_tests.py)
set_tests_properties(operational_health_watch_alert_transitions PROPERTIES TIMEOUT 10)

add_test(NAME follower_wal_restart_catchup
         COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/follower_restart_catchup_test.py
                 $<TARGET_FILE:tickraft_auto_node>)
set_tests_properties(follower_wal_restart_catchup PROPERTIES TIMEOUT 65)

add_test(NAME subscriber_durable_checkpoint
         COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/subscriber_checkpoint_tests.py)
set_tests_properties(subscriber_durable_checkpoint PROPERTIES TIMEOUT 10)

add_test(NAME scheduled_benchmark_repeatability_summary
         COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/repeatability_summary_tests.py)
set_tests_properties(scheduled_benchmark_repeatability_summary PROPERTIES TIMEOUT 10)

add_test(NAME subscriber_checkpoint_tcp_resumption
         COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/subscriber_checkpoint_network_test.py)
set_tests_properties(subscriber_checkpoint_tcp_resumption PROPERTIES TIMEOUT 12)

add_test(NAME scheduled_load_idempotent_retry_regression
         COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/offered_load_retry_tests.py)
set_tests_properties(scheduled_load_idempotent_retry_regression PROPERTIES TIMEOUT 10)
