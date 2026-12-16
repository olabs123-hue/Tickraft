#!/usr/bin/env python3
"""M8 monitoring: validate normal and fault alert classifications."""
import socket
import struct
import sys
import threading
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from monitor_cluster import assess, gateway_subscription_healthy


def state(term=2, commit=4, leader=False, count=4):
    return dict(term=term, commit=commit, leader=leader, count=count)


def main():
    healthy = {0: state(leader=True), 1: state(), 2: state()}
    result = assess(healthy, True)
    assert result["status"] == "OK" and not result["alerts"]
    assert result["nodes_reachable"] == 3 and result["leader_claims"] == [0]
    cases = [
        ({0: None, 1: None, 2: state()}, True,
         {"RAFT_QUORUM_UNREACHABLE", "NODE_UNREACHABLE", "NO_REPORTED_LEADER"}),
        ({0: state(leader=True), 1: state(leader=True), 2: state()}, True,
         {"MULTIPLE_REPORTED_LEADERS"}),
        ({0: state(), 1: state(), 2: state()}, True,
         {"NO_REPORTED_LEADER"}),
        ({0: state(leader=True), 1: state(commit=0), 2: state()}, True,
         {"COMMIT_INDEX_LAG"}),
        (healthy, False, {"STREAM_GATEWAY_UNREACHABLE"}),
        ({0: state(leader=True), 1: None, 2: state()}, True,
         {"NODE_UNREACHABLE"}),
    ]
    for states, gateway_ok, expected in cases:
        monitored = assess(states, gateway_ok)
        assert monitored["status"] == "ALERT"
        assert set(monitored["alerts"]) == expected, monitored
    # A TCP listener that accepts connections but cannot speak the
    # snapshot protocol must not count as a healthy subscriber gateway.
    functionally_bad = assess(healthy, True, subscription_ok=False)
    assert functionally_bad["alerts"] == ["STREAM_GATEWAY_SUBSCRIPTION_FAILED"]
    assert functionally_bad["gateway_tcp_reachable"] is True
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        port = listener.getsockname()[1]
        def malformed_gateway():
            connection, _ = listener.accept()
            with connection:
                connection.settimeout(2)
                connection.recv(128)
                connection.sendall(struct.pack(">I", 6) + b"BADRPC")
        thread = threading.Thread(target=malformed_gateway, daemon=True)
        thread.start()
        assert not gateway_subscription_healthy(port, timeout=2)
        thread.join(timeout=3)
        assert not thread.is_alive()
    # Expected short-lived follower replication difference is tolerated.
    assert assess({0: state(leader=True), 1: state(commit=2), 2: state()},
                  True, max_lag=2)["status"] == "OK"
    try:
        assess(healthy, True, -1)
    except ValueError:
        pass
    else:
        raise AssertionError("negative lag threshold was accepted")
    print("PASS M8 operational alerts: quorum loss, split leadership claims, "
          "missing leader, commit lag, gateway outage, and transient tolerance")


if __name__ == "__main__":
    main()
