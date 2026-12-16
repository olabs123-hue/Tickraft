"""Read TickRaft TRN1 persistent replica state to compare full committed histories."""
import struct
from pathlib import Path


def read_replica(path):
    data = Path(path).read_bytes()
    if len(data) < 36 or data[:4] != b"TRN1":
        raise AssertionError("invalid replica state header")
    term, vote_plus_one, committed, count = struct.unpack_from(">QQQQ", data, 4)
    if count > 100000 or committed > count:
        raise AssertionError("invalid replica state indexes")
    offset = 36
    entries = []
    for _ in range(count):
        if offset + 16 > len(data):
            raise AssertionError("truncated replica log entry")
        entry_term, length = struct.unpack_from(">QQ", data, offset)
        offset += 16
        if length > 65535 or offset + length > len(data):
            raise AssertionError("invalid replica log payload")
        entries.append((entry_term, data[offset:offset+length]))
        offset += length
    if offset != len(data):
        raise AssertionError("trailing replica state bytes")
    return {
        "term": term, "vote": vote_plus_one, "committed": committed,
        "entries": entries, "committed_history": entries[:committed],
    }


def assert_equal_committed_histories(paths, minimum_entries=1):
    replicas = [read_replica(path) for path in paths]
    histories = [replica["committed_history"] for replica in replicas]
    if any(len(history) < minimum_entries for history in histories):
        raise AssertionError("replica missing committed entries")
    if any(history != histories[0] for history in histories[1:]):
        raise AssertionError("full committed Raft histories diverged")
    return histories[0]
