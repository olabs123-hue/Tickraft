# Binary feed protocol v1

All integers use network byte order (big-endian). Each encoded frame contains:

| Field | Size | Encoding |
| --- | ---: | --- |
| magic | 2 bytes | 0x544B (TK) |
| version | 1 byte | 1 |
| type | 1 byte | Add=1, Cancel=2, Trade=3, Snapshot=4 |
| payload length | 2 bytes | unsigned, max 65535 |
| feed sequence | 8 bytes | unsigned, positive |
| payload | variable | opaque bytes in v1 |
| CRC32 | 4 bytes | standard IEEE CRC32 over all preceding frame bytes |

Minimum frame size: **18 bytes**. Decode rejects magic, version, type, length, sequence and CRC errors.

## Feed semantics

- Expected sequence starts at 1 unless configured otherwise.
- Old or duplicate sequences are ignored.
- An ahead-of-expected frame is buffered and triggers a callback requesting the inclusive missing sequence range.
- When a missing frame arrives, deliver it, followed by contiguous buffered frames, strictly in feed order.
- Reorder buffer is capacity-limited; overflow raises a resync-required error. No network replay service is implemented yet.
- Each feed has its own sequence; these are **not** Raft log indexes.

The seeded generator deterministically generates small synthetic messages. Tests can inject drops, swaps or duplicates. Configurable fault runners do not yet exist.
