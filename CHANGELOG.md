# Changelog

All notable changes to keel. Dates are when the work landed on main.

## Unreleased

### Week 2 (2026-11-09 to 2026-11-15, finished 2026-11-29): segmented log and chunked, streamed snapshots

Added
- The log is kept in fixed-size segment files (64 MiB by default) under `wal/`, each with a checksummed header, an in-memory index of one `int` per entry, and recovery per segment: a torn tail is cut only in the last segment, and damage anywhere else stops the node. A data directory with the old single `log` file is moved into segments on first open.
- InstallSnapshot is sent in chunks of 1 MiB by default, each with its offset, a done flag and a CRC32C, with up to four in flight. A lost, corrupted or late chunk is resent from the last offset the follower confirmed.
- Snapshots are streamed: the state machine writes into the snapshot file and restores from it, the leader reads each chunk from the file, and the follower writes each chunk into a temporary file, so neither end holds a snapshot in memory. Stored snapshot files are reference counted, so a transfer can finish reading a snapshot that has since been replaced.
- Simulator faults on snapshot transfers: chunks lost, held back or corrupted, and crashes of the leader or the follower mid-transfer. They run in every simulation test and in the 10,000 seeds CI runs.
- `./gradlew logBenchmark` times compaction and catch-up for 1, 4 and 16 GiB logs in a 256 MiB heap (bench/RESULTS.md).
- An end-to-end test, `./gradlew largeTest`, with a CI job of its own: three nodes run in one 256 MiB heap and a follower is wiped under load. The server that replaces it catches up from a 4 GiB snapshot, and every write succeeds.

Changed
- Compaction deletes the segments a snapshot covers instead of rewriting the log. The deletions run on a thread of their own, so a compaction pauses the node for 3 to 8 ms at any log size, down from 0.5 s, 2.2 s and 9.3 s at 1, 4 and 16 GiB.
- Both storage limits are gone: the log rewrite after every snapshot, and the 256 MiB cap on a snapshot that had to fit in one message.

Fixed
- A node that was not a voter in its own configuration renewed a silent leader's lease each time its election timer fired, and so ignored the votes another member needed (#83).

### Week 1 (2026-11-02 to 2026-11-08, finished 2026-11-21): leadership transfer, graceful handoff and richer simulator faults

Added
- Leadership transfer (Raft thesis section 3.10): a `TimeoutNow` message; the leader stops taking proposals, catches the target up, sends `TimeoutNow`, and gives up after one election timeout.
- `POST /v1/leader[?to=<id>]`, behind the admin token, which answers with the new leader and term once it has taken over.
- Graceful handoff on SIGTERM: a leader hands over to the most caught-up voter before it closes its HTTP and peer ports, so a rolling restart neither waits out an election timeout nor fails a write.
- Simulator faults: one-way partitions; per-node disk latency, stalls and fsync failures; random leadership transfers and graceful shutdowns. All of them run in every simulation test and in the 10,000 seeds CI runs.
- `sim/Shrinker.java`: replays a failing seed while removing faults and client steps by delta debugging, and prints the minimal schedule and the command that replays it.
- `./gradlew linearizabilityBenchmark`, which times the old and new checkers in JVMs of their own and says whether the new checker's 100,000-operation rows are within the old search's 10,000-operation time.
- `examples/demo.sh` transfers leadership and restarts the leader with SIGTERM under load, and fails unless every write succeeds and reads back.

Changed
- The linearizability checker checks histories ten times longer in the same time: P-compositionality partitioning by key, state hashing, an early cut-off on unanswered operations, a forward pass without a stack, parallel stretches between pins, and per-key setup kept in arrays. 100,000-operation histories now check within the old search's time for 10,000.

Fixed
- A leader paused in an fsync could serve a stale lease read (#77).
