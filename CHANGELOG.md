# Changelog

All notable changes to keel. Dates are when the work landed on main.

## Unreleased

### Week 8 (2026-12-21 to 2026-12-27, finished 2027-01-02): versioned wire and disk formats with a rolling upgrade drill

Added
- The peer handshake negotiates a protocol version: the dialer offers the range it speaks and the listener picks the highest version both speak, inside the transcript both proofs cover. A node still talks to a node of the previous release (version 3) through its legacy hello, and `keel_peer_protocol_version` shows the version of each peer connection. Golden files pin both hellos and every message in every version, and `MessageCodecTest` fails when a message has none.
- The `state` file has a format version like log segments and snapshots. A node upgrades older files on open with an atomic replacement, never writes an older format, and refuses a newer one with a message naming the file and both versions. `DiskFormatTest` checks golden files of every disk file in every version.
- A cluster feature version gates anything new in the log or a snapshot. The leader raises it through the log once every voter and learner reports support, and never lowers it. `--max-feature-version` holds the cluster back so a rollback stays possible. A node too old for the cluster's version stops with a message, and the leader refuses its join.
- `scripts/upgrade-drill.sh` upgrades a loaded three-node cluster of the previous release one node at a time. On the way it rolls one node back to the previous release and forward again. No write may fail or be lost.
- `MixedVersionLinearizabilityTest` (`./gradlew upgradeTest`) runs nodes of both releases as separate JVMs under five clients, with leadership going both ways, a killed old leader and upgrades in place. The whole history must pass the linearizability checker.
- docs/UPGRADES.md covers the compatibility rules, what can be undone at each step, and the upgrade procedure with a rollback. `scripts/upgrade-guide-test.sh` runs every command in it against a loaded cluster of the previous release in CI.

Fixed
- A node of the previous release could join a cluster already at feature version 2 (#102).
- A connection that fell back to the legacy hello while its peer was stopping for an upgrade stayed on protocol version 3, which held back the raise of the feature version (#103).
- A leadership transfer was reported as failed when the target won just after the deadline (#104).

### Week 7 (2026-12-14 to 2026-12-20, finished 2026-12-28): metrics, request tracing, per-client rate limits, readiness and disk watermarks

Added
- `/metrics` covers replication (each follower's match index and lag, the largest lag, followers being sent a snapshot), commit latency from append to quorum, apply lag, leader changes, storage (appends, fsyncs, log segments and bytes, compaction, free and total disk), snapshots taken, restored, sent and received, and reads by consistency. `examples/dashboards/keel.json` is a Grafana dashboard for all of it.
- A request id from `X-Request-Id`, or a new one, travels from HTTP through propose, persist, each follower's acknowledgement, commit and apply. At debug level, or for a request sent with `Keel-Trace: true`, each stage is logged as a `span` line with the microseconds since the request arrived. The id is never written to the Raft log.
- `--client-rate` and `--token-rate` limit requests per client address (IPv6 by its /64) and per token with GCRA, one number per key and a bounded table. A request over a limit gets 429 with `Retry-After` and `Keel-Retry-After-Ms` before anything is read or proposed. The Java client waits as asked and retries on the same node.
- `GET /readyz` reports whether the node knows a leader, how far its applied index trails the commit index, and, on the leader, which followers are slow. A follower is slow when it has not caught up with the log for `--slow-follower-after`, measured by time, not entries. The leader logs `slow_follower` and `follower_caught_up` when one changes.
- `--disk-high-mark` and `--disk-low-mark` (95% and 90% in use by default, or an amount left such as `2g`) make a node answer puts with 507 once its data volume passes the high mark, and take them again below the low mark. Deletes, reads, sessions, snapshots and compaction carry on, so space can be freed while the node stays up.
- `OverloadProcessTest`: overload, a follower stopped with SIGSTOP and a full disk on three node processes. It checks that what clients get matches what `/metrics`, `/readyz` and the logs report.
- `NoisyNeighbourEndToEndTest`: a client offering 20 times its rate gets that rate, while four other clients keep every put and their p99 (4 to 5 ms alone, 8 to 13 ms beside it on a 4-core machine). A Java client writing while the disk fills gets a definite 507 for each refused put. The node keeps its term, and every acknowledged write, and none of the refused ones, is on every node afterwards, a restarted follower included.

Fixed
- A request's trace was kept in exchange attributes, which the JDK server shares across requests, so traces leaked between requests under load (#99).
- `/readyz` could call a follower slow while the delay it reported equalled the threshold (#100).
- A 429, 507 or 503 to a request with a body over 64 KiB was lost: the connection closed with the body unread, and the reset threw away the response. The rest of the body is now read and discarded before the node answers (#101).

### Week 6 (2026-12-07 to 2026-12-13, finished 2026-12-25): online backups, restore, bootstrap with join, and an admin command line

Added
- `GET /v1/backup` (admin token) streams a backup of the live cluster from any node: the latest snapshot plus the log up to an index confirmed with ReadIndex, so it holds every write acknowledged before the request. A JSON manifest leads the file and a SHA-256 trailer ends it. Writes carry on while it streams, and the node holds only a 64 KiB buffer for it.
- `keel restore` writes the data directory of a new single-node cluster from a backup, with a new cluster id, after checking the whole file. It refuses a cut, padded or damaged file, a non-empty target and the old cluster's id, and leaves nothing behind when it does.
- `--bootstrap` starts a cluster of one node, and `--join` with `POST /v1/join` adds a node as a learner and promotes it once it has caught up, so nodes no longer need an identical member list.
- `keel members` (list, add, remove), `keel transfer` and `keel backup`, which writes a backup to a file that appears only once it checks and never replaces one. `keel check-backup` checks a backup as a restore would, writing nothing, with `--sha256` and `--max-age`.
- docs/OPERATIONS.md, a backup, verify and restore runbook. `scripts/runbook-test.sh` runs every command in it against a three-node cluster in CI.
- `ProcessBackupTest`: backups taken while leadership moves by transfer and SIGKILL on three JVMs each restore into a cluster that holds exactly the acknowledged writes up to the backup's index.
- `examples/backup-demo.sh` on the compose cluster: a backup under load into a volume outside the cluster, `docker compose down -v`, a restore into a new cluster from `docker-compose.restore.yml`, two nodes joined, and every node holding exactly the acknowledged writes up to the backup's index. The `admin` service in docker-compose.yml runs one `keel` command with the backups volume mounted. CI runs the demo on every push.

Fixed
- `BackupApiTest` wrote outside the client, so an election during its writes failed it instead of costing a retry (#97).
- The Docker build tries every other dependency download through Google's mirror of Maven Central, so a runner rate-limited by Maven Central for minutes still builds the image (#98).
- `TlsRotationTest` records every change of role and term with the test's phase, to find the cause of its occasional election (#89, still open).

### Week 5 (2026-11-30 to 2026-12-06, finished 2026-12-21): pipelined sessions, back-pressure, follower reads and Linux benchmarks

Added
- A session keeps the results of up to 64 requests in flight, so retries arriving in any order each apply once. The Java client pipelines up to 64 writes on its session, and `putAsync` and `deleteAsync` start one without waiting.
- The leader bounds the writes waiting on it (`--max-pending-writes`, 8,192 by default) and refuses more at once with 503 and `Retry-After: 1` (`keel_pending_writes`, `keel_writes_shed_total`). The Java client waits as asked and stays on the node.
- Followers serve linearizable reads by asking the leader for a ReadIndex and waiting to apply up to it.
- `bench/linux/run.sh` runs three and five nodes on fixed CPU sets and records ops/s and p50, p99 and p999. `bench/baseline.json` and `--compare` flag regressions over 5%. `TARGET=leader|all` compares leader-only reads with clients spread over every node.
- On five nodes capped at 0.3 CPU each, spreading clients over every node serves 1.74 times the linearizable reads of the leader alone (10,769 against 6,182 per second, bench/RESULTS.md).
- `NODE_CPU_QUOTA` in `bench/linux/run.sh` caps each node at a share of a CPU through a cgroup of its own (v1 or v2), so five nodes on one small machine behave like five small machines. Each round reports the CPU time every node used and the time its quota held it back, and compare mode refuses to set runs with different quotas against each other.
- `KeelClient.responses()` counts every response the client received by HTTP status, retries and redirects included, with 0 for attempts that got none.
- `OverloadEndToEndTest`: three nodes in their own JVMs and four pipelined clients offering twice the pending-write limit get only 200s and 503s, every 503 is a shed write, the leader keeps its term, and every write applies exactly once.

Fixed
- The client API closed keep-alive connections without warning once 200 were idle, so a client with more than 200 requests in flight saw some go unanswered (#95).
- The Docker build retries its dependency download when Maven Central rate-limits it (#93).

### Week 4 (2026-11-23 to 2026-11-29, finished 2026-12-13): range scans, TTLs, multi-key transactions and watches

Added
- `GET /v1/kv?prefix=` and `?start=&end=` read keys in UTF-8 byte order, a page at a time (`limit` up to 10,000, about 4 MiB a page), with an opaque `next_page_token`, `keys_only=true` and the usual `consistency`. The state machine keeps keys in a sorted map; the snapshot format is unchanged.
- Keys with a TTL: `PUT /v1/kv/{key}?ttl_ms=`. A key's deadline comes from the leader-stamped replicated clock sessions already use, so it expires at the same log index on every replica. The leader sweeps expired keys through the log in batches of at most 1,000 (`keel_ttl_sweeps_total`, `keel_ttl_expired_total`).
- Multi-key transactions: `POST /v1/txn` with version and value compares (equal, not equal, less, greater) and up to 128 puts, with optional TTLs, and deletes, applied at one log index if every compare holds. A failed compare answers 412 with its position and key. A strict, bounded JSON reader with no dependencies parses the body.
- `GET /v1/watch?key=` or `?prefix=` streams committed changes as JSON lines from any node, from a given version or from now, with a transaction's changes in one line, progress lines every 5 s, a bounded history ring per node and a bounded buffer per watcher. A watch that asks for a version the node no longer holds gets 410 with the oldest one it does.
- The simulator checks range reads, TTL expiry and transactions for linearizability with a model of the whole map, under every fault and on three nodes with clock drift.
- The Java client gains `scan`, `scanAll`, `put` and `putIf` with a TTL, `txn`, and watches that move to another node and resume after the last version read. The command line gains `keel scan`, `keel txn`, `keel watch` and `keel put --ttl`.
- A configuration service example in `src/examples`, built only on the public client: prefix scans that stay consistent when a publish lands between pages, revisions published as guarded transactions, and subscriptions fed by watches. `ConfigServiceTest` runs it on three nodes with two racing publishers while the leader is killed, and fails unless the subscriber sees every revision once, in order and whole.

Fixed
- A malformed `%` escape in a query parameter answered 500 instead of 400.
- A task interrupted by `close()` was treated as a fatal storage error instead of a clean stop (#88).

### Week 3 (2026-11-16 to 2026-11-22, finished 2026-12-06): encrypted transport, secret rotation and cluster identity

Added
- Mutual TLS 1.3 on peer connections from `--tls-cert`, `--tls-key` and `--tls-ca`, with the JDK's `javax.net.ssl` on each connection's virtual thread. Expired, not-yet-valid, self-signed and wrong-CA certificates are refused before the cluster-secret handshake, whose HMACs stay on inside TLS.
- The client API over HTTPS (TLS 1.3) through the JDK's `HttpsServer`. The Java and command-line clients verify the chain and host name, pin a CA with `--tls-ca`, and never follow a redirect from `https://` to `http://`. `--tls-scope peer|client` encrypts one side only.
- Certificates, keys and CA files reload from disk every `--tls-reload-interval` (1 s) and on SIGHUP, with no dropped connection. `keel_tls_reloads_total`, `keel_tls_reload_failures_total` and `keel_tls_cert_expiry_seconds` on `/metrics`.
- Cluster secret rotation with no downtime: `--next-secret` (or `--next-secret-file`) is accepted beside the current secret during two rolling restarts. `keel_peer_next_secret_handshakes_total` shows which peers are still to move. The handshake version is now 3.
- A cluster id, generated by the founding nodes from the cluster name, members and secret, stored in each node's `state` file and shown in `/v1/status`. A peer from another cluster is refused at the handshake (`keel_peer_cluster_mismatch_total`), and `--cluster-id` stops a node at startup if its data directory belongs to another cluster.
- `TLS=off|peer|client|all bench/run.sh local` and its numbers in bench/RESULTS.md: TLS on both paths costs about 14% of write throughput and about 1% of linearizable read throughput.
- `docker-compose.tls.yml` and `examples/tls-demo.sh`, which CI runs on every push: under load, the compose cluster moves to a new CA and new certificates without a restart and rotates its secret with two rolling restarts with no failed write and none lost, then refuses a node started on a data directory from another cluster, at the handshake and, with its id pinned, at startup.
- `keel load --stop-file <path>` ends a load within a second of the file appearing.

Fixed
- A membership change could answer with the configuration from before the change, because its future completed before the loop published its status (#85).
- `PeerTransport.close()` returned before its listener thread had released the port (#86).
- The client API waited up to 40 ms for a delayed ACK on each response, because Nagle's algorithm was on (#87).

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
