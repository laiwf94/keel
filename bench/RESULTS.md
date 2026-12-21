# Benchmark results

## Three and five nodes on fixed CPU sets

`bench/linux/run.sh` runs on Linux only. It starts three-node and five-node clusters as separate JVMs, each node with `-Xms512m -Xmx512m`. Every node and the benchmark client run under `taskset` on CPU sets of their own: the client gets the last quarter of the CPUs, and the nodes share the rest out in blocks, in member order. The script reads each process's affinity back from the kernel and records it beside the numbers. Each round starts fresh JVMs on an empty data directory, and the script reports ops/s and p50, p99 and p999 latency per workload. It writes a table to `bench/results/linux-<time>.txt` and the same numbers, with the machine, commit and CPU sets, to a `.json` file next to it. `ROUNDS`, `CLIENTS`, `DURATION`, `WARMUP`, `VALUE_SIZE`, `KEYS`, `WORKLOADS`, `CLIENT_CPUS`, `NODE_CPUS`, `NODE_CPU_QUOTA`, `HEAP`, `DATA_DIR` and `TARGET` change the defaults. `NODE_CPU_QUOTA` caps each node at a share of a CPU through a cgroup of its own, counted over 10 ms periods, so that nodes sharing a few CPUs behave like nodes on separate small machines. It needs root, and each round then also prints how long the quota held each node back. Every round prints the CPU time each node used. `TARGET` picks the nodes the clients send to. `first`, the default, starts every client at n1. `leader` starts every client at the node that won the election, so the leader serves every read. `all` starts client *i* at node *i* modulo the cluster size (`keel bench --spread`), so each follower serves its share of linearizable reads through ReadIndex forwarding. Writes and lease reads sent to a follower are still redirected to the leader. The run file records the target and each round's leader, and compare mode refuses to compare runs with different targets. Files from before `TARGET` count as `first`. The script exits with an error if any request failed. CI runs a two-second version on every push to keep it working. Its numbers come from a shared runner and are not recorded.

### Baseline and compare mode

`bench/baseline.json` holds the medians over three rounds of `ROUNDS=3 bench/linux/run.sh`, with the machine and settings they were measured with. Each metric's median is taken on its own, as in the tables below. `ROUNDS=3 bench/linux/run.sh --compare` runs the benchmark, takes the medians the same way, and prints every number beside the baseline with its change. It exits 1 if any number is more than `THRESHOLD` percent worse (5 by default). Worse means fewer ops/s, or a higher p50, p99 or p999 latency. It refuses, with exit 2, a run whose CPU model, CPU count, heap, clients, value size, keys, warmup, duration, target or node CPU quota differ from the baseline's, because any of those moves every number by more than 5%. `--save-baseline` writes a new baseline from the run. The same two steps work on any run file: `keel bench-baseline <run.json> --out FILE` and `keel bench-compare <baseline.json> <run.json> [--threshold N] [--ignore-setup]`. CI makes a baseline from its short run, compares the run with it, reads `bench/baseline.json` back, and checks that its own run is refused against it.

The stored baseline is from 2026-12-20, on the same kind of 4-vCPU Xeon VM as the run below (2.30 GHz, kernel 6.18, OpenJDK 21.0.13.1), at commit a647759 plus the compare mode, which changes no server code. Medians of three rounds:

```
                     ops/s            p50 ms          p99 ms          p999 ms
workload         3 nodes 5 nodes  3 nodes 5 nodes  3 nodes 5 nodes  3 nodes 5 nodes
write               3294    3048     3.87    4.29    16.26   17.66    24.32   32.51
read-linearizable  10629    9166     1.23    1.36     6.85    7.04     9.86   11.14
read-lease         14999   15268     0.99    0.98     2.91    2.78     5.82    5.70
```

A second `--compare` run straight after, on the same code and machine, flagged 3 of the 24 numbers: three-node write p999 +5.3%, five-node write p50 +6.0% and p999 +5.5%. Every other number was within 5% or better. Three-node writes were 24% faster than the baseline, and three-node linearizable reads 15% faster. With one shared disk, writes vary by more than 5% between runs of identical code on this VM: three-node write throughput ranged from 2,913 to 4,829 ops/s across the six rounds. So on a VM like this one, a flag means "rerun and look", not "regressed". Run `--compare` twice, and treat a number as a regression only if both runs flag it. A machine with a local NVMe disk and no neighbours would make the 5% threshold meaningful on its own.

### 2026-12-21, five nodes capped at 0.3 CPU each: follower reads add 74% read capacity

The run on 2026-12-20 below could not show what follower reads add. On a 4-vCPU VM the nodes share CPUs, and the client ran out of CPU first. This run caps each node instead. `NODE_CPU_QUOTA=0.3` puts every node in a cgroup of its own with 0.3 CPU of time, so the leader cannot use CPU its followers leave idle, as on five separate small machines. The nodes can use 1.5 CPUs in all, and the client gets two whole CPUs, so the client has CPU to spare.

Setup:
- The machine is the 4-vCPU Xeon VM of the baseline (2.30 GHz, kernel 6.18, OpenJDK 21.0.13.1).
- The code is 5c6fe30 plus the quota option, which changes no server code.
- Each case is `sudo NODE_CPU_QUOTA=0.3 CLIENT_CPUS=2 CLIENTS=64 WARMUP=20s DURATION=20s ROUNDS=3 WORKLOADS=read-linearizable,read-lease bench/linux/run.sh 5`, with `TARGET=leader` or `TARGET=all`.
- Values are 100 bytes over 1,000 keys.
- n1, n3 and n5 ran on CPU 0, and n2 and n4 on CPU 1. Those 2 CPUs cover the 1.5 the quotas allow. The client ran on CPUs 2 and 3.
- The warmup is 20 s because at 0.3 CPU the JIT takes that long to compile the hot paths. A 3 s warmup measures mostly interpreted code: 6 s runs gave about 2,200 reads/s with either target.

The table gives the median of three rounds. No request failed.

```
                               ops/s                  p50 ms        p99 ms        p999 ms
workload            leader     all   all/leader    leader  all    leader  all    leader  all
read-linearizable     6182   10769     1.74x         9.98  5.31    29.18 21.25    39.94 37.38
read-lease            8004    7971     1.00x         8.83  8.83    18.18 18.94    21.25 27.39
```

Each round's linearizable reads/s: 6351, 6182 and 5439 leader-only; 10769, 11126 and 9891 spread.

CPU time each node used over a round, which runs both workloads for 40 s each:

```
                 leader   each follower   time the quota held the leader back
TARGET=leader    ~27.5 s      ~3.6 s             57-59 s
TARGET=all       ~27.7 s     10.6-11.8 s         44-55 s
```

What the numbers say:

- **Follower reads add read capacity when the leader's CPU is the limit.** Leader-only, the leader spends its whole quota while each follower uses about 3.6 s, for heartbeats and the JVM. Spread, each follower uses about 11 s serving its share, and linearizable reads go from 6,182 to 10,769 per second, 1.74 times as many. p50 roughly halves, from 10.0 ms to 5.3 ms.
- **The leader is still the limit when spread.** It serves a fifth of the clients itself, confirms every follower's batches with heartbeat rounds, and still spends its whole quota. Over 6 s of a spread run, the cluster sent 3.0 peer messages per read, because the leader starts a heartbeat round for almost every forwarded batch. A trial that keeps one read round in flight cut that to 0.8 and added 7%. It is tracked separately, because it changes the timing of every simulated run.
- **Lease reads gain nothing,** as expected. Only the leader holds a lease, so a lease read sent to a follower is redirected, and the client then stays on the leader.
- **The lease-read tail is longer in the spread runs.** p999 was 26.9 to 27.9 ms in every spread round, against 20.7 to 22.3 ms leader-only, though every client ends up on the leader in both. Each spread client is redirected once at the start of the workload, which does not explain a difference that lasts the whole run. The cause is not yet known.

### 2026-12-20, five nodes: leader-only reads against follower reads

The machine is a 4-vCPU Xeon VM at 2.10 GHz on kernel 6.18, with OpenJDK 21.0.13.1. That is a slower CPU than the 2.30 GHz VM of the baseline, so compare these numbers with each other, not with the baseline. The code is commit 911de02 plus `TARGET` and `--spread`, which change no server code. Each case is `ROUNDS=3 WORKLOADS=read-linearizable,read-lease bench/linux/run.sh 5` with `TARGET=leader` or `TARGET=all`, 100-byte values over 1,000 keys, a 3 s warmup and 15 s measured. The five nodes ran on CPUs 0 to 2, with n4 sharing CPU 0 with n1 and n5 sharing CPU 1 with n2. The client ran on CPU 3. The leader was a different node in most rounds. The tables give the median of three rounds. No request failed.

```
                              ops/s               p50 ms          p99 ms          p999 ms
clients  workload         leader     all      leader   all    leader   all     leader   all
16       read-linearizable  6441    5652        1.82  1.63     10.24 12.93      16.13 19.71
16       read-lease        13515   13050        1.04  0.99      5.31  6.59       8.58  9.73
64       read-linearizable  5616    5450        8.96  8.96     44.03 35.33      60.93 48.64
64       read-lease        10073   10375        3.01  4.29     31.74 28.67      41.47 40.45
```

Each round's linearizable reads/s, leader-only then spread: 6441/6123/6801 and 5134/6923/5652 with 16 clients, 5687/4956/5616 and 5450/5423/6045 with 64.

A second pair of cases gave the client two CPUs (`CLIENT_CPUS=2`, 32 clients, linearizable reads only). The five nodes then shared CPUs 0 and 1: n1, n3 and n5 on CPU 0, and n2 and n4 on CPU 1.

```
target   ops/s (rounds)            p50 ms  p99 ms  p999 ms
leader    7949 (7945/8748/7949)      3.01   13.82    20.22
all       4562 (3845/5036/4562)      5.31   23.04    34.82
```

Sampling `top` for 5 s in the middle of a 16-client run of each target showed where the CPU went:

```
                     client   leader   each follower   whole machine idle
TARGET=leader          90%      77%       13-20%             60%
TARGET=all             95%      62%       45-52%             46%
```

What the numbers say:

- **On this machine, follower reads add no read capacity.** With one client CPU, spreading the clients gave 5,652 linearizable reads/s against 6,441 with 16 clients, and 5,450 against 5,616 with 64. The rounds overlap, so the difference is about as large as the noise. With two client CPUs and the nodes on two, spreading cut throughput to 4,562 from 7,949. This run does not show the gain the roadmap asks for, and the next two points explain why.
- **The client is the bottleneck, not the leader.** One benchmark JVM on one CPU sending 16 to 64 closed-loop HTTP requests used 90 to 95% of that CPU in both cases. The leader used 77%, and the machine was 60% idle. Follower reads did take load off the leader, which fell from 77% to 62% while each follower rose from about 15% to about 48%. But the client could not send more, so the work only moved.
- **A follower read costs more CPU in total than a leader read.** The same number of reads used about 2.6 node CPUs spread against about 1.4 on the leader alone. Each follower's batch adds a ReadIndex request and answer, and the leader confirms each batch with its own heartbeat round to four followers. When the nodes are short of CPU, as on two CPUs for five nodes, that extra work is what limits throughput, and spreading halves it.
- **Spreading does shorten the tail with 64 clients.** p99 fell from 44 ms to 35 ms and p999 from 61 ms to 49 ms. The leader's queue of HTTP requests is shorter when four other nodes take part of the load.
- **Lease reads are the same either way.** Only the leader holds a lease, so a lease read sent to a follower is redirected, and the client then stays on the leader. Both targets give about 13,000 lease reads/s with 16 clients.
- **What would show the gain.** Follower reads add capacity when the leader's CPU is the limit and the followers have CPU to spare. That needs a dedicated CPU or more per node and enough client CPU to load the leader fully: at least 5 node CPUs and 2 to 4 client CPUs, so 8 or more in all. A 4-vCPU VM cannot do that. The run of 2026-12-21 above gets the same effect on a 4-vCPU VM by capping each node's CPU with a cgroup.

### 2026-12-19, Linux x86_64, 4 vCPUs

The machine is a 4-vCPU Xeon VM at 2.30 GHz on kernel 6.18, with OpenJDK 21.0.13.1. The code is commit 1ff9c92 plus the script. `ROUNDS=3 bench/linux/run.sh` used 16 clients and 100-byte values over 1,000 keys, with a 3 s warmup and 15 s measured. The client ran on CPU 3. In the three-node cluster, n1, n2 and n3 each had one CPU (0, 1 and 2). Four CPUs cannot give five nodes one each, so in the five-node cluster n4 shared CPU 0 with n1 and n5 shared CPU 1 with n2. The script marks such runs as shared. The table gives the median of the three rounds. No request failed.

```
                         ops/s            p50 ms          p99 ms          p999 ms
workload             3 nodes 5 nodes  3 nodes 5 nodes  3 nodes 5 nodes  3 nodes 5 nodes
write                   4568    4368     2.53    2.56    12.93   13.44    20.48   21.76
read-linearizable      13909   11981     0.98    1.22     6.21    4.86     8.58    7.23
read-lease             17891   17728     0.86    0.86     2.08    2.18     3.81    4.16
```

Each round's ops/s for write / read-linearizable / read-lease:

```
3 nodes   3384/14155/17891   6075/13909/17574   4568/13188/19065
5 nodes   4551/11981/17771   4220/11647/17381   4368/12289/17728
```

What the numbers say:

- **Writes cost about the same with five nodes as with three.** A write still waits for a majority, now three acknowledgements instead of two, and the leader sends AppendEntries to four followers instead of two. The medians are 4,368 writes/s against 4,568, with p999 latency 1.3 ms higher. Write throughput varied most between rounds: 3,384 to 6,075 writes/s with three nodes. The disk is shared by every node, and each write waits for fsyncs on the leader and on a follower.
- **Linearizable reads are 14% slower with five nodes.** Each read batch is confirmed by a heartbeat round, and the leader sends that round to four followers. Four of the five nodes also share CPUs in pairs. Lease reads have no such round, and their throughput is the same for both sizes.
- **Pinning made the rounds more consistent than in the TLS runs above.** Reads varied by at most 9% between rounds. In the TLS runs above, on a similar VM where the nodes and the client shared all four CPUs, they varied by up to 24%. Separate CPU sets stop the client from taking CPU from the nodes.
- **These runs do not measure follower reads.** Every benchmark client sends its requests to the first endpoint, n1. A linearizable read on n1 is served by n1, through ReadIndex forwarding if n1 is not the leader. So all reads went through one node. A five-node machine with a CPU per process, and clients spread over every node, is the next run (#28). The 2026-12-20 run above spreads the clients, on this same kind of 4-vCPU VM.

## TLS overhead on the peer and client paths

`TLS=off|peer|client|all bench/run.sh local` starts three nodes as separate JVMs with TLS on neither path, on peer connections only (`--tls-scope peer`), on the client API only (`--tls-scope client`), or on both. The script makes a throwaway CA and one P-256 certificate per node with openssl. With `client` and `all`, the benchmark uses `https://` endpoints and pins that CA. Each client keeps one keep-alive connection per node, so a TLS handshake happens once per connection, not once per request. Peer connections are long-lived in the same way.

### 2026-12-05, Linux x86_64, 4 vCPUs

The machine is the 4-vCPU Xeon VM at 2.10 GHz from the runs below, now with OpenJDK 21.0.13.1. The code is commit f00be54 plus `--tls-scope` and the script changes. Each run uses 16 clients and 100-byte values, warms up for 3 s and measures for 15 s. The four settings ran in turn, three rounds in a row. The table gives the median of the three runs for each cell. No request failed in any run.

```
                     ops/s                         p50 ms                      p99 ms
workload       off   peer client    all     off  peer client  all     off  peer client  all
write         3895   3693   3605   3350    3.30  3.49  3.36  3.55   14.34 15.49 16.64 17.92
read-lin     10616  10494  11472  10482    1.38  1.39  1.25  1.36    4.67  4.74  4.61  4.99
read-lease   16081  15951  18520  17756    0.91  0.92  0.78  0.82    2.69  2.66  2.59  2.56
```

Each setting's three runs, as ops/s for write / read-lin / read-lease:

```
off     4340/10616/16081   3895/11146/17136   3716/10038/14720
peer    3693/10494/15951   4118/10804/16746   3034/ 9496/14538
client  3605/11472/18520   4093/12148/19434   2796/ 9852/15704
all     3589/10873/18815   3350/10482/16760   3207/10244/17756
```

What the numbers say:

- **TLS everywhere costs about 14% of write throughput on this machine.** The medians are 3,350 writes/s against 3,895, with p50 latency 0.25 ms higher and p99 latency 3.6 ms higher. Each write crosses TLS three times: the client's request, the leader's AppendEntries to both followers, and the answers. Encrypting peer traffic alone costs about 5% (3,693 writes/s), and encrypting the client API alone about 7% (3,605).
- **Reads show no cost that rises above the noise.** Reads with TLS on the client API were as fast as reads without it, or faster: 18,520 and 17,756 lease reads/s against 16,081. A read is one short request and one short response on a connection that is already open. AES-GCM on 100-byte bodies costs far less than the HTTP handling around it. Linearizable reads also send one heartbeat round to the followers, and encrypting it with `peer` changed nothing measurable.
- **The noise is as large as the effect.** One setting ran 2,796 to 4,093 writes/s across its three rounds. The 16 benchmark clients and the three nodes share four vCPUs, and the CPU is saturated, so any extra work, encryption included, takes CPU from the other processes. The write numbers are a rough upper bound on what TLS costs a node with cores to spare. A machine with dedicated CPU sets per process (week 5, `bench/linux/run.sh`) will measure it more precisely.
- **These are the first Linux numbers for the client API, and they are ten times the earlier ones.** Before #87, every request on Linux waited about 40 ms for a delayed ACK. The same benchmark gave 320 writes/s and 350 lease reads/s with a p50 of 44 ms. With TLS off it now gives 3,895 writes/s and 16,081 lease reads/s.

## Compaction pause and catch-up for 1, 4 and 16 GiB logs

`./gradlew logBenchmark` runs `bench/LogBench.java` (`io.github.laiwf94.keel.bench.LogBench`) in a JVM with a 256 MiB heap. `-Psizes=1g,4g,16g` picks the sizes, and `-Pdir=/path` picks the directory the data goes in. The largest size needs about twice its size in free disk. Both cases use `FileStorage` in a real directory. Nothing is mocked except the network.

- **Compaction.** The benchmark writes a log of the given size: entries of 1 KiB, synced every 1 MiB, in the default 64 MiB segments. It then installs a snapshot 1,024 entries before the end. The pause is the time `FileStorage.saveSnapshot` blocks the node's thread: a directory fsync after the snapshot file's rename, then one unlink and one directory fsync for each segment the snapshot covers. The state machine's own snapshot is left out of this case, because its cost depends on the size of the state, not of the log. The catch-up case measures it.
- **Catch-up.** A single-node leader has a state of the given size. This is `FillerMachine`, whose snapshot is generated bytes that the restore checks one by one. The leader snapshots that state, then appends 1,000 entries of 1 KiB, and then adds a new server. The clock runs from the configuration change until the new server is a voter and has applied everything the leader has. Every message goes through the wire codec and is passed in memory, so the network itself is not measured.
  - *snapshot ms*: the leader's longest round on its node thread, the one that serializes the state into the snapshot file and installs it.
  - *transfer*: the chunked InstallSnapshot, from the configuration change until the new server has fsynced and installed the file.
  - *restore*: the new server reading and checking its file.
  - *tail*: the entries after the snapshot and the promotion to voter.
- **heap MiB** is the most heap in use right after any garbage collection during the case. That is an upper bound on the live data a smaller heap would have to hold.

### 2026-11-29, segments deleted off the node's thread

Same machine, JDK and heap as the run below. The code is commit 356ce9e plus the change that hands covered segments to a thread of their own (`storage/SegmentReaper.java`). The compaction table has new columns:

- *pause ms* is still how long `saveSnapshot` blocks the node's thread. It now covers the snapshot file's rename and directory fsync and handing the covered segments over, and no deletion.
- *deleting s* runs from the start of `saveSnapshot` until the last covered segment is deleted.
- While the deletions run, the benchmark goes on appending and syncing batches of 1 MiB, as a busy leader would. *batches* counts them, and *batch mean/max ms* is how long one append and fsync took. *batch max ms* is the longest batch while the log was first written, with no deletion running, for comparison.

```
compaction
log         entries  segments write MB/s batch max ms   deleted  pause ms deleting s  batches  batch mean/max ms rewrites   heap MiB
1 GiB       1048576        17        202         32.4        16       7.7       0.76       29          25.9/50.1        0        6.5
4 GiB       4194304        66        200         72.8        65       3.6       3.07      142         21.5/103.4        0       23.5
16 GiB     16777216       264        171        126.0       263       3.0      13.93      531         26.2/133.3        0      103.0

catch-up (snapshot chunks of 1 MiB, 1000 entries of 1024 bytes after the snapshot)
state     snapshot ms  transfer s transfer MB/s  restore s  tail ms   total s   chunks   wire MiB  match   heap MiB
1 GiB            2082        3.70          277       0.71     28.4      4.44     1025       1025    yes       48.3
4 GiB            5585       27.07          151       2.46     20.0     29.55     4097       4098    yes       42.2
16 GiB          40590      175.53           93      32.25     18.1    207.80    16385      16387    yes       40.2
```

What the numbers say:

- **The compaction pause no longer grows with the log.** It was 509 ms, 2,222 ms and 9,289 ms for 1, 4 and 16 GiB. It is now 7.7 ms, 3.6 ms and 3.0 ms, all well inside the 250 ms election timeout. The 1 GiB row includes the first start of the deleting thread.
- **The deletions take as long as before, behind the node.** 0.76 s, 3.1 s and 13.9 s, or 47 to 53 ms per segment. That is slower than the 32 to 35 ms the node's thread used to spend, because the node's own writes and fsyncs now share the disk with the unlinks.
- **The deletions do slow the node's own fsyncs.** A 1 MiB batch took about 5 ms on average while the log was written (1 MiB at 171 to 202 MB/s). While segments were being deleted it took 21 to 26 ms on average, with a longest batch of 50, 103 and 133 ms. On ext4 an unlink of a large file and an fsync both wait on the journal. Those longest batches are close to the longest batches seen with no deletion running (32, 73 and 126 ms, at segment rolls) and stay under the election timeout. Throughput drops for as long as the deletions run, and leadership is kept.
- **Catch-up is slower in this run, and not because of this change.** The catch-up case compacts only the leader's 1,000-entry tail, a single segment. Its time is the snapshot written, sent and read back, which nothing here touched. The disk was slower throughout this run: the log was written at 171 to 202 MB/s against 240 to 266 MB/s the day before, and the 16 GiB snapshot went over at 93 MB/s against 376 MB/s. The 1 GiB row, which fits in the page cache, is about 30% slower than the day before. Every new server still ended in its leader's state with a live heap of 50 MiB or less.

### 2026-11-28, Linux x86_64, 4 vCPUs, 15 GiB RAM

The machine is a 4-vCPU Xeon VM at 2.10 GHz with 15 GiB of RAM, on kernel 6.18. The disk is a virtio block device with ext4 mounted with `discard`. The JDK is OpenJDK 21.0.13 with G1 and `-Xmx256m`. The code is commit 23f8d82 plus the benchmark itself.

```
compaction
log         entries  segments write MB/s   deleted  pause ms   fsyncs rewrites   heap MiB
1 GiB       1048576        17        265        16     509.3       17        0        6.5
4 GiB       4194304        66        266        65    2222.3       66        0       23.5
16 GiB     16777216       264        240       263    9288.7      264        0      100.3

catch-up (snapshot chunks of 1 MiB, 1000 entries of 1024 bytes after the snapshot)
state     snapshot ms  transfer s transfer MB/s  restore s  tail ms   total s   chunks   wire MiB  match   heap MiB
1 GiB            1447        2.85          359       0.56     15.6      3.42     1025       1025    yes       50.9
4 GiB            4368        8.78          466       1.96     17.5     10.76     4097       4098    yes       86.2
16 GiB          15266       43.59          376      13.67     13.1     57.28    16385      16387    yes       70.3
```

What the numbers say:

- **Compaction rewrites nothing, but its pause still grows with the log.** No run rewrote the log. The pause is 32 to 35 ms for each segment deleted: 0.5 s for 1 GiB, 2.2 s for 4 GiB and 9.3 s for 16 GiB.
  - Almost all of that time is the unlink. On this volume, unlinking a 64 MiB file takes about 30 ms, and the directory fsync after it takes 0.3 ms. A Python loop that does only those two calls gives the same split.
  - With the default election timeout of 10 ticks of 25 ms, each of these pauses is long enough for followers to start an election.
  - So the segmented log removed the rewrite, but not the pause. Deleting covered segments has to move off the node's thread. That is the next task in #25, and the 2026-11-29 run above measures it.
- **The leader's own snapshot is the larger pause.** Serializing the state into the snapshot file blocks the node thread for about 0.95 s per GiB: 1.4 s, 4.4 s and 15.3 s. `KvMachine` snapshots on the same thread, so a large in-memory data set pauses its leader the same way. Week 9 replaces it with a disk-backed state machine whose snapshots come from its data files.
- **Catch-up is bounded by disk speed, not by memory.**
  - A new server catches up at 360 to 470 MB/s of snapshot: 3.4 s for 1 GiB, 10.8 s for 4 GiB and 57 s for 16 GiB.
  - The JVM holds both nodes, and its live heap never went above 90 MiB. The heap is capped at 256 MiB.
  - The 16 GiB restore runs at 1.2 GB/s, against 1.8 to 2.0 GB/s for the smaller ones. Its file does not fit in this machine's 15 GiB page cache, so it is read back from disk.
- **The log's in-memory index is 4 bytes per entry.** The live heap of the compaction case grows with the number of entries: 100 MiB for 16 million entries of 1 KiB. A log of 100-byte entries would need about ten times as much heap per GiB.
- **No chunk was resent.** Each chunk count is the snapshot file's size in MiB, rounded up. The file is the state plus its head, metadata and trailer. Message headers add under 0.05% on the wire.
