package io.github.laiwf94.keel.storage;

import io.github.laiwf94.keel.bench.FillerMachine;
import io.github.laiwf94.keel.bench.HeapPeak;
import io.github.laiwf94.keel.net.MessageCodec;
import io.github.laiwf94.keel.raft.Configuration;
import io.github.laiwf94.keel.raft.Member;
import io.github.laiwf94.keel.raft.Message;
import io.github.laiwf94.keel.raft.RaftNode;
import io.github.laiwf94.keel.raft.RaftOptions;
import io.github.laiwf94.keel.replica.Outcome;
import io.github.laiwf94.keel.replica.Replica;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.Consumer;
import java.util.stream.Stream;

/**
 * A three-node cluster on {@link FileStorage} under a steady write load loses one follower's data
 * directory, and the server that replaces it catches up from the leader's snapshot while the load
 * goes on.
 *
 * <p>The state machine is {@link FillerMachine}: its snapshot is a header and {@code filler} bytes
 * generated from the state, which restore checks byte for byte, so it stands in for a data set of
 * that size without any node holding it in memory. Every message is encoded and decoded with the
 * wire codec and delivered in memory; time is one tick per round of delivery, so the run is the
 * same on any machine. {@link #main} runs it in a JVM with a given heap: the nodes, the leader's
 * snapshot, the transfer and the restore all have to fit in it.
 *
 * <p>The run:
 *
 * <ol>
 *   <li>n1, n2 and n3 start with the same member list, n1 is elected, and the load starts: {@code
 *       perRound} writes are proposed every round.
 *   <li>n1 snapshots its state machine once it has applied {@code snapshotEvery} entries. The other
 *       nodes never snapshot on their own, so the disk holds two copies of the snapshot at most
 *       (n1's and the new server's), not three.
 *   <li>{@code roundsBeforeWipe} rounds later, n3 stops and its directory is deleted. Messages on
 *       their way to it are lost. A server that loses its disk must rejoin under a new id (see
 *       docs/DESIGN.md, membership changes): under its old id it would have forgotten its votes. So
 *       the leader removes n3, and n4 starts with an empty directory and joins, as {@code --join}
 *       would, and the leader adds it.
 *   <li>The leader finds n4's log ends before its own first entry and sends the snapshot in chunks.
 *       n1 and n2 go on committing the load as a majority meanwhile.
 *   <li>Once n4 has restored the snapshot, the load runs {@code roundsAfterRestore} more rounds, so
 *       n4 also takes the entries after it while writes arrive, then stops. The run ends when n4 is
 *       a voter and every node has applied every entry.
 * </ol>
 */
final class WipedFollowerCatchUp {
  /** What to run. */
  record Options(
      long filler,
      int chunkBytes,
      int perRound,
      int commandBytes,
      long snapshotEvery,
      int roundsBeforeWipe,
      int roundsAfterRestore) {
    Options {
      if (filler < 0
          || chunkBytes < 1
          || perRound < 1
          || commandBytes < 1
          || snapshotEvery < 1
          || roundsBeforeWipe < 0
          || roundsAfterRestore < 0) {
        throw new IllegalArgumentException("invalid options");
      }
    }
  }

  /** What a run did. */
  record Result(
      long snapshotIndex,
      long snapshotBytes,
      long leaderSnapshots,
      long wipedAtIndex,
      long writesProposed,
      long writesApplied,
      long writesFailed,
      long writesWhileCatchingUp,
      long chunksSent,
      long wireBytes,
      int restoresN2,
      int restoresN4,
      long n4SnapshotBytes,
      long appliedN1,
      long appliedN2,
      long appliedN4,
      boolean n3Removed,
      boolean n4Voter,
      boolean statesMatch,
      boolean leaderHeld,
      long leaderSnapshotMillis,
      long transferMillis,
      long restoreMillis,
      long catchUpMillis,
      long totalMillis,
      long peakHeapBytes) {}

  private static final List<String> FOUNDERS = List.of("n1", "n2", "n3");

  private static final Configuration MEMBERS =
      new Configuration(FOUNDERS.stream().map(WipedFollowerCatchUp::member).toList());

  private final Options o;
  private final Path dir;
  private final RaftOptions raft;
  private final Map<String, ArrayDeque<byte[]>> wire = new LinkedHashMap<>();
  private final Map<String, Replica> replicas = new LinkedHashMap<>();
  private final Map<String, FileStorage> storages = new LinkedHashMap<>();
  private final Map<String, FillerMachine> machines = new LinkedHashMap<>();
  private final byte[] command;
  private long chunksSent;
  private long wireBytes;
  private long proposed;
  private long applied;
  private long failed;
  private boolean counting;
  private long appliedWhileCounting;
  private long leaderSnapshotIndex;
  private long leaderSnapshots;

  private WipedFollowerCatchUp(Path dir, Options o) {
    this.o = o;
    this.dir = dir;
    this.raft = RaftOptions.DEFAULTS.withSnapshotChunks(o.chunkBytes(), 4);
    this.command = new byte[o.commandBytes()];
    new Random(3).nextBytes(command);
    for (String id : List.of("n1", "n2", "n3", "n4")) {
      wire.put(id, new ArrayDeque<>());
    }
  }

  static Member member(String id) {
    return new Member(id, id + ":7000", id + ":8080", true);
  }

  /** Runs once in {@code dir}, which is left with the three nodes' directories. */
  static Result run(Path dir, Options o) {
    WipedFollowerCatchUp c = new WipedFollowerCatchUp(dir, o);
    try {
      return c.run();
    } finally {
      c.storages.values().forEach(FileStorage::close);
    }
  }

  private void start(String id, Configuration initial, int seed) {
    FileStorage s = new FileStorage(dir.resolve(id));
    FillerMachine m = new FillerMachine(o.filler());
    // Only n1 snapshots on its own; a follower's snapshot would only cost disk here.
    long every = id.equals("n1") ? o.snapshotEvery() : Long.MAX_VALUE;
    storages.put(id, s);
    machines.put(id, m);
    replicas.put(id, new Replica(id, initial, raft, s, m, new Random(seed), this::send, every));
  }

  private void send(Message m) {
    byte[] bytes = MessageCodec.encode(m);
    wireBytes += bytes.length;
    if (m instanceof Message.SnapshotRequest) {
      chunksSent++;
    }
    ArrayDeque<byte[]> q = wire.get(m.to());
    if (q != null) {
      q.add(bytes);
    }
  }

  private void onOutcome(Outcome out) {
    if (out instanceof Outcome.Applied) {
      applied++;
      if (counting) {
        appliedWhileCounting++;
      }
    } else {
      failed++;
    }
  }

  /** Delivers what is queued for each node in turn, then lets it run a round. */
  private boolean deliver() {
    boolean moved = false;
    for (Map.Entry<String, Replica> e : replicas.entrySet()) {
      ArrayDeque<byte[]> q = wire.get(e.getKey());
      while (!q.isEmpty()) {
        e.getValue().receive(MessageCodec.decode(q.poll()));
        moved = true;
      }
      e.getValue().process();
    }
    return moved;
  }

  /** One round: every node ticks, the leader takes the load if {@code load}, messages move. */
  private void round(boolean load) {
    replicas.values().forEach(Replica::tick);
    if (load) {
      Replica leader = replicas.get("n1");
      for (int i = 0; i < o.perRound(); i++) {
        proposed++;
        leader.propose(command, this::onOutcome);
      }
    }
    deliver();
    long index = replicas.get("n1").node().log().snapshot().index();
    if (index != leaderSnapshotIndex) {
      leaderSnapshotIndex = index;
      leaderSnapshots++;
    }
  }

  private void requireLeader(long term) {
    RaftNode n1 = replicas.get("n1").node();
    if (n1.role() != RaftNode.Role.LEADER || n1.term() != term) {
      throw new IllegalStateException("n1 lost leadership: " + n1.status());
    }
  }

  /** Runs load rounds until a membership change has committed. */
  private void change(Consumer<Consumer<Outcome>> submit, String what) {
    Outcome[] done = new Outcome[1];
    submit.accept(o -> done[0] = o);
    for (int i = 0; done[0] == null; i++) {
      if (i == 100_000) {
        throw new IllegalStateException(what + " did not commit");
      }
      round(true);
    }
    if (!(done[0] instanceof Outcome.Applied)) {
      throw new IllegalStateException(what + " failed: " + done[0]);
    }
  }

  private Result run() {
    long start = System.nanoTime();
    HeapPeak.reset();
    for (int i = 0; i < FOUNDERS.size(); i++) {
      start(FOUNDERS.get(i), MEMBERS, i + 1);
    }
    Replica n1 = replicas.get("n1");
    // Any node may win the first election; leadership then moves to n1, the node that snapshots.
    for (int i = 0; n1.node().role() != RaftNode.Role.LEADER; i++) {
      if (i == 10_000) {
        throw new IllegalStateException("n1 did not become the leader");
      }
      for (Replica r : replicas.values()) {
        if (r != n1 && r.node().role() == RaftNode.Role.LEADER && r.node().transferee().isEmpty()) {
          r.node().transferLeadership("n1");
        }
      }
      replicas.values().forEach(Replica::tick);
      deliver();
    }
    long term = n1.node().term();

    long leaderSnapshotNanos = 0;
    while (n1.node().log().snapshot().index() == 0) {
      long t0 = System.nanoTime();
      round(true);
      leaderSnapshotNanos = Math.max(leaderSnapshotNanos, System.nanoTime() - t0);
      requireLeader(term);
      if (proposed > o.snapshotEvery() * 4) {
        throw new IllegalStateException("n1 did not snapshot");
      }
    }
    long snapshotIndex = n1.node().log().snapshot().index();
    long snapshotBytes = storages.get("n1").currentSnapshot().size();
    for (int i = 0; i < o.roundsBeforeWipe(); i++) {
      round(true);
    }
    requireLeader(term);

    // n3 stops and loses its directory and what was on its way to it.
    long wipedAt = replicas.get("n3").appliedIndex();
    storages.remove("n3").close();
    replicas.remove("n3");
    machines.remove("n3");
    wire.get("n3").clear();
    delete(dir.resolve("n3"));
    long wiped = System.nanoTime();
    counting = true;
    // n1 and n2 are a majority of the three, and then the whole of the two.
    change(cb -> n1.removeServer("n3", cb), "removing n3");
    start("n4", Configuration.EMPTY, 4);
    FillerMachine m4 = machines.get("n4");
    Replica n4 = replicas.get("n4");
    chunksSent = 0;
    change(cb -> n1.addServer(member("n4"), cb), "adding n4");
    long rounds = 0;
    while (m4.restores() == 0) {
      if (++rounds > 50_000_000L) {
        throw new IllegalStateException("n4 never restored a snapshot");
      }
      round(true);
    }
    long restored = System.nanoTime();
    counting = false;
    requireLeader(term);
    for (int i = 0; i < o.roundsAfterRestore(); i++) {
      round(true);
    }
    for (rounds = 0; ; rounds++) {
      if (rounds > 1_000_000) {
        throw new IllegalStateException("the cluster did not settle");
      }
      round(false);
      if (applied + failed == proposed
          && n1.node().config().isVoter("n4")
          && replicas.values().stream().allMatch(r -> r.appliedIndex() == n1.appliedIndex())) {
        break;
      }
    }
    long end = System.nanoTime();
    RaftNode n1Node = n1.node();
    boolean leaderHeld = n1Node.role() == RaftNode.Role.LEADER && n1Node.term() == term;
    FillerMachine m1 = machines.get("n1");
    return new Result(
        snapshotIndex,
        snapshotBytes,
        leaderSnapshots,
        wipedAt,
        proposed,
        applied,
        failed,
        appliedWhileCounting,
        chunksSent,
        wireBytes,
        machines.get("n2").restores(),
        m4.restores(),
        storages.get("n4").currentSnapshot().size(),
        n1.appliedIndex(),
        replicas.get("n2").appliedIndex(),
        n4.appliedIndex(),
        !n1Node.config().contains("n3"),
        n1Node.config().isVoter("n4") && n4.node().config().isVoter("n4"),
        m1.sameStateAs(machines.get("n2")) && m1.sameStateAs(m4),
        leaderHeld,
        leaderSnapshotNanos / 1_000_000,
        (restored - wiped - m4.restoreNanos()) / 1_000_000,
        m4.restoreNanos() / 1_000_000,
        (end - wiped) / 1_000_000,
        (end - start) / 1_000_000,
        HeapPeak.peak());
  }

  static void delete(Path dir) {
    if (!Files.exists(dir)) {
      return;
    }
    try (Stream<Path> files = Files.walk(dir)) {
      for (Path p : files.sorted(Comparator.reverseOrder()).toList()) {
        Files.delete(p);
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /**
   * {@code main dir filler chunkBytes perRound commandBytes snapshotEvery roundsBeforeWipe
   * roundsAfterRestore}; prints the result and the JVM's maximum heap.
   */
  public static void main(String[] args) {
    Options o =
        new Options(
            Long.parseLong(args[1]),
            Integer.parseInt(args[2]),
            Integer.parseInt(args[3]),
            Integer.parseInt(args[4]),
            Long.parseLong(args[5]),
            Integer.parseInt(args[6]),
            Integer.parseInt(args[7]));
    Result r = run(Path.of(args[0]), o);
    System.out.println(r);
    System.out.println("maxHeap=" + Runtime.getRuntime().maxMemory());
  }
}
