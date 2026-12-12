package io.github.laiwf94.keel.sim;

import static io.github.laiwf94.keel.replica.MachineSnapshots.bytes;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.kv.Command;
import io.github.laiwf94.keel.kv.KvMachine;
import io.github.laiwf94.keel.raft.ReadMode;
import io.github.laiwf94.keel.replica.StateMachine;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;

/** Simulated clients against a faulty cluster, with every history checked for linearizability. */
class KvSimulationTest {
  /**
   * One run. {@code completedAfterFaults} counts operations that finished after the fault period,
   * when the network is healed and every node is back: a cluster that recovers must serve them.
   */
  record Run(Simulation sim, History history, int retries, int completedAfterFaults) {}

  /** How long clients keep working after faults stop, inside the settle period. */
  static final long CLIENTS_AFTER_FAULTS_MS = 2_000;

  static Run run(long seed, Simulation.Options opts, Supplier<StateMachine> machines) {
    return run(new Simulation(seed, opts, machines), opts);
  }

  static Run run(Simulation sim, Simulation.Options opts) {
    return run(sim, opts, SimKvClient.Mix.KEYS);
  }

  static Run run(Simulation sim, Simulation.Options opts, SimKvClient.Mix mix) {
    History history = new History();
    List<String> keys = List.of("a", "b", "c");
    List<SimKvClient> clients =
        java.util.stream.IntStream.range(0, 4)
            .mapToObj(
                i ->
                    new SimKvClient(
                        i,
                        sim,
                        history,
                        keys,
                        opts.durationMs() + CLIENTS_AFTER_FAULTS_MS,
                        i % 2 == 0 ? ReadMode.LINEARIZABLE : ReadMode.LEASE,
                        mix))
            .toList();
    sim.startAll();
    clients.forEach(SimKvClient::start);
    sim.runUntil(opts.durationMs());
    int completedDuringFaults = history.completed();
    sim.settle(3_000);
    return new Run(
        sim,
        history,
        clients.stream().mapToInt(c -> c.retries).sum(),
        history.completed() - completedDuringFaults);
  }

  static void checkSeed(long seed, Simulation.Options opts) {
    checkSeed(seed, opts, SimKvClient.Mix.KEYS);
  }

  static void checkSeed(long seed, Simulation.Options opts, SimKvClient.Mix mix) {
    Run r = run(new Simulation(seed, opts, () -> new KvMachine(60_000, 1_000)), opts, mix);
    Optional<String> violation = Linearizability.check(r.history().ops);
    assertTrue(violation.isEmpty(), () -> violation.get());
    assertTrue(r.completedAfterFaults() > 0, "no operation completed after the faults stopped");
    r.sim().checkLogMatching();
    // Once settled, replicas at the same applied index hold identical state.
    var nodes = r.sim().nodes.values().stream().toList();
    long applied = nodes.get(0).replica.appliedIndex();
    for (var n : nodes) {
      if (n.replica.appliedIndex() == applied) {
        assertArrayEquals(bytes(nodes.get(0).machine), bytes(n.machine));
      }
    }
  }

  @Test
  void historiesAreLinearizableUnderFaults() {
    Seeds.run(300, seed -> checkSeed(seed, Simulation.Options.defaults()));
  }

  @Test
  void historiesAreLinearizableOnThreeNodes() {
    Seeds.run(100, seed -> checkSeed(seed, Simulation.Options.defaults().withNodes(3)));
  }

  @Test
  void leaseReadsStayLinearizableAtTheEdgeOfTheDriftBound() {
    // Rates within 10% either way: at worst 1.1 / 0.9 = 1.22, under electionTicks / leaseTicks.
    Seeds.run(200, seed -> checkSeed(seed, Simulation.Options.defaults().withDrift(0.1)));
  }

  @Test
  void historiesAreLinearizableWhileServersJoinAndLeave() {
    Seeds.run(
        300,
        seed -> {
          Simulation.Options opts = Simulation.Options.defaults();
          Simulation sim =
              new Simulation(seed, opts.withNodes(3), () -> new KvMachine(60_000, 1_000));
          sim.enableMembershipChanges(2);
          Run r = run(sim, opts);
          Optional<String> violation = Linearizability.check(r.history().ops);
          assertTrue(violation.isEmpty(), () -> violation.get() + "\n" + sim.membershipLog);
          sim.checkLogMatching();
          // Every current member converges on the same state.
          var leader = sim.leader().orElseThrow(() -> new AssertionError("no leader"));
          var members = leader.replica.node().config();
          sim.runUntil(sim.now() + 1_000);
          for (String id : members.ids()) {
            var n = sim.nodes.get(id);
            assertEquals(leader.replica.appliedIndex(), n.replica.appliedIndex(), id);
            assertArrayEquals(bytes(leader.machine), bytes(n.machine), id);
          }
        });
  }

  /** Range reads, TTLs, transactions and expiry sweeps, checked over the whole map. */
  @Test
  void rangesTtlsAndTransactionsAreLinearizableUnderFaults() {
    Seeds.run(200, seed -> checkSeed(seed, Simulation.Options.defaults(), SimKvClient.Mix.WIDE));
  }

  @Test
  void rangesTtlsAndTransactionsAreLinearizableOnThreeNodesWithDrift() {
    Seeds.run(
        100,
        seed ->
            checkSeed(
                seed,
                Simulation.Options.defaults().withNodes(3).withDrift(0.1),
                SimKvClient.Mix.WIDE));
  }

  /**
   * The wide mix does what it is for: across seeds, ranges and transactions are answered, clauses
   * fail as well as hold, and reads see keys gone after their TTL ran out with no delete. Under
   * faults an unanswered write to a key may take effect at any later time, which hides expiry from
   * this count for the rest of the run, so it is counted with and without faults.
   */
  @Test
  void wideRunsReadRangesFailClausesAndSeeKeysExpire() {
    AtomicInteger ranges = new AtomicInteger();
    AtomicInteger applied = new AtomicInteger();
    AtomicInteger failed = new AtomicInteger();
    AtomicInteger expired = new AtomicInteger();
    AtomicInteger expiredWithoutFaults = new AtomicInteger();
    LongStream.range(0, 40)
        .parallel()
        .forEach(
            seed -> {
              History h = wide(seed, Simulation.Options.defaults(), KvSimulationTest::kv).history();
              List<History.Op> answered =
                  h.ops.stream().filter(o -> o.ret != History.OPEN).toList();
              count(ranges, answered.stream().filter(o -> o.kind == History.Kind.RANGE).count());
              count(
                  applied,
                  answered.stream().filter(o -> o.kind == History.Kind.TXN && o.ok).count());
              count(
                  failed,
                  answered.stream().filter(o -> o.kind == History.Kind.TXN && !o.ok).count());
              count(expired, expiredReads(h.ops));
              Simulation.Options calm = Simulation.Options.defaults().withFaults(false);
              count(
                  expiredWithoutFaults,
                  expiredReads(wide(seed, calm, KvSimulationTest::kv).history().ops));
            });
    System.out.printf(
        "of 40 seeds: ranges %s, transactions applied %s and failed %s, keys seen to expire %s"
            + " (without faults %s)%n",
        ranges, applied, failed, expired, expiredWithoutFaults);
    assertEquals(40, ranges.get(), "range reads");
    assertEquals(40, applied.get(), "transactions applied");
    assertEquals(40, failed.get(), "transactions whose clause failed");
    assertTrue(expired.get() >= 20, "reads saw a key expire in only " + expired + " of 40");
    assertTrue(
        expiredWithoutFaults.get() >= 38,
        "without faults, reads saw a key expire in only " + expiredWithoutFaults + " of 40");
  }

  /**
   * Reads, of a key or a range, that found a key absent although the last write to it that had
   * returned before the read was called put it with a TTL, and no other write to it, answered or
   * not, could have taken effect before the read: the key can only have expired.
   */
  private static long expiredReads(List<History.Op> ops) {
    long n = 0;
    for (History.Op read : ops) {
      if (read.ret == History.OPEN) {
        continue;
      }
      List<String> absent = new ArrayList<>();
      if (read.kind == History.Kind.GET && read.readValue == null) {
        absent.add(read.key);
      } else if (read.kind == History.Kind.RANGE) {
        for (String k : List.of("a", "b", "c")) {
          if (read.range.contains(k) && read.items.stream().noneMatch(i -> i.key().equals(k))) {
            absent.add(k);
          }
        }
      }
      for (String key : absent) {
        History.Op last = null;
        boolean concurrent = false;
        for (History.Op w : ops) {
          if (!writes(w, key)) {
            continue;
          }
          if (w.ret < read.call) {
            if (w.ok && (last == null || w.ret > last.ret)) {
              last = w;
            }
          } else if (w.call < read.ret) {
            concurrent = true;
          }
        }
        if (!concurrent && last != null && putsWithTtl(last, key)) {
          n++;
        }
      }
    }
    return n;
  }

  private static boolean writes(History.Op w, String key) {
    return switch (w.kind) {
      case PUT, DELETE -> w.key.equals(key);
      case TXN -> w.mutations.stream().anyMatch(m -> m.key().equals(key));
      case GET, RANGE -> false;
    };
  }

  private static boolean putsWithTtl(History.Op w, String key) {
    return w.kind == History.Kind.TXN
        ? w.mutations.stream().anyMatch(m -> m.key().equals(key) && m.ttlMs() > 0)
        : w.kind == History.Kind.PUT && w.ttlMs > 0;
  }

  private static KvMachine kv() {
    return new KvMachine(60_000, 1_000);
  }

  private static Run wide(long seed, Simulation.Options opts, Supplier<StateMachine> machines) {
    return run(new Simulation(seed, opts, machines), opts, SimKvClient.Mix.WIDE);
  }

  /** A replica that changes some commands before applying them, to check the checker. */
  static final class Rewriting implements StateMachine {
    final KvMachine inner = new KvMachine(60_000, 1_000);
    private final UnaryOperator<Command> rewrite;

    Rewriting(UnaryOperator<Command> rewrite) {
      this.rewrite = rewrite;
    }

    @Override
    public byte[] apply(long index, byte[] command) {
      return inner.apply(index, rewrite.apply(Command.decode(command)).encode());
    }

    @Override
    public void snapshot(OutputStream out) throws IOException {
      inner.snapshot(out);
    }

    @Override
    public void restore(InputStream in) throws IOException {
      inner.restore(in);
    }
  }

  /** Keys written with a TTL never expire. */
  private static Command keepForever(Command c) {
    if (c.op() == Command.Op.PUT_TTL) {
      return Command.put(
          c.timestamp(), c.clientId(), c.seq(), c.key(), c.value(), c.expectedVersion());
    }
    if (c.op() == Command.Op.TXN) {
      List<Command.Mutation> kept =
          c.mutations().stream()
              .map(m -> m.ttlMs() > 0 ? Command.Mutation.put(m.key(), m.value()) : m)
              .toList();
      return Command.txn(c.timestamp(), c.clientId(), c.seq(), c.compares(), kept);
    }
    return c;
  }

  /** A transaction applies only its first write. */
  private static Command firstWriteOnly(Command c) {
    if (c.op() == Command.Op.TXN && c.mutations().size() > 1) {
      return Command.txn(
          c.timestamp(), c.clientId(), c.seq(), c.compares(), c.mutations().subList(0, 1));
    }
    return c;
  }

  @Test
  void checkerCatchesKeysThatOutliveTheirTtl() {
    assertCaught(() -> new Rewriting(KvSimulationTest::keepForever), "keys outliving their TTL");
  }

  @Test
  void checkerCatchesTransactionsThatApplyInPart() {
    assertCaught(() -> new Rewriting(KvSimulationTest::firstWriteOnly), "partial transactions");
  }

  private static void assertCaught(Supplier<StateMachine> machines, String what) {
    AtomicInteger caught = new AtomicInteger();
    LongStream.range(0, 20)
        .parallel()
        .forEach(
            seed -> {
              Run r = wide(seed, Simulation.Options.defaults().withFaults(false), machines);
              if (Linearizability.check(r.history().ops).isPresent()) {
                caught.incrementAndGet();
              }
            });
    assertTrue(caught.get() >= 15, "the checker noticed " + what + " in only " + caught + " of 20");
  }

  @Test
  void membershipChangesHappen() {
    Simulation.Options opts = Simulation.Options.defaults().withFaults(false);
    Simulation sim = new Simulation(5, opts.withNodes(3), () -> new KvMachine(60_000, 1_000));
    sim.enableMembershipChanges(2);
    run(sim, opts);
    long applied = sim.membershipLog.stream().filter(l -> l.contains("Applied")).count();
    assertTrue(applied >= 5, "only " + applied + " changes applied: " + sim.membershipLog);
    assertTrue(
        sim.membershipLog.stream().anyMatch(l -> l.contains("remove") && l.contains("Applied")));
  }

  /**
   * Seeds whose fault schedule keeps a majority down for the whole fault period, so no client
   * finishes anything until the cluster recovers (issue #23). The cluster must then serve clients.
   */
  @Test
  void clientsAreServedOnceAClusterThatWasDownThroughoutRecovers() {
    Run threeNodes =
        run(1709, Simulation.Options.defaults().withNodes(3), () -> new KvMachine(60_000, 1_000));
    assertEquals(
        threeNodes.history().completed(),
        threeNodes.completedAfterFaults(),
        "seed 1709 keeps a majority down for the whole fault period");
    assertTrue(threeNodes.completedAfterFaults() > 0, "nothing completed after recovery");
    assertTrue(Linearizability.check(threeNodes.history().ops).isEmpty());

    Run drift =
        run(5669, Simulation.Options.defaults().withDrift(0.1), () -> new KvMachine(60_000, 1_000));
    assertTrue(drift.completedAfterFaults() > 0, "nothing completed after recovery");
    assertTrue(Linearizability.check(drift.history().ops).isEmpty());
  }

  /** A replica that ignores sessions, so a retried write can apply twice. */
  static final class ForgetfulSessions implements StateMachine {
    final KvMachine inner = new KvMachine(60_000, 1_000);

    @Override
    public byte[] apply(long index, byte[] command) {
      Command c = Command.decode(command);
      if (c.op() == Command.Op.PUT) {
        c = Command.put(c.timestamp(), 0, 0, c.key(), c.value(), c.expectedVersion());
      } else if (c.op() == Command.Op.DELETE) {
        c = Command.delete(c.timestamp(), 0, 0, c.key(), c.expectedVersion());
      }
      return inner.apply(index, c.encode());
    }

    @Override
    public void snapshot(OutputStream out) throws IOException {
      inner.snapshot(out);
    }

    @Override
    public void restore(InputStream in) throws IOException {
      inner.restore(in);
    }
  }

  @Test
  void checkerCatchesAReplicaThatAppliesRetriesTwice() {
    AtomicInteger caught = new AtomicInteger();
    LongStream.range(0, 200)
        .parallel()
        .forEach(
            seed -> {
              Run r = run(seed, Simulation.Options.defaults(), ForgetfulSessions::new);
              if (Linearizability.check(r.history().ops).isPresent()) {
                caught.incrementAndGet();
              }
            });
    assertTrue(caught.get() > 0, "the checker never noticed duplicated writes");
  }

  @Test
  void snapshotsAndPowerLossesHappenInMostSeeds() {
    AtomicInteger withInstall = new AtomicInteger();
    AtomicInteger inChunks = new AtomicInteger();
    AtomicInteger withPowerLoss = new AtomicInteger();
    LongStream.range(0, 40)
        .parallel()
        .forEach(
            seed -> {
              Run r = run(seed, Simulation.Options.defaults(), () -> new KvMachine(60_000, 100));
              if (r.sim().snapshotsDelivered > 0) {
                withInstall.incrementAndGet();
              }
              if (r.sim().snapshotChunksDelivered >= 3 * r.sim().snapshotsDelivered + 1) {
                inChunks.incrementAndGet();
              }
              if (r.sim().powerLosses > 0) {
                withPowerLoss.incrementAndGet();
              }
            });
    assertTrue(withInstall.get() >= 20, "InstallSnapshot ran in only " + withInstall + " of 40");
    // Snapshots span several chunks, so transfers are cut up by the faults of the run.
    assertTrue(
        inChunks.get() >= 20, "snapshots went over in chunks in only " + inChunks + " of 40");
    assertTrue(withPowerLoss.get() >= 20, "power loss hit only " + withPowerLoss + " of 40");
  }

  /**
   * Snapshot chunk faults are on by default: across seeds, chunks are lost, held back behind later
   * ones and corrupted, both ends of a transfer crash between two chunks, and followers whose
   * transfer was cut still install a snapshot once they are back.
   */
  @Test
  void snapshotChunkFaultsHappenInMostSeeds() {
    AtomicInteger lost = new AtomicInteger();
    AtomicInteger heldBack = new AtomicInteger();
    AtomicInteger corrupted = new AtomicInteger();
    AtomicInteger crashes = new AtomicInteger();
    AtomicInteger resumed = new AtomicInteger();
    LongStream.range(0, 40)
        .parallel()
        .forEach(
            seed -> {
              Simulation sim =
                  run(seed, Simulation.Options.defaults(), () -> new KvMachine(60_000, 100)).sim();
              count(lost, sim.chunksLost);
              count(heldBack, sim.chunksHeldBack);
              count(corrupted, sim.chunksCorrupted);
              count(crashes, sim.midTransferCrashes);
              count(resumed, sim.installsAfterMidTransferCrash);
            });
    System.out.printf(
        "of 40 seeds: chunks lost %s, held back %s, corrupted %s; crashes mid-transfer %s;"
            + " installs after a cut transfer %s%n",
        lost, heldBack, corrupted, crashes, resumed);
    assertTrue(lost.get() >= 30, "chunks lost in only " + lost + " of 40");
    assertTrue(heldBack.get() >= 30, "chunks held back in only " + heldBack + " of 40");
    assertTrue(corrupted.get() >= 20, "chunks corrupted in only " + corrupted + " of 40");
    assertTrue(crashes.get() >= 18, "crashes mid-transfer in only " + crashes + " of 40");
    assertTrue(resumed.get() >= 15, "installs after a cut transfer in only " + resumed + " of 40");
  }

  /** One-way partitions and every kind of disk fault are on by default and turn up across seeds. */
  @Test
  void oneWayPartitionsAndDiskFaultsHappenInMostSeeds() {
    AtomicInteger oneWay = new AtomicInteger();
    AtomicInteger slow = new AtomicInteger();
    AtomicInteger stalls = new AtomicInteger();
    AtomicInteger failures = new AtomicInteger();
    AtomicInteger late = new AtomicInteger();
    LongStream.range(0, 40)
        .parallel()
        .forEach(
            seed -> {
              Simulation sim =
                  run(seed, Simulation.Options.defaults(), () -> new KvMachine(60_000, 1_000))
                      .sim();
              count(oneWay, sim.oneWayFaults);
              count(slow, sim.slowSyncs);
              count(stalls, sim.diskStalls);
              count(failures, sim.fsyncFailures);
              count(late, sim.lateTicks);
            });
    assertEquals(40, oneWay.get(), "one-way partitions");
    assertEquals(40, slow.get(), "slow syncs");
    assertTrue(stalls.get() >= 25, "disk stalls in only " + stalls + " of 40");
    assertTrue(failures.get() >= 10, "fsync failures in only " + failures + " of 40");
    assertTrue(late.get() >= 25, "ticks caught up after a stall in only " + late + " of 40");
  }

  private static void count(AtomicInteger seeds, long events) {
    if (events > 0) {
      seeds.incrementAndGet();
    }
  }

  @Test
  void clientsMakeProgress() {
    Run r =
        run(3, Simulation.Options.defaults().withFaults(false), () -> new KvMachine(60_000, 10));
    assertTrue(r.history().completed() > 300, "completed " + r.history().completed());
    assertEquals(0, r.retries() > 50 ? 1 : 0, "too many retries without faults: " + r.retries());
  }
}
