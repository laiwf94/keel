package io.github.laiwf94.keel.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.kv.Command;
import io.github.laiwf94.keel.kv.KvMachine;
import io.github.laiwf94.keel.kv.Result;
import io.github.laiwf94.keel.obs.Log;
import io.github.laiwf94.keel.obs.Metrics;
import io.github.laiwf94.keel.raft.Configuration;
import io.github.laiwf94.keel.raft.Entry;
import io.github.laiwf94.keel.raft.HardState;
import io.github.laiwf94.keel.raft.MemStorage;
import io.github.laiwf94.keel.raft.Member;
import io.github.laiwf94.keel.raft.Message;
import io.github.laiwf94.keel.raft.RaftNode;
import io.github.laiwf94.keel.raft.RaftOptions;
import io.github.laiwf94.keel.raft.Snapshot;
import io.github.laiwf94.keel.raft.SnapshotSink;
import io.github.laiwf94.keel.raft.Storage;
import io.github.laiwf94.keel.replica.Outcome;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class NodeLoopTest {
  final List<NodeLoop> loops = new ArrayList<>();
  final ByteArrayOutputStream logs = new ByteArrayOutputStream();
  final Map<String, NodeLoop> byId = new ConcurrentHashMap<>();
  final Set<String> cut = ConcurrentHashMap.newKeySet();
  int maxPendingWrites = 1_000;

  @AfterEach
  void stop() {
    loops.forEach(NodeLoop::close);
  }

  static Configuration config(int n) {
    List<Member> ms = new ArrayList<>();
    for (int i = 1; i <= n; i++) {
      ms.add(new Member("n" + i, "h:1", "h:2", true));
    }
    return new Configuration(ms);
  }

  NodeLoop loop(String id, Configuration c, Storage storage, Runnable onFatal) {
    Log log =
        new Log(
            id,
            new PrintStream(logs, true, StandardCharsets.UTF_8),
            Clock.systemUTC(),
            Log.Level.INFO);
    NodeLoop l =
        new NodeLoop(
            id,
            c,
            RaftOptions.DEFAULTS,
            storage,
            new KvMachine(60_000, 100),
            m -> {
              NodeLoop to = byId.get(m.to());
              if (to != null && !cut.contains(m.from()) && !cut.contains(m.to())) {
                to.receive(m);
              }
            },
            1_000,
            new NodeLoop.Settings(5, 1_000, 64, maxPendingWrites),
            log,
            new Metrics(),
            onFatal);
    byId.put(id, l);
    loops.add(l);
    l.start();
    return l;
  }

  static void await(BooleanSupplier cond) throws InterruptedException {
    long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (!cond.getAsBoolean()) {
      assertTrue(System.nanoTime() < deadline, "timed out");
      Thread.sleep(2);
    }
  }

  NodeLoop leader() {
    return loops.stream()
        .filter(l -> l.status().role() == RaftNode.Role.LEADER && !cut.contains(l.status().id()))
        .findFirst()
        .orElse(null);
  }

  static byte[] put(String k, String v) {
    return Command.put(0, 0, 0, k, v.getBytes(StandardCharsets.UTF_8), -1).encode();
  }

  @Test
  void writesAreAcknowledgedAfterApplyAndReadableInEveryMode() throws Exception {
    for (int i = 1; i <= 3; i++) {
      loop("n" + i, config(3), new MemStorage(), () -> {});
    }
    await(() -> leader() != null);
    NodeLoop leader = leader();
    Outcome o = leader.propose(put("k", "v")).get(5, TimeUnit.SECONDS);
    Outcome.Applied a = assertInstanceOf(Outcome.Applied.class, o);
    assertEquals(Result.Status.OK, Result.decode(a.result()).status());
    assertTrue(leader.status().appliedIndex() >= a.index());
    KvMachine kv = (KvMachine) leader.machine();
    for (Consistency c : Consistency.values()) {
      ReadResult<String> r =
          leader
              .read(c, () -> new String(kv.get("k").orElseThrow().bytes(), StandardCharsets.UTF_8))
              .get(5, TimeUnit.SECONDS);
      assertEquals("v", ((ReadResult.Value<String>) r).value(), c.name());
    }
    NodeLoop follower = loops.stream().filter(l -> l != leader).findFirst().orElseThrow();
    // A follower serves a linearizable read through the leader, after applying the write, and
    // sends lease reads to the leader.
    KvMachine followerKv = (KvMachine) follower.machine();
    ReadResult<String> forwarded =
        follower
            .read(
                Consistency.LINEARIZABLE,
                () -> new String(followerKv.get("k").orElseThrow().bytes(), StandardCharsets.UTF_8))
            .get(5, TimeUnit.SECONDS);
    ReadResult.Value<?> fv = assertInstanceOf(ReadResult.Value.class, forwarded);
    assertEquals("v", fv.value());
    assertTrue(fv.appliedIndex() >= a.index());
    assertInstanceOf(
        ReadResult.NotLeader.class,
        follower.read(Consistency.LEASE, () -> 1).get(5, TimeUnit.SECONDS));
    assertInstanceOf(
        Outcome.NotLeader.class, follower.propose(put("a", "b")).get(5, TimeUnit.SECONDS));
    assertTrue(logs.toString(StandardCharsets.UTF_8).contains("\"event\":\"role\""));
    assertTrue(leader.isRunning());
    assertTrue(leader.execute(() -> {}));
    assertEquals(leader.status().id(), leader.member(leader.status().id()).orElseThrow().id());
  }

  /**
   * Beyond the limit a write is refused at once, without reaching the log, and the writes already
   * waiting are not disturbed. Answers lower the count, and so does a write the loop never took.
   */
  @Test
  void writesBeyondThePendingLimitAreRefusedAtOnce() throws Exception {
    maxPendingWrites = 4;
    StallingStorage disk = new StallingStorage();
    NodeLoop n = loop("n1", config(1), disk, () -> {});
    await(() -> n.status().role() == RaftNode.Role.LEADER);
    disk.stallMs = 1_500;
    List<java.util.concurrent.CompletableFuture<Outcome>> admitted = new ArrayList<>();
    admitted.add(n.propose(put("k0", "v")));
    assertTrue(disk.stalled.await(5, TimeUnit.SECONDS));
    for (int i = 1; i < 4; i++) {
      admitted.add(n.propose(put("k" + i, "v")));
    }
    assertEquals(4, n.pendingWrites());
    long lastIndex = n.status().lastIndex();
    var refused = n.propose(put("over", "v"));
    assertTrue(refused.isDone(), "refused without waiting for the loop");
    Outcome.Rejected r = assertInstanceOf(Outcome.Rejected.class, refused.get());
    assertTrue(r.reason().startsWith(NodeLoop.OVERLOADED), r.reason());
    assertTrue(r.reason().contains("4 writes"), r.reason());
    assertEquals(4, n.pendingWrites());
    for (var f : admitted) {
      assertInstanceOf(Outcome.Applied.class, f.get(10, TimeUnit.SECONDS));
    }
    assertEquals(0, n.pendingWrites());
    assertEquals(lastIndex + 4, n.status().lastIndex(), "the refused write never reached the log");
    assertFalse(((KvMachine) n.machine()).get("over").isPresent());
    assertInstanceOf(Outcome.Applied.class, n.propose(put("after", "v")).get(10, TimeUnit.SECONDS));
    n.close();
    Outcome.Rejected stopped =
        assertInstanceOf(Outcome.Rejected.class, n.propose(put("x", "v")).get());
    assertTrue(stopped.reason().startsWith(NodeLoop.OVERLOADED), stopped.reason());
    assertEquals(0, n.pendingWrites(), "a write the loop never took is not counted");
  }

  @Test
  void settingsMustBePositive() {
    assertEquals(
        NodeLoop.Settings.DEFAULT_MAX_PENDING_WRITES,
        NodeLoop.Settings.DEFAULTS.maxPendingWrites());
    assertThrows(IllegalArgumentException.class, () -> new NodeLoop.Settings(0, 1, 1, 1));
    assertThrows(IllegalArgumentException.class, () -> new NodeLoop.Settings(1, 0, 1, 1));
    assertThrows(IllegalArgumentException.class, () -> new NodeLoop.Settings(1, 1, 0, 1));
    assertThrows(IllegalArgumentException.class, () -> new NodeLoop.Settings(1, 1, 1, 0));
    assertThrows(IllegalArgumentException.class, () -> new NodeLoop.Settings(1, 1, 1, 1, 0, 1));
    assertThrows(IllegalArgumentException.class, () -> new NodeLoop.Settings(1, 1, 1, 1, 1, -1));
    assertEquals(0, new NodeLoop.Settings(1, 1, 1, 1, 1, 0).readyMaxApplyLag());
  }

  @Test
  void aWriteWithoutAMajorityIsNeverAcknowledged() throws Exception {
    for (int i = 1; i <= 3; i++) {
      loop("n" + i, config(3), new MemStorage(), () -> {});
    }
    await(() -> leader() != null);
    NodeLoop leader = leader();
    for (NodeLoop l : loops) {
      if (l != leader) {
        cut.add(l.status().id());
      }
    }
    var pending = leader.propose(put("k", "v"));
    Thread.sleep(300);
    // The isolated leader steps down; the write is reported as unknown, never as applied.
    Outcome o = pending.get(5, TimeUnit.SECONDS);
    assertInstanceOf(Outcome.Unknown.class, o);
  }

  @Test
  void membershipCallsGoThroughTheLoop() throws Exception {
    NodeLoop n1 = loop("n1", config(1), new MemStorage(), () -> {});
    await(() -> n1.status().role() == RaftNode.Role.LEADER);
    assertInstanceOf(
        Outcome.Applied.class,
        n1.addServer(new Member("n2", "h:1", "h:2", true)).get(5, TimeUnit.SECONDS));
    assertInstanceOf(Outcome.Applied.class, n1.removeServer("n2").get(5, TimeUnit.SECONDS));
    await(() -> logs.toString(StandardCharsets.UTF_8).contains("\"event\":\"configuration\""));
  }

  @Test
  void aCompletedMembershipChangeIsAlreadyInTheStatus() throws Exception {
    // HttpApi answers a membership change with status().config(), read as soon as the future
    // completes, so the change must be published before the future completes.
    NodeLoop n1 = loop("n1", config(1), new MemStorage(), () -> {});
    await(() -> n1.status().role() == RaftNode.Role.LEADER);
    for (int i = 0; i < 200; i++) {
      Member m = new Member("n9", "h:1", "h:2", false);
      assertInstanceOf(Outcome.Applied.class, n1.addServer(m).get(5, TimeUnit.SECONDS));
      assertTrue(n1.status().config().contains("n9"), "add " + i);
      assertInstanceOf(Outcome.Applied.class, n1.removeServer("n9").get(5, TimeUnit.SECONDS));
      assertFalse(n1.status().config().contains("n9"), "remove " + i);
    }
  }

  @Test
  void storageFailureStopsTheNode() throws Exception {
    CountDownLatch fatal = new CountDownLatch(1);
    Storage failing =
        new Storage() {
          final MemStorage inner = new MemStorage();

          @Override
          public State load() {
            return inner.load();
          }

          @Override
          public void saveHardState(HardState state) {
            inner.saveHardState(state);
          }

          @Override
          public void append(List<Entry> entries) {
            inner.append(entries);
          }

          @Override
          public SnapshotSink beginSnapshot() {
            return inner.beginSnapshot();
          }

          @Override
          public void saveSnapshot(Snapshot snapshot, List<Entry> remaining) {
            inner.saveSnapshot(snapshot, remaining);
          }

          @Override
          public void sync() {
            throw new io.github.laiwf94.keel.storage.StorageException("disk on fire");
          }
        };
    NodeLoop n = loop("n1", config(1), failing, fatal::countDown);
    assertTrue(fatal.await(5, TimeUnit.SECONDS));
    await(() -> !n.isRunning());
    assertTrue(logs.toString(StandardCharsets.UTF_8).contains("disk on fire"));
    Outcome o = n.propose(put("k", "v")).get(1, TimeUnit.SECONDS);
    assertInstanceOf(Outcome.Rejected.class, o);
    assertInstanceOf(
        ReadResult.Failed.class, n.read(Consistency.STALE, () -> 1).get(1, TimeUnit.SECONDS));
    n.receive(new Message.VoteRequest("n2", "n1", 1, 0, 0, false));
  }

  /**
   * Closing a node whose loop is inside an fsync interrupts it, and the interrupted sync throws, as
   * {@code FileChannel.force} does with ClosedByInterruptException. That is a clean stop, not a
   * storage failure: the command line's fatal handler would halt the JVM with exit code 70 (#88).
   */
  @Test
  void closingDuringAnFsyncIsNotAFatalStorageError() throws Exception {
    CountDownLatch inSync = new CountDownLatch(1);
    java.util.concurrent.atomic.AtomicInteger fatals =
        new java.util.concurrent.atomic.AtomicInteger();
    StallingStorage disk =
        new StallingStorage() {
          @Override
          public void sync() {
            if (stallMs > 0) {
              inSync.countDown();
              try {
                Thread.sleep(60_000);
              } catch (InterruptedException e) {
                throw new io.github.laiwf94.keel.storage.StorageException(
                    "sync failed: " + new java.nio.channels.ClosedByInterruptException(), e);
              }
            }
            super.sync();
          }
        };
    NodeLoop n = loop("n1", config(1), disk, fatals::incrementAndGet);
    await(() -> n.status().role() == RaftNode.Role.LEADER);
    disk.stallMs = 1;
    var pending = n.propose(put("k", "v"));
    assertTrue(inSync.await(5, TimeUnit.SECONDS));
    n.close();
    assertFalse(n.isRunning());
    assertEquals(0, fatals.get());
    String out = logs.toString(StandardCharsets.UTF_8);
    assertTrue(out.contains("stopped_mid_task"), out);
    assertFalse(out.contains("\"fatal\""), out);
    // The write was never acknowledged.
    assertFalse(pending.isDone() && pending.get() instanceof Outcome.Applied);
  }

  /** Memory storage whose next sync with something to write can be made to hang. */
  static class StallingStorage implements Storage {
    final MemStorage inner = new MemStorage();
    volatile long stallMs;
    final CountDownLatch stalled = new CountDownLatch(1);
    private boolean dirty;

    @Override
    public State load() {
      return inner.load();
    }

    @Override
    public void saveHardState(HardState state) {
      dirty = true;
      inner.saveHardState(state);
    }

    @Override
    public void append(List<Entry> entries) {
      dirty |= !entries.isEmpty();
      inner.append(entries);
    }

    @Override
    public SnapshotSink beginSnapshot() {
      return inner.beginSnapshot();
    }

    @Override
    public void saveSnapshot(Snapshot snapshot, List<Entry> remaining) {
      dirty = true;
      inner.saveSnapshot(snapshot, remaining);
    }

    @Override
    public void sync() {
      long ms = stallMs;
      boolean writes = dirty;
      dirty = false;
      if (ms > 0 && writes) {
        stallMs = 0;
        stalled.countDown();
        try {
          Thread.sleep(ms);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      inner.sync();
    }
  }

  /**
   * A leader whose fsync hangs for a second is replaced, and a lease read that was queued during
   * the hang must not be answered from the old leader's lease when the fsync returns: the loop has
   * to count the time it spent blocked before it runs the read.
   */
  @Test
  void aLeaderPausedInAnFsyncDoesNotServeAStaleLeaseRead() throws Exception {
    Map<String, StallingStorage> disks = new java.util.HashMap<>();
    for (int i = 1; i <= 3; i++) {
      StallingStorage d = new StallingStorage();
      disks.put("n" + i, d);
      loop("n" + i, config(3), d, () -> {});
    }
    await(() -> leader() != null);
    NodeLoop old = leader();
    String oldId = old.status().id();
    assertInstanceOf(Outcome.Applied.class, old.propose(put("k", "v1")).get(5, TimeUnit.SECONDS));
    // Let the lease renew so that it is valid when the fsync hangs.
    Thread.sleep(50);
    disks.get(oldId).stallMs = 1_000;
    var stuck = old.propose(put("k", "v-stuck"));
    assertTrue(disks.get(oldId).stalled.await(5, TimeUnit.SECONDS));
    cut.add(oldId);

    await(() -> leader() != null);
    NodeLoop next = leader();
    assertInstanceOf(Outcome.Applied.class, next.propose(put("k", "v2")).get(5, TimeUnit.SECONDS));

    KvMachine kv = (KvMachine) old.machine();
    ReadResult<String> r =
        old.read(
                Consistency.LEASE,
                () -> new String(kv.get("k").orElseThrow().bytes(), StandardCharsets.UTF_8))
            .get(5, TimeUnit.SECONDS);
    assertTrue(
        !(r instanceof ReadResult.Value<String> v) || v.value().equals("v2"),
        "the deposed leader answered a lease read with a stale value: " + r);
    // Followers may have acknowledged the write before the cut, so it can commit; it cannot be lost
    // silently.
    Outcome o = stuck.get(5, TimeUnit.SECONDS);
    assertTrue(o instanceof Outcome.Applied || o instanceof Outcome.Unknown, o.toString());
  }

  /**
   * The target's disk stalls as it starts the election TimeoutNow asked for, so the leader gives
   * the transfer up before the target's vote requests go out. The target still wins, and the
   * transfer is reported as done rather than failed.
   */
  @Test
  void aTargetThatStartsItsElectionLateIsReportedAsTheNewLeader() throws Exception {
    Map<String, StallingStorage> disks = new java.util.HashMap<>();
    for (int i = 1; i <= 3; i++) {
      StallingStorage d = new StallingStorage();
      disks.put("n" + i, d);
      loop("n" + i, config(3), d, () -> {});
    }
    await(() -> leader() != null);
    NodeLoop old = leader();
    String oldId = old.status().id();
    long term = old.status().term();
    assertInstanceOf(Outcome.Applied.class, old.propose(put("k", "v1")).get(5, TimeUnit.SECONDS));
    String target = oldId.equals("n1") ? "n2" : "n1";
    await(() -> byId.get(target).status().appliedIndex() >= old.status().commitIndex());
    // Ten election timeouts of 5 ms ticks: the leader gives the transfer up long before.
    disks.get(target).stallMs = 500;
    TransferOutcome o =
        old.transferLeadership(Optional.of(target), Duration.ofSeconds(3)).get(5, TimeUnit.SECONDS);
    assertTrue(disks.get(target).stalled.await(0, TimeUnit.SECONDS), "the target never stalled");
    assertEquals(new TransferOutcome.Transferred(target, term + 1), o);
    assertEquals(RaftNode.Role.LEADER, byId.get(target).status().role());
  }

  /**
   * As above, but the old leader takes a write once it has given the transfer up, so the target's
   * late election fails for want of an up-to-date log. Whoever leads next, the old leader never
   * reports leadership as handed to itself.
   */
  @Test
  void aTransferWhoseTargetLosesItsLateElectionIsNotReportedAsHandedToTheOldLeader()
      throws Exception {
    Map<String, StallingStorage> disks = new java.util.HashMap<>();
    for (int i = 1; i <= 3; i++) {
      StallingStorage d = new StallingStorage();
      disks.put("n" + i, d);
      loop("n" + i, config(3), d, () -> {});
    }
    await(() -> leader() != null);
    NodeLoop old = leader();
    String oldId = old.status().id();
    assertInstanceOf(Outcome.Applied.class, old.propose(put("k", "v1")).get(5, TimeUnit.SECONDS));
    String target = oldId.equals("n1") ? "n2" : "n1";
    await(() -> byId.get(target).status().appliedIndex() >= old.status().commitIndex());
    disks.get(target).stallMs = 500;
    var transfer = old.transferLeadership(Optional.of(target), Duration.ofSeconds(3));
    assertTrue(disks.get(target).stalled.await(5, TimeUnit.SECONDS));
    // Proposals are taken again once the transfer is given up, an election timeout after
    // TimeoutNow; the write then commits with the third node while the target is stalled.
    Outcome w = null;
    for (int i = 0; i < 200 && !(w instanceof Outcome.Applied); i++) {
      w = old.propose(put("k", "v2")).get(5, TimeUnit.SECONDS);
      if (!(w instanceof Outcome.Applied)) {
        Thread.sleep(5);
      }
    }
    assertInstanceOf(Outcome.Applied.class, w);
    TransferOutcome o = transfer.get(5, TimeUnit.SECONDS);
    assertTrue(
        o instanceof TransferOutcome.Transferred t
            ? !t.leader().equals(oldId)
            : o instanceof TransferOutcome.Failed f && f.reason().contains("leads again"),
        o.toString());
  }

  /**
   * The old leader votes for the target and then stalls in the fsync of its vote until after the
   * transfer's deadline, so the target's win reaches it late. The election was under way at the
   * deadline, so it gets one more election timeout, and the transfer is reported as done.
   */
  @Test
  void anElectionUnderWayAtTheDeadlineStillReportsTheNewLeader() throws Exception {
    Map<String, StallingStorage> disks = new java.util.HashMap<>();
    for (int i = 1; i <= 3; i++) {
      StallingStorage d = new StallingStorage();
      disks.put("n" + i, d);
      loop("n" + i, config(3), d, () -> {});
    }
    await(() -> leader() != null);
    NodeLoop old = leader();
    String oldId = old.status().id();
    long term = old.status().term();
    assertInstanceOf(Outcome.Applied.class, old.propose(put("k", "v1")).get(5, TimeUnit.SECONDS));
    String target = oldId.equals("n1") ? "n2" : "n1";
    for (NodeLoop l : loops) {
      await(() -> l.status().appliedIndex() >= old.status().commitIndex());
    }
    // The old leader's next write to disk is the vote it casts for the target.
    disks.get(oldId).stallMs = 80;
    var transfer = old.transferLeadership(Optional.of(target), Duration.ofMillis(60));
    assertTrue(disks.get(oldId).stalled.await(5, TimeUnit.SECONDS), "the old leader never voted");
    // While it is stalled the target wins with the third node's vote, and the old leader hears
    // nothing of it until after the deadline.
    cut.add(oldId);
    Thread.sleep(85);
    cut.remove(oldId);
    assertEquals(
        new TransferOutcome.Transferred(target, term + 1), transfer.get(5, TimeUnit.SECONDS));
  }

  @Test
  void ticksSinceCountsWholeTickPeriods() {
    assertEquals(0, NodeLoop.ticksSince(100, 109, 10));
    assertEquals(1, NodeLoop.ticksSince(100, 110, 10));
    assertEquals(100, NodeLoop.ticksSince(100, 1_105, 10));
    assertEquals(0, NodeLoop.ticksSince(100, 50, 10), "never negative");
    // nanoTime may be negative and may wrap; only differences count.
    assertEquals(1, NodeLoop.ticksSince(Long.MAX_VALUE - 4, Long.MIN_VALUE + 5, 10));
  }

  @Test
  void consistencyNamesParse() {
    assertEquals(Consistency.LEASE, Consistency.parse("lease").orElseThrow());
    assertTrue(Consistency.parse("LEASE").isEmpty());
    assertThrows(Exception.class, () -> Consistency.parse("bogus").orElseThrow());
  }
}
