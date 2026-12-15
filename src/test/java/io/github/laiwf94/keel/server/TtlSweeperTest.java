package io.github.laiwf94.keel.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.kv.Command;
import io.github.laiwf94.keel.kv.KvMachine;
import io.github.laiwf94.keel.obs.Log;
import io.github.laiwf94.keel.obs.Metrics;
import io.github.laiwf94.keel.raft.Configuration;
import io.github.laiwf94.keel.raft.MemStorage;
import io.github.laiwf94.keel.raft.Member;
import io.github.laiwf94.keel.raft.RaftNode;
import io.github.laiwf94.keel.raft.RaftOptions;
import io.github.laiwf94.keel.replica.Outcome;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class TtlSweeperTest {
  /** A clock the test moves by hand. */
  static final class HandClock extends Clock {
    final AtomicLong millis = new AtomicLong();

    @Override
    public ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return this;
    }

    @Override
    public Instant instant() {
      return Instant.ofEpochMilli(millis.get());
    }

    @Override
    public long millis() {
      return millis.get();
    }
  }

  final List<NodeLoop> loops = new ArrayList<>();
  final Map<String, NodeLoop> byId = new ConcurrentHashMap<>();
  final ByteArrayOutputStream logs = new ByteArrayOutputStream();
  final List<TtlSweeper> sweepers = new ArrayList<>();

  @AfterEach
  void stop() {
    sweepers.forEach(TtlSweeper::close);
    loops.forEach(NodeLoop::close);
  }

  Log log(String id) {
    return new Log(
        id, new PrintStream(logs, true, StandardCharsets.UTF_8), Clock.systemUTC(), Log.Level.INFO);
  }

  void startCluster(int n) {
    List<Member> ms = new ArrayList<>();
    for (int i = 1; i <= n; i++) {
      ms.add(new Member("n" + i, "h:1", "h:2", true));
    }
    Configuration c = new Configuration(ms);
    for (Member m : ms) {
      NodeLoop l =
          new NodeLoop(
              m.id(),
              c,
              RaftOptions.DEFAULTS,
              new MemStorage(),
              new KvMachine(60_000, 100),
              msg -> {
                NodeLoop to = byId.get(msg.to());
                if (to != null) {
                  to.receive(msg);
                }
              },
              1_000_000,
              new NodeLoop.Settings(5, 10_000, 256, 1_000),
              log(m.id()),
              new Metrics(),
              () -> {});
      byId.put(m.id(), l);
      loops.add(l);
      l.start();
    }
  }

  NodeLoop awaitLeader() throws InterruptedException {
    long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (System.nanoTime() < deadline) {
      for (NodeLoop l : loops) {
        if (l.status().role() == RaftNode.Role.LEADER) {
          return l;
        }
      }
      Thread.sleep(5);
    }
    throw new AssertionError("no leader");
  }

  static KvMachine kv(NodeLoop l) {
    return (KvMachine) l.machine();
  }

  /** Runs {@code q} on the loop's thread against its machine. */
  static <T> T query(NodeLoop l, Function<KvMachine, T> q) throws Exception {
    ReadResult<T> r = l.read(Consistency.STALE, () -> q.apply(kv(l))).get(5, TimeUnit.SECONDS);
    if (r instanceof ReadResult.Value<T> v) {
      return v.value();
    }
    throw new AssertionError("read failed: " + r);
  }

  static void propose(NodeLoop l, List<Command> commands) throws Exception {
    List<CompletableFuture<Outcome>> fs = new ArrayList<>();
    for (Command c : commands) {
      fs.add(l.propose(c.encode()));
      if (fs.size() == 500) {
        for (CompletableFuture<Outcome> f : fs) {
          assertInstanceOf(Outcome.Applied.class, f.get(10, TimeUnit.SECONDS));
        }
        fs.clear();
      }
    }
    for (CompletableFuture<Outcome> f : fs) {
      assertInstanceOf(Outcome.Applied.class, f.get(10, TimeUnit.SECONDS));
    }
  }

  /** Waits until every loop has applied {@code index}. */
  void awaitApplied(long index) throws InterruptedException {
    long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (loops.stream().anyMatch(l -> l.status().appliedIndex() < index)) {
      assertTrue(System.nanoTime() < deadline, "followers did not catch up");
      Thread.sleep(5);
    }
  }

  TtlSweeper sweeper(NodeLoop l, Clock clock, Metrics metrics) {
    TtlSweeper s = new TtlSweeper(l, kv(l), clock, Duration.ofMillis(10), log("sweep"), metrics);
    sweepers.add(s);
    return s;
  }

  static long metric(Metrics m, String name) {
    for (String line : m.render().lines().toList()) {
      if (line.startsWith(name + " ")) {
        return Long.parseLong(line.substring(name.length() + 1).trim());
      }
    }
    throw new AssertionError(name + " not in " + m.render());
  }

  static byte[] v() {
    return "v".getBytes(StandardCharsets.UTF_8);
  }

  @Test
  void theLeaderRemovesABacklogInBoundedBatchesThroughTheLog() throws Exception {
    startCluster(3);
    NodeLoop leader = awaitLeader();
    List<Command> puts = new ArrayList<>();
    for (int i = 0; i < 2_500; i++) {
      puts.add(Command.putWithTtl(1_000, 0, 0, "short" + i, v(), -1, 500));
    }
    for (int i = 0; i < 3; i++) {
      puts.add(Command.putWithTtl(1_000, 0, 0, "long" + i, v(), -1, 100_000));
    }
    puts.add(Command.put(1_000, 0, 0, "plain", v(), -1));
    propose(leader, puts);

    HandClock clock = new HandClock();
    // A follower never proposes, whatever its clock says.
    NodeLoop follower = loops.stream().filter(l -> l != leader).findFirst().orElseThrow();
    Metrics followerMetrics = new Metrics();
    clock.millis.set(1_000_000);
    assertEquals(0, sweeper(follower, clock, followerMetrics).sweep());
    assertEquals(0, metric(followerMetrics, "keel_ttl_sweeps_total"));

    Metrics metrics = new Metrics();
    TtlSweeper s = sweeper(leader, clock, metrics);
    // One millisecond before the first deadline there is nothing to do and nothing is proposed.
    clock.millis.set(1_499);
    long before = leader.status().lastIndex();
    assertEquals(0, s.sweep());
    assertEquals(0, metric(metrics, "keel_ttl_sweeps_total"));
    assertEquals(before, leader.status().lastIndex());

    // At the deadline 2,500 keys go in three entries of at most 1,000 removals each.
    clock.millis.set(1_500);
    assertEquals(2_500, s.sweep());
    assertEquals(3, metric(metrics, "keel_ttl_sweeps_total"));
    assertEquals(2_500, metric(metrics, "keel_ttl_expired_total"));
    assertEquals(before + 3, leader.status().lastIndex());
    // Every replica removed the same keys from memory by applying those entries.
    awaitApplied(leader.status().lastIndex());
    for (NodeLoop l : loops) {
      assertEquals(4, (int) query(l, KvMachine::size));
      assertEquals(3, (int) query(l, KvMachine::expiringCount));
      boolean kept = query(l, m -> m.get("long0").isPresent() && m.get("short7").isEmpty());
      assertTrue(kept);
    }

    // A replicated clock ahead of this node's wall clock, from an earlier leader whose clock ran
    // ahead, still counts: the keys are already expired for reads, so the sweep frees them.
    propose(leader, List.of(Command.put(200_000, 0, 0, "tick", v(), -1)));
    clock.millis.set(2_000);
    assertEquals(3, s.sweep());
    assertEquals(0, (int) query(leader, KvMachine::expiringCount));
  }

  @Test
  void theBackgroundThreadSweepsWhileTheNodeLeads() throws Exception {
    startCluster(1);
    NodeLoop leader = awaitLeader();
    HandClock clock = new HandClock();
    clock.millis.set(10_000);
    Metrics metrics = new Metrics();
    TtlSweeper s = sweeper(leader, clock, metrics);
    s.start();
    propose(leader, List.of(Command.putWithTtl(10_000, 0, 0, "k", v(), -1, 50)));
    Thread.sleep(50);
    assertEquals(1, (int) query(leader, KvMachine::size));
    clock.millis.set(10_050);
    long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (query(leader, KvMachine::size) != 0) {
      assertTrue(System.nanoTime() < deadline, "the key was not swept");
      Thread.sleep(5);
    }
    assertEquals(1, metric(metrics, "keel_ttl_expired_total"));
    s.close();
  }
}
