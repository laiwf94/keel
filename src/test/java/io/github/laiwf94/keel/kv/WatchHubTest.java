package io.github.laiwf94.keel.kv;

import static io.github.laiwf94.keel.kv.KvMachineTest.apply;
import static io.github.laiwf94.keel.kv.KvMachineTest.b;
import static io.github.laiwf94.keel.replica.MachineSnapshots.bytes;
import static io.github.laiwf94.keel.replica.MachineSnapshots.restore;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import org.junit.jupiter.api.Test;

class WatchHubTest {
  static final Duration NOW = Duration.ZERO;
  static final Predicate<String> ALL = k -> true;

  static WatchHub.Change put(String key, String value) {
    return new WatchHub.Change(key, b(value));
  }

  static WatchHub.Change del(String key) {
    return new WatchHub.Change(key, null);
  }

  /** "v:put k=v,delete k" for every batch, to compare results at a glance. */
  static String render(List<WatchHub.Batch> batches) {
    StringBuilder sb = new StringBuilder();
    for (WatchHub.Batch batch : batches) {
      if (!sb.isEmpty()) {
        sb.append(' ');
      }
      sb.append(batch.version()).append(':');
      for (int i = 0; i < batch.changes().size(); i++) {
        WatchHub.Change c = batch.changes().get(i);
        sb.append(i == 0 ? "" : ",");
        sb.append(
            c.deleted()
                ? "-" + c.key()
                : c.key() + "=" + new String(c.value(), StandardCharsets.UTF_8));
      }
    }
    return sb.toString();
  }

  static WatchHub.Changes changes(WatchHub.Poll p) {
    return assertInstanceOf(WatchHub.Changes.class, p);
  }

  @Test
  void pollsFromAVersionWithAFilter() {
    WatchHub h = new WatchHub(100, 1 << 20);
    h.append(1, List.of(put("a/1", "x")));
    h.append(2, List.of());
    h.append(3, List.of(put("b/1", "y"), del("a/1")));
    h.append(4, List.of(put("a/2", "z")));

    WatchHub.Changes all = changes(h.poll(1, ALL, 100, 1 << 20, NOW));
    assertEquals("1:a/1=x 3:b/1=y,-a/1 4:a/2=z", render(all.batches()));
    assertEquals(5, all.next());

    WatchHub.Changes a = changes(h.poll(2, k -> k.startsWith("a/"), 100, 1 << 20, NOW));
    assertEquals("3:-a/1 4:a/2=z", render(a.batches()));
    assertEquals(5, a.next());

    // A batch every change of which matches is handed out as it is.
    WatchHub.Changes four = changes(h.poll(4, ALL, 100, 1 << 20, NOW));
    assertEquals("4:a/2=z", render(four.batches()));

    WatchHub.Changes none = changes(h.poll(1, "c"::equals, 100, 1 << 20, NOW));
    assertEquals(List.of(), none.batches());
    assertEquals(5, none.next());

    // Nothing applied at or after 5 yet: the cursor stays.
    WatchHub.Changes later = changes(h.poll(5, ALL, 100, 1 << 20, NOW));
    assertEquals(List.of(), later.batches());
    assertEquals(5, later.next());
    WatchHub.Changes future = changes(h.poll(90, ALL, 100, 1 << 20, NOW));
    assertEquals(90, future.next());

    assertEquals(4, h.applied());
    assertEquals(1, h.horizon());
    assertEquals(4, h.changes());
  }

  @Test
  void aPollStopsAtABatchBoundaryOnceItsLimitsAreReached() {
    WatchHub h = new WatchHub(100, 1 << 20);
    h.append(1, List.of(put("a", "1"), put("b", "2"), put("c", "3")));
    h.append(2, List.of(put("d", "4")));
    h.append(3, List.of(put("e", "5")));
    // Two changes asked for, but a transaction is never split: the whole of 1 comes.
    WatchHub.Changes first = changes(h.poll(1, ALL, 2, 1 << 20, NOW));
    assertEquals("1:a=1,b=2,c=3", render(first.batches()));
    assertEquals(2, first.next());
    WatchHub.Changes second = changes(h.poll(first.next(), ALL, 2, 1 << 20, NOW));
    assertEquals("2:d=4 3:e=5", render(second.batches()));
    assertEquals(4, second.next());

    // A byte limit: each change here is a one-byte key and a one-byte value.
    WatchHub.Changes bytes = changes(h.poll(1, ALL, 100, 7, NOW));
    assertEquals("1:a=1,b=2,c=3 2:d=4", render(bytes.batches()));
    assertEquals(3, bytes.next());
  }

  @Test
  void dropsTheOldestBatchesBeyondEitherBound() {
    WatchHub h = new WatchHub(4, 1 << 20);
    h.append(1, List.of(put("a", "1"), put("b", "1")));
    h.append(2, List.of(put("a", "2")));
    h.append(3, List.of(put("a", "3")));
    assertEquals(1, h.horizon());
    h.append(4, List.of(put("a", "4")));
    assertEquals(2, h.horizon());
    assertEquals(3, h.changes());
    assertEquals(2, h.dropped());
    WatchHub.Compacted c = assertInstanceOf(WatchHub.Compacted.class, h.poll(1, ALL, 9, 99, NOW));
    assertEquals(new WatchHub.Compacted(2, 4), c);
    assertEquals("2:a=2 3:a=3 4:a=4", render(changes(h.poll(2, ALL, 9, 99, NOW)).batches()));

    // A batch larger than the whole history leaves nothing, and nothing before it.
    h.append(5, List.of(put("a", "5"), put("b", "5"), put("c", "5"), put("d", "5"), put("e", "5")));
    assertEquals(6, h.horizon());
    assertEquals(0, h.changes());
    assertEquals(0, h.bytes());
    assertInstanceOf(WatchHub.Compacted.class, h.poll(5, ALL, 9, 99, NOW));
    assertEquals(6, changes(h.poll(6, ALL, 9, 99, NOW)).next());

    WatchHub small = new WatchHub(1000, 200);
    small.append(1, List.of(put("k", "x".repeat(100))));
    assertEquals(2L * 1 + 100 + 64, small.bytes());
    small.append(2, List.of(put("k", "y")));
    assertEquals(2, small.horizon());
    assertEquals(2L * 1 + 1 + 64, small.bytes());
  }

  @Test
  void theRingGrowsAndWrapsAroundWithoutLosingOrder() {
    WatchHub h = new WatchHub(300, 1 << 30);
    Random rnd = new Random(7);
    TreeMap<Long, String> expected = new TreeMap<>();
    for (long v = 1; v <= 2_000; v++) {
      if (rnd.nextInt(4) == 0) {
        h.append(v, List.of());
        continue;
      }
      h.append(v, List.of(put("k" + v, "v")));
      expected.put(v, "k" + v);
      while (expected.size() > 300) {
        expected.pollFirstEntry();
      }
      if (v % 97 == 0) {
        long from = h.horizon() + rnd.nextInt((int) (v - h.horizon() + 1));
        WatchHub.Changes c = changes(h.poll(from, ALL, 1_000_000, 1L << 40, NOW));
        List<Long> got = c.batches().stream().map(WatchHub.Batch::version).toList();
        assertEquals(List.copyOf(expected.tailMap(from).keySet()), got, "from " + from);
        assertEquals(v + 1, c.next());
      }
    }
    assertTrue(h.horizon() <= expected.firstKey());
    assertTrue(h.horizon() > expected.firstKey() - 10);
    assertEquals(
        List.copyOf(expected.keySet()),
        changes(h.poll(h.horizon(), ALL, 1_000_000, 1L << 40, NOW)).batches().stream()
            .map(WatchHub.Batch::version)
            .toList());
  }

  @Test
  void aPollLooksAtMoreThanOneSliceWhenItHasToAndStopsAtItsLimit() {
    WatchHub h = new WatchHub(10_000, 1 << 30);
    int n = WatchHub.EXAMINE * 3 + 5;
    for (int v = 1; v <= n; v++) {
      h.append(v, List.of(put(v == n ? "last" : "other" + v, "v")));
    }
    // Only the last change matches; it lies beyond the first three slices.
    WatchHub.Changes c = changes(h.poll(1, "last"::equals, 10, 1 << 20, NOW));
    assertEquals(n + ":last=v", render(c.batches()));
    assertEquals(n + 1, c.next());
    // With a limit, a poll stops in the middle of the history and says where to go on.
    WatchHub.Changes some = changes(h.poll(1, ALL, 1500, 1 << 20, NOW));
    assertEquals(1500, some.batches().size());
    assertEquals(1501, some.next());
  }

  @Test
  void aPollWaitsForTheVersionAndWakesWhenItIsApplied() throws Exception {
    WatchHub h = new WatchHub();
    h.append(1, List.of(put("a", "1")));
    CompletableFuture<WatchHub.Poll> waiting =
        CompletableFuture.supplyAsync(
            () -> h.poll(2, "b"::equals, 10, 1 << 20, Duration.ofMinutes(1)));
    Thread.sleep(50);
    assertTrue(!waiting.isDone());
    // An entry with no change for this watcher moves the index but does not end the wait.
    h.append(2, List.of(put("a", "2")));
    h.append(3, List.of());
    Thread.sleep(50);
    assertTrue(!waiting.isDone());
    h.append(4, List.of(put("b", "x")));
    WatchHub.Changes c = changes(waiting.get(10, TimeUnit.SECONDS));
    assertEquals("4:b=x", render(c.batches()));
    assertEquals(5, c.next());

    long t0 = System.nanoTime();
    WatchHub.Changes idle = changes(h.poll(5, ALL, 10, 1 << 20, Duration.ofMillis(100)));
    assertTrue(System.nanoTime() - t0 >= 100_000_000L);
    assertEquals(List.of(), idle.batches());
    assertEquals(5, idle.next());

    // Entries that bring nothing for this filter, then the wait runs out: the cursor has moved.
    CompletableFuture<WatchHub.Poll> quiet =
        CompletableFuture.supplyAsync(
            () -> h.poll(5, "z"::equals, 10, 1 << 20, Duration.ofMillis(300)));
    Thread.sleep(50);
    h.append(5, List.of(put("a", "5")));
    h.append(6, List.of(put("a", "6")));
    WatchHub.Changes moved = changes(quiet.get(10, TimeUnit.SECONDS));
    assertEquals(List.of(), moved.batches());
    assertEquals(7, moved.next());
  }

  @Test
  void closeAndInterruptEndPolls() throws Exception {
    WatchHub h = new WatchHub();
    CompletableFuture<WatchHub.Poll> waiting =
        CompletableFuture.supplyAsync(() -> h.poll(1, ALL, 10, 1 << 20, Duration.ofMinutes(1)));
    Thread.sleep(50);
    h.close();
    assertInstanceOf(WatchHub.Closed.class, waiting.get(10, TimeUnit.SECONDS));
    assertInstanceOf(WatchHub.Closed.class, h.poll(1, ALL, 10, 1 << 20, NOW));

    WatchHub open = new WatchHub();
    Thread.currentThread().interrupt();
    try {
      assertInstanceOf(
          WatchHub.Closed.class, open.poll(1, ALL, 10, 1 << 20, Duration.ofMinutes(1)));
      assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  void refusesBadArguments() {
    WatchHub h = new WatchHub();
    assertThrows(IllegalArgumentException.class, () -> new WatchHub(0, 1));
    assertThrows(IllegalArgumentException.class, () -> new WatchHub(1, 0));
    assertThrows(IllegalArgumentException.class, () -> h.poll(0, ALL, 1, 1, NOW));
    assertThrows(IllegalArgumentException.class, () -> h.poll(1, ALL, 0, 1, NOW));
    assertThrows(IllegalArgumentException.class, () -> h.poll(1, ALL, 1, 0, NOW));
    assertThrows(NullPointerException.class, () -> new WatchHub.Change(null, null));
  }

  @Test
  void anIndexAppliedAgainStartsTheHistoryThere() {
    WatchHub h = new WatchHub();
    h.append(3, List.of(put("a", "3")));
    h.append(4, List.of(put("a", "4")));
    h.append(4, List.of(put("b", "4")));
    assertEquals(4, h.horizon());
    assertEquals("4:b=4", render(changes(h.poll(4, ALL, 9, 99, NOW)).batches()));
    h.append(2, List.of());
    assertEquals(2, h.horizon());
    assertEquals(2, h.applied());
    assertEquals(0, h.changes());
  }

  @Test
  void aRestoreStartsTheHistoryAgainAtTheSnapshot() throws Exception {
    WatchHub h = new WatchHub();
    h.append(1, List.of(put("a", "1")));
    h.append(2, List.of(put("a", "2")));
    h.reset(10);
    assertEquals(11, h.horizon());
    assertEquals(10, h.applied());
    assertEquals(0, h.changes());
    assertInstanceOf(WatchHub.Compacted.class, h.poll(2, ALL, 9, 99, NOW));
    assertEquals(11, changes(h.poll(11, ALL, 9, 99, NOW)).next());

    // Between a restore and the index it reached, polls wait; the next entry starts the history.
    h.forget();
    CompletableFuture<WatchHub.Poll> waiting =
        CompletableFuture.supplyAsync(() -> h.poll(11, ALL, 9, 99, Duration.ofMinutes(1)));
    Thread.sleep(50);
    assertTrue(!waiting.isDone());
    assertEquals(List.of(), changes(h.poll(11, ALL, 9, 99, Duration.ofMillis(10))).batches());
    h.append(12, List.of(put("b", "12")));
    assertEquals(12, h.horizon());
    assertInstanceOf(WatchHub.Compacted.class, waiting.get(10, TimeUnit.SECONDS));
    assertEquals("12:b=12", render(changes(h.poll(12, ALL, 9, 99, NOW)).batches()));
  }

  // The state machine's side: which changes each command records.

  static String history(KvMachine m) {
    return render(
        changes(m.watches().poll(m.watches().horizon(), ALL, 1000, 1 << 20, NOW)).batches());
  }

  @Test
  void theMachineRecordsEveryChangeItMakesAndNothingElse() {
    KvMachine m = new KvMachine(60_000, 100);
    long client = apply(m, 1, Command.register(10)).version();
    apply(m, 2, Command.put(10, client, 1, "a", b("1"), Command.ANY_VERSION));
    // A retry returns the stored result and changes nothing.
    apply(m, 3, Command.put(10, client, 1, "a", b("1"), Command.ANY_VERSION));
    // A put whose version check fails and a delete of a missing key change nothing.
    apply(m, 4, Command.put(10, 0, 0, "a", b("x"), 99));
    apply(m, 5, Command.delete(10, 0, 0, "missing", Command.ANY_VERSION));
    apply(m, 6, Command.delete(10, 0, 0, "a", Command.ANY_VERSION));
    apply(
        m,
        7,
        Command.txn(
            10,
            0,
            0,
            List.of(),
            List.of(
                Command.Mutation.put("x", b("1")),
                Command.Mutation.putWithTtl("y", b("2"), 1000),
                Command.Mutation.delete("nothing"))));
    // A transaction whose clause fails changes nothing.
    apply(
        m,
        8,
        Command.txn(
            10,
            0,
            0,
            List.of(Command.Compare.version("x", Command.Relation.EQUAL, 1)),
            List.of(Command.Mutation.delete("x"))));
    apply(
        m,
        9,
        Command.txn(
            10,
            0,
            0,
            List.of(Command.Compare.version("x", Command.Relation.EQUAL, 7)),
            List.of(Command.Mutation.delete("x"), Command.Mutation.put("z", b("3")))));
    m.apply(10, new byte[] {99});
    assertEquals("2:a=1 6:-a 7:x=1,y=2 9:-x,z=3", history(m));
    assertEquals(10, m.watches().applied());
  }

  @Test
  void expiredKeysAreReportedWhenTheyAreRemoved() {
    KvMachine m = new KvMachine(60_000, 100);
    apply(m, 1, Command.putWithTtl(1000, 0, 0, "t1", b("a"), Command.ANY_VERSION, 10));
    apply(m, 2, Command.putWithTtl(1000, 0, 0, "t2", b("b"), Command.ANY_VERSION, 20));
    apply(m, 3, Command.putWithTtl(1000, 0, 0, "t3", b("c"), Command.ANY_VERSION, 30));
    // Hidden from reads once the clock passes, but removed, and so reported, by EXPIRE.
    apply(m, 4, Command.put(1025, 0, 0, "other", b("o"), Command.ANY_VERSION));
    assertTrue(m.get("t1").isEmpty());
    apply(m, 5, Command.expire(1025, 1));
    apply(m, 6, Command.expire(1025, 10));
    // Deleting a key that has expired but is still held reports its removal there.
    apply(m, 7, Command.delete(1040, 0, 0, "t3", Command.ANY_VERSION));
    apply(m, 8, Command.expire(1040, 10));
    assertEquals("1:t1=a 2:t2=b 3:t3=c 4:other=o 5:-t1 6:-t2 7:-t3", history(m));
  }

  @Test
  void theMachineHandsOutTheValuesItStoresWithoutCopying() {
    KvMachine m = new KvMachine(60_000, 100);
    apply(m, 1, Command.put(1, 0, 0, "k", b("v"), Command.ANY_VERSION));
    WatchHub.Changes c = changes(m.watches().poll(1, ALL, 9, 99, NOW));
    assertSame(m.get("k").orElseThrow().bytes(), c.batches().get(0).changes().get(0).value());
    assertNull(new WatchHub.Change("k", null).value());
  }

  @Test
  void aRestoredMachineForgetsItsHistory() throws Exception {
    KvMachine source = new KvMachine(60_000, 100);
    apply(source, 1, Command.put(1, 0, 0, "a", b("1"), Command.ANY_VERSION));
    apply(source, 2, Command.put(1, 0, 0, "b", b("2"), Command.ANY_VERSION));
    byte[] snap = bytes(source);

    KvMachine m = new KvMachine(60_000, 100);
    for (long i = 1; i <= 5; i++) {
      apply(m, i, Command.put(1, 0, 0, "k" + i, b("x"), Command.ANY_VERSION));
    }
    restore(m, snap);
    m.restored(2);
    assertEquals(3, m.watches().horizon());
    assertEquals(2, m.watches().applied());
    assertInstanceOf(WatchHub.Compacted.class, m.watches().poll(1, ALL, 9, 99, NOW));
    apply(m, 3, Command.put(1, 0, 0, "c", b("3"), Command.ANY_VERSION));
    assertEquals("3:c=3", history(m));

    // Restored without being told the index, as a test or tool might: the next entry starts it.
    KvMachine other = new KvMachine(60_000, 100);
    apply(other, 7, Command.put(1, 0, 0, "z", b("z"), Command.ANY_VERSION));
    restore(other, snap);
    apply(other, 3, Command.put(1, 0, 0, "c", b("3"), Command.ANY_VERSION));
    assertEquals(3, other.watches().horizon());
    assertEquals("3:c=3", history(other));
    List<String> keys = new ArrayList<>();
    other
        .scan(KvMachine.Range.all(), java.util.Optional.empty(), 10, 1 << 20, true)
        .entries()
        .forEach(e -> keys.add(e.key()));
    assertEquals(List.of("a", "b", "c"), keys);
  }
}
