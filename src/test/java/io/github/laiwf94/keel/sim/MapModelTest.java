package io.github.laiwf94.keel.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.kv.Command;
import io.github.laiwf94.keel.kv.KvMachine;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class MapModelTest {
  private final History h = new History();

  private static byte[] b(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  private void put(String key, String value, long version) {
    h.write(h.call(0, History.Kind.PUT, key, value, -1), true, version);
  }

  /** A put with a TTL, stamped at {@code stamp} and answered at {@code answeredAt}. */
  private void putTtl(
      String key, String value, long expected, long ttl, long stamp, long answeredAt, long v) {
    History.Op op = h.call(0, History.Kind.PUT, key, value, expected);
    op.ttlMs = ttl;
    op.stamp = stamp;
    op.answeredAt = answeredAt;
    h.write(op, true, v);
  }

  private void get(String key, String value, long version, long clock) {
    History.Op op = h.call(1, History.Kind.GET, key, null, -1);
    op.clock = clock;
    h.read(op, value, version);
  }

  private History.Op txn(List<Command.Compare> compares, List<Command.Mutation> mutations) {
    return h.callTxn(2, compares, mutations);
  }

  private void range(KvMachine.Range range, History.Item... items) {
    h.range(h.callRange(3, range), List.of(items));
  }

  private static History.Item item(String key, String value, long version) {
    return new History.Item(key, value, version);
  }

  private boolean ok() {
    return Linearizability.check(h.ops).isEmpty();
  }

  @Test
  void aRangeSeesEveryWriteBeforeIt() {
    put("a", "1", 3);
    put("b", "2", 4);
    range(KvMachine.Range.all(), item("a", "1", 3), item("b", "2", 4));
    range(KvMachine.Range.prefix("b"), item("b", "2", 4));
    range(KvMachine.Range.between("a", Optional.of("b")), item("a", "1", 3));
    assertTrue(ok());
  }

  @Test
  void aRangeThatMissesACompletedPutIsCaught() {
    put("a", "1", 3);
    put("b", "2", 4);
    range(KvMachine.Range.all(), item("b", "2", 4));
    Optional<String> violation = Linearizability.check(h.ops);
    assertTrue(violation.orElseThrow().contains("not linearizable across keys"), violation::get);
    assertTrue(violation.get().contains("RANGE"), violation::get);
  }

  @Test
  void aRangeMaySeeAConcurrentPutOrNot() {
    History.Op w = h.call(0, History.Kind.PUT, "a", "1", -1);
    range(KvMachine.Range.all());
    History.Op r = h.callRange(3, KvMachine.Range.all());
    h.write(w, true, 3);
    h.range(r, List.of(item("a", "1", 3)));
    assertTrue(ok());
  }

  @Test
  void aRangeReturnsKeysInOrder() {
    put("a", "1", 3);
    put("b", "2", 5);
    range(KvMachine.Range.all(), item("b", "2", 5), item("a", "1", 3));
    assertFalse(ok());
  }

  @Test
  void aRangeCannotSeeTheLaterOfTwoWritesWithoutTheEarlier() {
    History.Op r = h.callRange(3, KvMachine.Range.all());
    put("a", "1", 3);
    put("b", "2", 4);
    h.range(r, List.of(item("b", "2", 4)));
    assertFalse(ok());
  }

  @Test
  void aTransactionIsSeenWholeOrNotAtAll() {
    History.Op t =
        txn(
            List.of(),
            List.of(Command.Mutation.put("a", b("1")), Command.Mutation.put("b", b("1"))));
    h.write(t, true, 5);
    get("a", "1", 5, -1);
    get("b", "1", 5, -1);
    assertTrue(ok());
    h.ops.remove(h.ops.size() - 1);
    get("b", null, 0, -1);
    assertFalse(ok());
  }

  @Test
  void aConcurrentTransactionIsSeenWholeOrNotAtAll() {
    History.Op t =
        txn(
            List.of(),
            List.of(Command.Mutation.put("a", b("1")), Command.Mutation.put("b", b("1"))));
    History.Op r = h.callRange(3, KvMachine.Range.all());
    h.write(t, true, 5);
    h.range(r, List.of(item("a", "1", 5)));
    assertFalse(ok());
  }

  @Test
  void aClauseThatMustHoldCannotFail() {
    put("a", "1", 3);
    History.Op t =
        txn(
            List.of(
                Command.Compare.version("a", Command.Relation.EQUAL, 3),
                Command.Compare.value("a", Command.Relation.EQUAL, b("1"))),
            List.of(Command.Mutation.delete("a")));
    h.write(t, false, 1);
    assertFalse(ok());
  }

  @Test
  void aClauseThatMustFailCannotHold() {
    put("a", "1", 3);
    History.Op t =
        txn(
            List.of(Command.Compare.value("a", Command.Relation.GREATER, b("1"))),
            List.of(Command.Mutation.put("b", b("2"))));
    h.write(t, true, 5);
    assertFalse(ok());
  }

  @Test
  void clausesFailAndHoldAsTheStoreSays() {
    put("a", "1", 3);
    History.Op t1 =
        txn(
            List.of(
                Command.Compare.version("a", Command.Relation.GREATER, 0),
                Command.Compare.value("b", Command.Relation.NOT_EQUAL, b("x"))),
            List.of());
    h.write(t1, false, 1); // a value clause on an absent key fails
    History.Op t2 =
        txn(
            List.of(
                Command.Compare.version("a", Command.Relation.LESS, 4),
                Command.Compare.version("b", Command.Relation.EQUAL, 0),
                Command.Compare.value("a", Command.Relation.LESS, b("2"))),
            List.of(Command.Mutation.delete("a"), Command.Mutation.put("b", b("2"))));
    h.write(t2, true, 6);
    get("a", null, 0, -1);
    get("b", "2", 6, -1);
    assertTrue(ok());
  }

  @Test
  void anOpenTransactionMayApplyOrNot() {
    put("a", "1", 3);
    txn(
        List.of(Command.Compare.version("a", Command.Relation.EQUAL, 3)),
        List.of(Command.Mutation.put("a", b("2")), Command.Mutation.put("b", b("2"))));
    get("a", "2", 7, -1);
    get("b", "2", 7, -1);
    assertTrue(ok());

    History other = new History();
    History.Op w = other.call(0, History.Kind.PUT, "a", "1", -1);
    other.write(w, true, 3);
    other.callTxn(
        2,
        List.of(Command.Compare.version("a", Command.Relation.EQUAL, 3)),
        List.of(Command.Mutation.put("b", b("2"))));
    other.read(other.call(1, History.Kind.GET, "b", null, -1), null, 0);
    assertTrue(Linearizability.check(other.ops).isEmpty());
  }

  @Test
  void anOpenTransactionWhoseClauseFailsDoesNotApply() {
    put("a", "1", 3);
    txn(
        List.of(Command.Compare.version("a", Command.Relation.EQUAL, 2)),
        List.of(Command.Mutation.put("b", b("2"))));
    get("b", "2", 7, -1);
    assertFalse(ok());
  }

  @Test
  void writesReportRisingVersionsAcrossKeys() {
    put("a", "1", 7);
    put("b", "2", 5);
    assertFalse(MapModel.check(h.ops).isEmpty());
    // The per-key search cannot see this; the whole map can.
    assertTrue(Linearizability.check(h.ops).isEmpty());
  }

  @Test
  void aKeyIsLiveBeforeItsDeadlineAndGoneAfter() {
    putTtl("a", "1", -1, 100, 1_000, 1_010, 3);
    get("a", "1", 3, 1_050);
    get("a", "1", 3, 1_099); // the deadline is at least 1,100
    get("a", null, 0, 1_110); // and at most 1,110
    assertTrue(ok());
  }

  @Test
  void aKeyReadAfterItsLatestDeadlineIsCaught() {
    putTtl("a", "1", -1, 100, 1_000, 1_010, 3);
    get("a", "1", 3, 1_110);
    assertFalse(ok());
  }

  @Test
  void aKeyGoneBeforeItsEarliestDeadlineIsCaught() {
    putTtl("a", "1", -1, 100, 1_000, 1_010, 3);
    get("a", null, 0, 1_099);
    assertFalse(ok());
  }

  @Test
  void anExpiredKeyStaysGone() {
    putTtl("a", "1", -1, 100, 1_000, 1_010, 3);
    get("a", null, 0, 1_105);
    get("a", "1", 3, 1_106);
    assertFalse(ok());
  }

  @Test
  void aKeySeenAliveBoundsItsDeadline() {
    putTtl("a", "1", -1, 100, 1_000, 1_010, 3);
    get("a", "1", 3, 1_107); // so the deadline is after 1,107
    get("a", null, 0, 1_107);
    assertFalse(ok());
  }

  @Test
  void theClockNeverGoesBack() {
    get("a", null, 0, 2_000);
    get("a", null, 0, 1_500);
    assertFalse(MapModel.check(h.ops).isEmpty());
  }

  @Test
  void aWriteMovesTheClockToItsStamp() {
    putTtl("a", "1", -1, 100, 1_000, 1_010, 3);
    History.Op w = h.call(0, History.Kind.PUT, "b", "2", -1);
    w.stamp = 1_200;
    w.answeredAt = 1_200;
    h.write(w, true, 4);
    // a expired by the time b was written, so a range after it cannot have a.
    range(KvMachine.Range.all(), item("a", "1", 3), item("b", "2", 4));
    assertFalse(ok());
  }

  @Test
  void aConditionalPutSeesAnExpiredKeyAsAbsent() {
    putTtl("a", "1", -1, 10, 0, 5, 3);
    putTtl("a", "2", 0, 10, 100, 100, 9);
    assertTrue(ok());

    History early = new History();
    History.Op first = early.call(0, History.Kind.PUT, "a", "1", -1);
    first.ttlMs = 10;
    first.stamp = 0;
    first.answeredAt = 5;
    early.write(first, true, 3);
    History.Op second = early.call(0, History.Kind.PUT, "a", "2", 0);
    second.stamp = 1;
    second.answeredAt = 2;
    early.write(second, true, 9);
    assertFalse(Linearizability.check(early.ops).isEmpty(), "a was still there");
  }

  @Test
  void aTransactionWithATtlExpiresItsKey() {
    History.Op t = txn(List.of(), List.of(Command.Mutation.putWithTtl("a", b("1"), 50)));
    t.stamp = 100;
    t.answeredAt = 110;
    h.write(t, true, 4);
    get("a", "1", 4, 149);
    get("a", null, 0, 160);
    assertTrue(ok());
  }

  /**
   * Once a client's next write is answered, the store refuses its earlier request as stale, so an
   * unanswered write takes effect before that one or never.
   */
  @Test
  void anUnansweredWriteCannotApplyAfterItsClientsNextWrite() {
    for (int writer : new int[] {0, 1}) {
      History hist = new History();
      History.Op lost = hist.call(0, History.Kind.PUT, "a", "x", -1);
      lost.ttlMs = 1_000; // so that the whole map is checked
      History.Op next = hist.call(writer, History.Kind.PUT, "b", "y", -1);
      hist.write(next, true, 5);
      hist.write(hist.call(1, History.Kind.PUT, "a", "z", -1), true, 7);
      hist.read(hist.call(2, History.Kind.GET, "a", null, -1), "x", 9);
      // When client 0 itself wrote b, its put of a cannot have applied after the put of z.
      assertEquals(writer == 0, MapModel.check(hist.ops).isPresent(), "writer " + writer);
    }
  }

  /** Without ranges, transactions or TTLs, both searches give the same answers. */
  @Test
  void agreesWithThePerKeySearchOnGeneratedHistories() {
    for (long seed = 0; seed < 60; seed++) {
      var shape = new HistoryGenerator.Shape(400, 2 + (int) (seed % 4), 3, seed % 3 * 0.01);
      List<History.Op> good = HistoryGenerator.linearizable(seed, shape);
      assertEquals(Optional.empty(), MapModel.check(good), "seed " + seed);
      List<History.Op> bad = HistoryGenerator.linearizable(seed, shape);
      HistoryGenerator.staleRead(bad, seed);
      assertTrue(Linearizability.check(bad).isPresent(), "seed " + seed);
      assertTrue(MapModel.check(bad).isPresent(), "seed " + seed);
    }
  }
}
