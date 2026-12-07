package io.github.laiwf94.keel.kv;

import static io.github.laiwf94.keel.kv.KvMachineTest.apply;
import static io.github.laiwf94.keel.kv.KvMachineTest.b;
import static io.github.laiwf94.keel.kv.KvMachineTest.value;
import static io.github.laiwf94.keel.replica.MachineSnapshots.bytes;
import static io.github.laiwf94.keel.replica.MachineSnapshots.restore;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.codec.ByteWriter;
import io.github.laiwf94.keel.codec.CodecException;
import io.github.laiwf94.keel.kv.Command.Compare;
import io.github.laiwf94.keel.kv.Command.Mutation;
import io.github.laiwf94.keel.kv.Command.Relation;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.junit.jupiter.api.Test;

class TxnTest {
  private static final Relation EQ = Relation.EQUAL;

  private static Command txn(long ts, List<Compare> compares, List<Mutation> mutations) {
    return Command.txn(ts, 0, 0, compares, mutations);
  }

  private static Result ok(long index) {
    return new Result(Result.Status.OK, index);
  }

  private static Result failed(int clause) {
    return new Result(Result.Status.COMPARE_FAILED, clause);
  }

  @Test
  void allWritesApplyAtTheEntryIndexWhenEveryClauseHolds() {
    KvMachine m = new KvMachine(60_000, 10);
    apply(m, 1, Command.put(100, 0, 0, "a", b("1"), -1));
    apply(m, 2, Command.put(100, 0, 0, "b", b("2"), -1));
    Command t =
        txn(
            200,
            List.of(
                Compare.version("a", EQ, 1),
                Compare.value("b", EQ, b("2")),
                Compare.version("c", EQ, 0)),
            List.of(
                Mutation.put("a", b("10")),
                Mutation.delete("b"),
                Mutation.putWithTtl("c", b("30"), 500),
                Mutation.delete("never-existed")));
    assertEquals(ok(3), apply(m, 3, t));
    assertEquals("10", value(m, "a"));
    assertEquals(3, m.get("a").orElseThrow().version());
    assertNull(value(m, "b"));
    assertEquals(3, m.get("c").orElseThrow().version());
    assertEquals(700, m.get("c").orElseThrow().expiresAt());
    assertEquals(0, m.get("a").orElseThrow().expiresAt());
    assertEquals(2, m.size());
    assertEquals(1, m.expiringCount());
  }

  @Test
  void aFailedClauseChangesNothingAndNamesTheFirstClauseThatFailed() {
    KvMachine m = new KvMachine(60_000, 10);
    apply(m, 1, Command.put(100, 0, 0, "a", b("1"), -1));
    apply(m, 2, Command.putWithTtl(100, 0, 0, "t", b("x"), -1, 1_000));
    byte[] before = bytes(m);
    Command t =
        txn(
            150,
            List.of(
                Compare.version("a", EQ, 1),
                Compare.version("a", EQ, 2),
                Compare.value("zz", EQ, b(""))),
            List.of(Mutation.put("a", b("new")), Mutation.delete("t"), Mutation.put("n", b("n"))));
    assertEquals(failed(1), apply(m, 3, t));
    assertEquals("1", value(m, "a"));
    assertEquals("x", value(m, "t"));
    assertNull(value(m, "n"));
    assertEquals(1, m.expiringCount());
    // Only the clock moved.
    assertEquals(150, m.clock());
    KvMachine replay = new KvMachine(60_000, 10);
    restore(replay, before);
    apply(replay, 3, Command.expire(150, 1));
    assertArrayEquals(bytes(replay), bytes(m));
  }

  @Test
  void versionClausesCompareNumbersAndAnAbsentKeyHasVersionZero() {
    KvMachine m = new KvMachine(60_000, 10);
    apply(m, 5, Command.put(1, 0, 0, "k", b("v"), -1));
    Object[][] cases = {
      {Relation.EQUAL, 5L, true},
      {Relation.EQUAL, 4L, false},
      {Relation.NOT_EQUAL, 4L, true},
      {Relation.NOT_EQUAL, 5L, false},
      {Relation.LESS, 6L, true},
      {Relation.LESS, 5L, false},
      {Relation.GREATER, 4L, true},
      {Relation.GREATER, 5L, false},
    };
    long index = 10;
    for (Object[] c : cases) {
      Command t =
          txn(
              1,
              List.of(Compare.version("k", (Relation) c[0], (Long) c[1])),
              List.of(Mutation.put("hit" + index, b("x"))));
      Result r = apply(m, index, t);
      assertEquals((Boolean) c[2] ? ok(index) : failed(0), r, Arrays.toString(c));
      index++;
    }
    assertEquals(ok(20), apply(m, 20, txn(1, List.of(Compare.version("none", EQ, 0)), List.of())));
    assertEquals(
        ok(21),
        apply(m, 21, txn(1, List.of(Compare.version("none", Relation.LESS, 1)), List.of())));
    assertEquals(
        failed(0),
        apply(m, 22, txn(1, List.of(Compare.version("none", Relation.GREATER, 0)), List.of())));
  }

  @Test
  void valueClausesCompareUnsignedBytesAndNeverHoldForAnAbsentKey() {
    KvMachine m = new KvMachine(60_000, 10);
    apply(m, 1, Command.put(1, 0, 0, "k", new byte[] {(byte) 0x80}, -1));
    apply(m, 2, Command.put(1, 0, 0, "e", new byte[0], -1));
    byte[] low = {0x7f};
    byte[] longer = {(byte) 0x80, 0};
    assertEquals(ok(3), apply(m, 3, valueTxn("k", Relation.GREATER, low)));
    assertEquals(failed(0), apply(m, 4, valueTxn("k", Relation.LESS, low)));
    assertEquals(ok(5), apply(m, 5, valueTxn("k", Relation.LESS, longer)));
    assertEquals(ok(6), apply(m, 6, valueTxn("k", Relation.NOT_EQUAL, longer)));
    assertEquals(ok(7), apply(m, 7, valueTxn("k", EQ, new byte[] {(byte) 0x80})));
    // An empty value is a value: it equals the empty operand.
    assertEquals(ok(8), apply(m, 8, valueTxn("e", EQ, new byte[0])));
    for (Relation r : Relation.values()) {
      assertEquals(failed(0), apply(m, 9, valueTxn("absent", r, new byte[0])), r.name());
      assertEquals(failed(0), apply(m, 9, valueTxn("absent", r, b("x"))), r.name());
    }
  }

  private static Command valueTxn(String key, Relation r, byte[] operand) {
    return txn(1, List.of(Compare.value(key, r, operand)), List.of());
  }

  @Test
  void anExpiredKeyIsAbsentToClausesAndAWriteReplacesItsDeadline() {
    KvMachine m = new KvMachine(60_000, 10);
    apply(m, 1, Command.putWithTtl(100, 0, 0, "t", b("x"), -1, 50));
    apply(m, 2, Command.putWithTtl(100, 0, 0, "u", b("y"), -1, 1_000));
    // At 160 "t" has expired but no EXPIRE has removed it.
    Command t =
        txn(
            160,
            List.of(Compare.version("t", EQ, 0), Compare.version("u", EQ, 2)),
            List.of(Mutation.put("t", b("again")), Mutation.put("u", b("kept"))));
    assertEquals(ok(3), apply(m, 3, t));
    assertEquals("again", value(m, "t"));
    assertEquals(0, m.get("t").orElseThrow().expiresAt());
    assertEquals(0, m.get("u").orElseThrow().expiresAt());
    assertEquals(0, m.expiringCount());
    assertFalse(m.nextDeadline().isPresent());
    assertEquals(
        failed(0), apply(m, 4, txn(161, List.of(Compare.value("gone", EQ, b(""))), List.of())));
  }

  @Test
  void aRetriedTransactionReturnsItsFirstResultWithoutApplyingAgain() {
    KvMachine m = new KvMachine(60_000, 10);
    long client = apply(m, 1, Command.register(10)).version();
    Command t =
        Command.txn(
            11,
            client,
            1,
            List.of(Compare.version("k", EQ, 0)),
            List.of(Mutation.put("k", b("first"))));
    assertEquals(ok(2), apply(m, 2, t));
    apply(m, 3, Command.put(12, 0, 0, "k", b("other"), -1));
    // The retry would now fail its clause, but it returns the first result and changes nothing.
    assertEquals(ok(2), apply(m, 4, t));
    assertEquals("other", value(m, "k"));
    Command failing =
        Command.txn(
            13, client, 2, List.of(Compare.version("k", EQ, 0)), List.of(Mutation.delete("k")));
    assertEquals(failed(0), apply(m, 5, failing));
    apply(m, 6, Command.delete(14, 0, 0, "k", -1));
    assertEquals(failed(0), apply(m, 7, failing));
    assertEquals(new Result(Result.Status.STALE, 0), apply(m, 8, t));
    assertEquals(
        new Result(Result.Status.SESSION_EXPIRED, 0),
        apply(m, 9, Command.txn(15, 99, 1, List.of(), List.of(Mutation.delete("k")))));
    // The stored COMPARE_FAILED result survives a snapshot.
    KvMachine copy = new KvMachine(60_000, 10);
    restore(copy, bytes(m));
    assertEquals(failed(0), apply(copy, 10, failing));
  }

  @Test
  void transactionsRoundTripThroughTheirEncoding() {
    Command t =
        Command.txn(
            7,
            3,
            4,
            List.of(
                Compare.version("a", Relation.GREATER, 12),
                Compare.value("ключ", Relation.NOT_EQUAL, b("v")),
                Compare.value("e", Relation.LESS, new byte[0])),
            List.of(
                Mutation.put("a", b("1")),
                Mutation.putWithTtl("b", b("2"), 1_500),
                Mutation.delete("c"),
                Mutation.put("d", new byte[0])));
    Command d = Command.decode(t.encode());
    assertEquals(Command.Op.TXN, d.op());
    assertEquals(7, d.timestamp());
    assertEquals(3, d.clientId());
    assertEquals(4, d.seq());
    assertEquals(t.compares(), d.compares());
    assertEquals(t.mutations(), d.mutations());
    assertArrayEquals(t.encode(), d.encode());
    assertEquals(t.compares().hashCode(), d.compares().hashCode());
    assertEquals(t.mutations().hashCode(), d.mutations().hashCode());
    assertTrue(d.compares().get(1).toString().contains("ключ"));
    assertTrue(d.mutations().get(2).toString().contains("delete c"));
    Command empty = Command.decode(Command.txn(1, 0, 0, List.of(), List.of()).encode());
    assertTrue(empty.compares().isEmpty() && empty.mutations().isEmpty());
    // Other ops have neither.
    Command put = Command.put(1, 0, 0, "k", b("v"), -1);
    assertTrue(put.compares().isEmpty() && put.mutations().isEmpty());
  }

  @Test
  void malformedTransactionsAreRefusedWhenBuiltAndWhenDecoded() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            txn(
                0,
                List.of(),
                List.of(Mutation.put("k", b("1")), Mutation.delete("j"), Mutation.delete("k"))));
    List<Compare> many = new ArrayList<>();
    for (int i = 0; i <= Command.MAX_TXN_ITEMS; i++) {
      many.add(Compare.version("k" + i, EQ, 0));
    }
    assertThrows(IllegalArgumentException.class, () -> txn(0, many, List.of()));
    assertEquals(
        Command.MAX_TXN_ITEMS,
        txn(0, many.subList(0, Command.MAX_TXN_ITEMS), List.of()).compares().size());
    List<Mutation> big = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      big.add(Mutation.put("big" + i, new byte[Command.MAX_VALUE_BYTES]));
    }
    assertThrows(IllegalArgumentException.class, () -> txn(0, List.of(), big));
    assertEquals(2, txn(0, List.of(), big.subList(0, 2)).mutations().size());
    assertThrows(
        IllegalArgumentException.class,
        () ->
            txn(
                0,
                List.of(Compare.value("v", EQ, new byte[Command.MAX_VALUE_BYTES])),
                big.subList(0, 2)));
    assertThrows(IllegalArgumentException.class, () -> Compare.version("k", EQ, -1));
    assertThrows(IllegalArgumentException.class, () -> Compare.version("", EQ, 0));
    assertThrows(
        IllegalArgumentException.class,
        () -> new Compare("k", Command.Target.VALUE, EQ, 3, new byte[0]));
    assertThrows(
        IllegalArgumentException.class,
        () -> new Compare("k", Command.Target.VERSION, EQ, 3, b("x")));
    assertThrows(
        IllegalArgumentException.class,
        () -> Compare.value("k", EQ, new byte[Command.MAX_VALUE_BYTES + 1]));
    assertThrows(IllegalArgumentException.class, () -> Mutation.put("a\nb", b("x")));
    assertThrows(
        IllegalArgumentException.class,
        () -> Mutation.put("k", new byte[Command.MAX_VALUE_BYTES + 1]));
    assertThrows(IllegalArgumentException.class, () -> Mutation.putWithTtl("k", b("x"), 0));
    assertThrows(
        IllegalArgumentException.class,
        () -> Mutation.putWithTtl("k", b("x"), Command.MAX_TTL_MS + 1));
    assertThrows(IllegalArgumentException.class, () -> new Mutation("k", true, b("x"), 0));
    assertThrows(IllegalArgumentException.class, () -> new Mutation("k", true, new byte[0], 5));
    assertThrows(IllegalArgumentException.class, () -> Command.txn(0, 5, 0, List.of(), List.of()));

    KvMachine m = new KvMachine(60_000, 10);
    for (byte[] bad :
        List.of(
            txnBytes(w -> w.writeInt(1).writeString("k").writeByte(9).writeByte(1).writeLong(0)),
            txnBytes(w -> w.writeInt(1).writeString("k").writeByte(1).writeByte(9).writeLong(0)),
            txnBytes(w -> w.writeInt(1).writeString("k").writeByte(1).writeByte(1).writeLong(-2)),
            txnBytes(w -> w.writeInt(Command.MAX_TXN_ITEMS + 1)),
            txnBytes(w -> w.writeInt(0).writeInt(1).writeByte(7).writeString("k")),
            txnBytes(
                w ->
                    w.writeInt(0)
                        .writeInt(1)
                        .writeByte(2)
                        .writeString("k")
                        .writeLong(0)
                        .writeBytes(b("x"))),
            txnBytes(
                w ->
                    w.writeInt(0)
                        .writeInt(2)
                        .writeByte(3)
                        .writeString("k")
                        .writeByte(3)
                        .writeString("k")),
            txnBytes(w -> w.writeInt(0).writeInt(1).writeByte(3).writeString("")),
            txnBytes(w -> w.writeInt(0).writeInt(0).writeByte(0)))) {
      assertThrows(CodecException.class, () -> Command.decode(bad));
      assertEquals(new Result(Result.Status.INVALID, 0), Result.decode(m.apply(1, bad)));
    }
    assertEquals(0, m.size());
    // A well-formed body written the same way decodes, so the cases above fail for their reason.
    Command good =
        Command.decode(
            txnBytes(
                w ->
                    w.writeInt(1)
                        .writeString("k")
                        .writeByte(2)
                        .writeByte(3)
                        .writeBytes(b("v"))
                        .writeInt(1)
                        .writeByte(2)
                        .writeString("k")
                        .writeLong(9)
                        .writeBytes(b("x"))));
    assertEquals(List.of(Compare.value("k", Relation.LESS, b("v"))), good.compares());
    assertEquals(List.of(Mutation.putWithTtl("k", b("x"), 9)), good.mutations());
  }

  private static byte[] txnBytes(java.util.function.Consumer<ByteWriter> body) {
    ByteWriter w = new ByteWriter().writeByte(6).writeLong(0).writeLong(0).writeLong(0);
    body.accept(w);
    return w.toByteArray();
  }

  /** A key's value and version in the reference model. */
  private static final class Ref {
    private final byte[] value;
    private final long version;

    Ref(byte[] value, long version) {
      this.value = value;
      this.version = version;
    }

    byte[] value() {
      return value;
    }

    long version() {
      return version;
    }
  }

  private static final List<Relation> RELATIONS = List.of(Relation.values());

  /**
   * Applies random transactions, puts and deletes to a machine and to a plain map that implements
   * the same rules in the obvious way, and checks after every entry that they agree, that a second
   * replica produces the same results, and that one restarted from snapshots does too.
   */
  @Test
  void randomTransactionsMatchAReferenceModelOnEveryReplica() {
    Random rnd = new Random(7);
    KvMachine a = new KvMachine(60_000, 10);
    KvMachine b = new KvMachine(60_000, 10);
    Map<String, Ref> model = new HashMap<>();
    int applied = 0;
    int refused = 0;
    for (long index = 1; index <= 6_000; index++) {
      Command c;
      Result expected;
      if (rnd.nextInt(4) == 0) {
        String key = "k" + rnd.nextInt(12);
        if (rnd.nextBoolean()) {
          byte[] v = b("p" + index);
          c = Command.put(1, 0, 0, key, v, -1);
          model.put(key, new Ref(v, index));
          expected = ok(index);
        } else {
          c = Command.delete(1, 0, 0, key, -1);
          Ref old = model.remove(key);
          expected = ok(old == null ? 0 : old.version());
        }
      } else {
        List<Compare> compares = new ArrayList<>();
        for (int i = rnd.nextInt(4); i > 0; i--) {
          String key = "k" + rnd.nextInt(12);
          Relation r = RELATIONS.get(rnd.nextInt(RELATIONS.size()));
          Ref cur = model.get(key);
          if (rnd.nextBoolean()) {
            // Mostly near the key's real version, so clauses both hold and fail.
            long base = cur == null ? 0 : cur.version();
            compares.add(Compare.version(key, r, Math.max(0, base + rnd.nextInt(3) - 1)));
          } else {
            byte[] operand =
                cur != null && rnd.nextBoolean() ? cur.value() : b("p" + rnd.nextInt((int) index));
            compares.add(Compare.value(key, r, operand));
          }
        }
        List<Mutation> mutations = new ArrayList<>();
        List<String> keys = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
          keys.add("k" + i);
        }
        java.util.Collections.shuffle(keys, rnd);
        for (String key : keys.subList(0, rnd.nextInt(5))) {
          mutations.add(
              rnd.nextInt(3) == 0 ? Mutation.delete(key) : Mutation.put(key, b("t" + index)));
        }
        c = txn(1, compares, mutations);
        int firstFailed = -1;
        for (int i = 0; i < compares.size() && firstFailed < 0; i++) {
          if (!modelHolds(model, compares.get(i))) {
            firstFailed = i;
          }
        }
        if (firstFailed >= 0) {
          expected = failed(firstFailed);
          refused++;
        } else {
          for (Mutation mu : mutations) {
            if (mu.delete()) {
              model.remove(mu.key());
            } else {
              model.put(mu.key(), new Ref(mu.value(), index));
            }
          }
          expected = ok(index);
          applied++;
        }
      }
      byte[] cmd = c.encode();
      byte[] ra = a.apply(index, cmd);
      assertEquals(expected, Result.decode(ra), "entry " + index + ": " + c.compares());
      if (index % 900 == 0) {
        b = new KvMachine(60_000, 10);
        restore(b, bytes(a));
      } else {
        assertArrayEquals(ra, b.apply(index, cmd));
      }
      assertEquals(model.size(), a.size());
      for (Map.Entry<String, Ref> e : model.entrySet()) {
        KvMachine.Value v = a.get(e.getKey()).orElseThrow();
        assertArrayEquals(e.getValue().value(), v.bytes());
        assertEquals(e.getValue().version(), v.version());
      }
    }
    assertArrayEquals(bytes(a), bytes(b));
    // Both outcomes were exercised often.
    assertTrue(applied > 1_000, "applied " + applied);
    assertTrue(refused > 1_000, "refused " + refused);
  }

  private static boolean modelHolds(Map<String, Ref> model, Compare c) {
    Ref cur = model.get(c.key());
    if (c.target() == Command.Target.VERSION) {
      long v = cur == null ? 0 : cur.version();
      return switch (c.relation()) {
        case EQUAL -> v == c.version();
        case NOT_EQUAL -> v != c.version();
        case LESS -> v < c.version();
        case GREATER -> v > c.version();
      };
    }
    if (cur == null) {
      return false;
    }
    int cmp = Arrays.compareUnsigned(cur.value(), c.value());
    return switch (c.relation()) {
      case EQUAL -> cmp == 0;
      case NOT_EQUAL -> cmp != 0;
      case LESS -> cmp < 0;
      case GREATER -> cmp > 0;
    };
  }
}
