package io.github.laiwf94.keel.kv;

import static io.github.laiwf94.keel.replica.MachineSnapshots.bytes;
import static io.github.laiwf94.keel.replica.MachineSnapshots.restore;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.codec.ByteWriter;
import io.github.laiwf94.keel.codec.CodecException;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class KvMachineTest {
  static byte[] b(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  static Result apply(KvMachine m, long index, Command c) {
    return Result.decode(m.apply(index, c.encode()));
  }

  static String value(KvMachine m, String key) {
    return m.get(key).map(v -> new String(v.bytes(), StandardCharsets.UTF_8)).orElse(null);
  }

  @Test
  void putGetDeleteWithVersions() {
    KvMachine m = new KvMachine(60_000, 100);
    assertEquals(
        new Result(Result.Status.OK, 3), apply(m, 3, Command.put(1, 0, 0, "k", b("v1"), -1)));
    assertEquals("v1", value(m, "k"));
    assertEquals(3, m.get("k").orElseThrow().version());
    assertEquals(
        new Result(Result.Status.CONFLICT, 3), apply(m, 4, Command.put(1, 0, 0, "k", b("x"), 2)));
    assertEquals(
        new Result(Result.Status.OK, 5), apply(m, 5, Command.put(1, 0, 0, "k", b("v2"), 3)));
    assertEquals(
        new Result(Result.Status.CONFLICT, 5),
        apply(m, 6, Command.put(1, 0, 0, "k", b("x"), Command.ABSENT)));
    assertEquals(
        new Result(Result.Status.OK, 7),
        apply(m, 7, Command.put(1, 0, 0, "new", b("n"), Command.ABSENT)));
    assertEquals(new Result(Result.Status.OK, 5), apply(m, 8, Command.delete(1, 0, 0, "k", 5)));
    assertEquals(null, value(m, "k"));
    assertEquals(new Result(Result.Status.OK, 0), apply(m, 9, Command.delete(1, 0, 0, "k", -1)));
    assertEquals(
        new Result(Result.Status.CONFLICT, 7), apply(m, 10, Command.delete(1, 0, 0, "new", 1)));
    assertEquals(1, m.size());
  }

  @Test
  void retriedRequestAppliesOnceAndReturnsTheFirstResult() {
    KvMachine m = new KvMachine(60_000, 100);
    long client = apply(m, 1, Command.register(10)).version();
    assertEquals(1, client);
    Command put = Command.put(11, client, 1, "k", b("a"), -1);
    assertEquals(new Result(Result.Status.OK, 2), apply(m, 2, put));
    // Someone else overwrites the key, then the client's retry of seq 1 arrives.
    apply(m, 3, Command.put(12, 0, 0, "k", b("other"), -1));
    assertEquals(new Result(Result.Status.OK, 2), apply(m, 4, put));
    assertEquals("other", value(m, "k"));
    assertEquals(
        new Result(Result.Status.OK, 5), apply(m, 5, Command.put(13, client, 2, "k", b("b"), -1)));
    assertEquals(new Result(Result.Status.STALE, 0), apply(m, 6, put));
    assertEquals("b", value(m, "k"));
  }

  @Test
  void sessionsExpireByLogTimeAndTheTableIsBounded() {
    KvMachine m = new KvMachine(1_000, 2);
    long a = apply(m, 1, Command.register(0)).version();
    long b = apply(m, 2, Command.register(500)).version();
    apply(m, 3, Command.put(900, a, 1, "k", b("x"), -1));
    // At t=1600 b has been idle for 1100 ms and expires; a was active at 900.
    assertEquals(
        new Result(Result.Status.SESSION_EXPIRED, 0),
        apply(m, 4, Command.put(1600, b, 1, "k", b("y"), -1)));
    assertEquals(1, m.sessionCount());
    // Clock never runs backwards, even if a new leader's clock is behind.
    assertEquals(
        new Result(Result.Status.OK, 5), apply(m, 5, Command.put(100, a, 2, "k", b("z"), -1)));
    long c = apply(m, 6, Command.register(1700)).version();
    long d = apply(m, 7, Command.register(1700)).version();
    assertEquals(2, m.sessionCount());
    assertEquals(
        new Result(Result.Status.SESSION_EXPIRED, 0),
        apply(m, 8, Command.put(1700, a, 3, "k", b("q"), -1)));
    assertEquals(Result.Status.OK, apply(m, 9, Command.put(1700, c, 1, "k", b("c"), -1)).status());
    assertEquals(Result.Status.OK, apply(m, 10, Command.put(1700, d, 1, "k", b("d"), -1)).status());
  }

  @Test
  void snapshotRoundTripPreservesDataSessionsAndEvictionOrder() {
    KvMachine m = new KvMachine(1_000, 2);
    long a = apply(m, 1, Command.register(0)).version();
    long b = apply(m, 2, Command.register(0)).version();
    apply(m, 3, Command.put(10, a, 1, "x", b("1"), -1));
    apply(m, 4, Command.put(10, 0, 0, "y", b("2"), -1));
    KvMachine copy = new KvMachine(1_000, 2);
    restore(copy, bytes(m));
    assertArrayEquals(bytes(m), bytes(copy));
    assertEquals("1", value(copy, "x"));
    // The retry is still deduplicated after restore.
    assertEquals(
        new Result(Result.Status.OK, 3), apply(copy, 5, Command.put(20, a, 1, "x", b("9"), -1)));
    // Registering a third session evicts b, the least recently used, in both copies.
    apply(m, 6, Command.register(30));
    apply(copy, 6, Command.register(30));
    assertEquals(
        Result.Status.SESSION_EXPIRED,
        apply(copy, 7, Command.put(30, b, 1, "z", b("z"), -1)).status());
    // A session that registered but never wrote also survives a snapshot.
    KvMachine fresh = new KvMachine(1_000, 2);
    apply(fresh, 1, Command.register(0));
    KvMachine fresh2 = new KvMachine(1_000, 2);
    restore(fresh2, bytes(fresh));
    assertEquals(1, fresh2.sessionCount());
  }

  @Test
  void aLargeStateStreamsInBlocksAndAFailedRestoreChangesNothing() throws Exception {
    KvMachine m = new KvMachine(1_000, 4);
    long client = apply(m, 1, Command.register(0)).version();
    byte[] value = new byte[1000];
    for (int i = 0; i < 2000; i++) {
      apply(m, 2 + i, Command.put(5, 0, 0, "key" + i, value, -1));
    }
    apply(m, 3000, Command.put(6, client, 1, "last", b("v"), -1));
    // The snapshot reaches the stream in pieces, none much larger than the 64 KiB flush size.
    java.util.List<Integer> writes = new java.util.ArrayList<>();
    java.io.ByteArrayOutputStream all = new java.io.ByteArrayOutputStream();
    m.snapshot(
        new java.io.OutputStream() {
          @Override
          public void write(int b) {
            all.write(b);
            writes.add(1);
          }

          @Override
          public void write(byte[] b, int off, int len) {
            all.write(b, off, len);
            writes.add(len);
          }
        });
    assertTrue(all.size() > 2_000_000);
    assertTrue(writes.size() > 25, "writes: " + writes.size());
    assertTrue(writes.stream().allMatch(n -> n < (64 << 10) + 2048), writes.toString());
    assertArrayEquals(bytes(m), all.toByteArray());
    KvMachine copy = new KvMachine(1_000, 4);
    restore(copy, all.toByteArray());
    assertEquals(2001, copy.size());
    assertArrayEquals(bytes(m), bytes(copy));
    // A snapshot cut short, or with a byte too many, leaves the machine as it was.
    byte[] cut = java.util.Arrays.copyOf(all.toByteArray(), all.size() - 5);
    assertThrows(CodecException.class, () -> restore(copy, cut));
    byte[] longer = java.util.Arrays.copyOf(all.toByteArray(), all.size() + 1);
    assertThrows(CodecException.class, () -> restore(copy, longer));
    assertArrayEquals(bytes(m), bytes(copy));
  }

  @Test
  void corruptCommandsAreRejectedDeterministically() {
    KvMachine m = new KvMachine(1_000, 2);
    assertEquals(
        new Result(Result.Status.INVALID, 0), Result.decode(m.apply(1, new byte[] {9, 9})));
    assertEquals(new Result(Result.Status.INVALID, 0), Result.decode(m.apply(1, new byte[0])));
    assertThrows(CodecException.class, () -> restore(m, new byte[] {1, 2, 3}));
    assertThrows(CodecException.class, () -> Result.decode(new byte[] {7, 0, 0, 0, 0, 0, 0, 0, 0}));
    byte[] badKey =
        new ByteWriter()
            .writeByte(2)
            .writeLong(0)
            .writeLong(0)
            .writeLong(0)
            .writeString("")
            .writeLong(-1)
            .writeBytes(new byte[0])
            .toByteArray();
    assertThrows(CodecException.class, () -> Command.decode(badKey));
  }

  @Test
  void commandValidation() {
    assertThrows(IllegalArgumentException.class, () -> Command.put(0, 0, 0, "", b("v"), -1));
    assertThrows(IllegalArgumentException.class, () -> Command.put(0, 0, 0, "a\nb", b("v"), -1));
    assertThrows(
        IllegalArgumentException.class, () -> Command.put(0, 0, 0, "k".repeat(1025), b(""), -1));
    assertThrows(
        IllegalArgumentException.class,
        () -> Command.put(0, 0, 0, "k", new byte[Command.MAX_VALUE_BYTES + 1], -1));
    assertThrows(IllegalArgumentException.class, () -> Command.put(-1, 0, 0, "k", b(""), -1));
    assertThrows(IllegalArgumentException.class, () -> Command.put(0, 0, 0, "k", b(""), -2));
    assertThrows(IllegalArgumentException.class, () -> Command.put(0, 5, 0, "k", b(""), -1));
    assertThrows(NullPointerException.class, () -> Command.validateKey(null));
    assertThrows(IllegalArgumentException.class, () -> new KvMachine(0, 1));
    assertThrows(IllegalArgumentException.class, () -> new KvMachine(1, 0));
    Command c = Command.delete(5, 1, 2, "ключ", 7);
    Command d = Command.decode(c.encode());
    assertEquals(Command.Op.DELETE, d.op());
    assertEquals(5, d.timestamp());
    assertEquals(1, d.clientId());
    assertEquals(2, d.seq());
    assertEquals("ключ", d.key());
    assertEquals(7, d.expectedVersion());
    assertEquals(0, d.value().length);
    assertTrue(Command.decode(Command.register(3).encode()).op() == Command.Op.REGISTER);
  }

  @Test
  void identicalLogsGiveIdenticalReplicas() {
    KvMachine x = new KvMachine(500, 3);
    KvMachine y = new KvMachine(500, 3);
    java.util.Random r = new java.util.Random(1);
    for (long i = 1; i <= 2_000; i++) {
      Command c =
          switch (r.nextInt(4)) {
            case 0 -> Command.register(i * 3);
            case 1 ->
                Command.put(
                    i * 3, r.nextInt(5), 1 + r.nextInt(3), "k" + r.nextInt(20), b("v" + i), -1);
            case 2 -> Command.delete(i * 3, 0, 0, "k" + r.nextInt(20), r.nextInt(3) - 1);
            default -> Command.put(i * 3, 0, 0, "k" + r.nextInt(20), b("w" + i), r.nextInt(50));
          };
      byte[] cmd = c.encode();
      assertArrayEquals(x.apply(i, cmd), y.apply(i, cmd));
    }
    assertArrayEquals(bytes(x), bytes(y));
  }

  static java.util.List<String> keys(KvMachine.Page page) {
    return page.entries().stream().map(KvMachine.Entry::key).toList();
  }

  static KvMachine machineWith(String... keys) {
    KvMachine m = new KvMachine(60_000, 10);
    long index = 1;
    for (String k : keys) {
      apply(m, index++, Command.put(1, 0, 0, k, b("v-" + k), -1));
    }
    return m;
  }

  static final java.util.Optional<String> NONE = java.util.Optional.empty();

  @Test
  void keysAreOrderedByTheirUtf8Bytes() {
    // U+E000 sorts before U+1F600 in UTF-8 but after it in UTF-16, where U+1F600 is a surrogate
    // pair starting with U+D83D.
    String smile = new String(Character.toChars(0x1F600));
    KvMachine m = machineWith(smile, "\uE000", "\uFFFD", "z", "a", "\u00e9", "\uD7FF", "ab");
    assertEquals(
        java.util.List.of("a", "ab", "z", "\u00e9", "\uD7FF", "\uE000", "\uFFFD", smile),
        keys(m.scan(KvMachine.Range.all(), NONE, 100, 1 << 20, false)));
    assertTrue("\uE000".compareTo(smile) > 0, "UTF-16 order differs here");
    assertTrue(KvMachine.KEY_ORDER.compare("\uE000", smile) < 0);

    // For random strings over the whole range of code points, the order is the order of the
    // UTF-8 bytes, compared unsigned.
    java.util.Random r = new java.util.Random(7);
    int[] edges = {0x20, 0x7F, 0x80, 0x7FF, 0x800, 0xD7FF, 0xE000, 0xFFFF, 0x10000, 0x10FFFF};
    for (int i = 0; i < 20_000; i++) {
      String x = randomKey(r, edges);
      String y = r.nextInt(4) == 0 ? x + randomKey(r, edges) : randomKey(r, edges);
      int bytes =
          Integer.signum(
              java.util.Arrays.compareUnsigned(
                  x.getBytes(StandardCharsets.UTF_8), y.getBytes(StandardCharsets.UTF_8)));
      assertEquals(bytes, Integer.signum(KvMachine.KEY_ORDER.compare(x, y)), x + " vs " + y);
      assertEquals(-bytes, Integer.signum(KvMachine.KEY_ORDER.compare(y, x)));
    }
  }

  static String randomKey(java.util.Random r, int[] edges) {
    StringBuilder sb = new StringBuilder();
    int n = 1 + r.nextInt(4);
    for (int i = 0; i < n; i++) {
      int cp;
      do {
        cp =
            r.nextBoolean()
                ? edges[r.nextInt(edges.length)] + r.nextInt(3) - 1
                : 0x20 + r.nextInt(0x10FFFF - 0x20);
      } while (cp < 0x20 || cp > 0x10FFFF || (cp >= 0xD800 && cp < 0xE000) || cp == 0x7F);
      sb.appendCodePoint(cp);
    }
    return sb.toString();
  }

  @Test
  void prefixAndRangeScansReturnKeysInOrder() {
    KvMachine m = machineWith("app/b", "app/a", "apple", "app", "ap", "b", "app/c/d", "apq");
    KvMachine.Page p = m.scan(KvMachine.Range.prefix("app/"), NONE, 100, 1 << 20, false);
    assertEquals(java.util.List.of("app/a", "app/b", "app/c/d"), keys(p));
    assertTrue(!p.more());
    assertEquals("v-app/a", new String(p.entries().get(0).value().bytes(), StandardCharsets.UTF_8));
    assertEquals(2, p.entries().get(0).value().version());
    assertEquals(
        java.util.List.of("app", "app/a", "app/b", "app/c/d", "apple"),
        keys(m.scan(KvMachine.Range.prefix("app"), NONE, 100, 1 << 20, false)));
    assertEquals(
        java.util.List.of(), keys(m.scan(KvMachine.Range.prefix("zz"), NONE, 100, 1 << 20, false)));
    // [start, end): start included, end excluded, either side may be open.
    assertEquals(
        java.util.List.of("app/b", "app/c/d", "apple"),
        keys(
            m.scan(
                KvMachine.Range.between("app/b", java.util.Optional.of("apq")),
                NONE,
                100,
                1 << 20,
                false)));
    assertEquals(
        java.util.List.of("apq", "b"),
        keys(m.scan(KvMachine.Range.between("apple0", NONE), NONE, 100, 1 << 20, false)));
    assertEquals(
        java.util.List.of("ap", "app"),
        keys(
            m.scan(
                KvMachine.Range.between("", java.util.Optional.of("app/")),
                NONE,
                100,
                1 << 20,
                false)));
    // An empty or inverted range is empty.
    assertEquals(
        java.util.List.of(),
        keys(
            m.scan(
                KvMachine.Range.between("b", java.util.Optional.of("a")),
                NONE,
                100,
                1 << 20,
                false)));
    // A prefix narrows a start and end: before the prefix starts from it, after it is empty.
    assertEquals(
        java.util.List.of("app/a", "app/b"),
        keys(
            m.scan(
                new KvMachine.Range("a", java.util.Optional.of("app/c"), "app/"),
                NONE,
                100,
                1 << 20,
                false)));
    assertEquals(
        java.util.List.of(),
        keys(m.scan(new KvMachine.Range("b", NONE, "app/"), NONE, 100, 1 << 20, false)));
    assertThrows(
        IllegalArgumentException.class,
        () -> m.scan(KvMachine.Range.all(), NONE, 0, 1 << 20, false));
    assertThrows(
        IllegalArgumentException.class, () -> m.scan(KvMachine.Range.all(), NONE, 1, 0, false));
    assertThrows(NullPointerException.class, () -> new KvMachine.Range(null, NONE, ""));
  }

  @Test
  void pagesFollowEachOtherWithoutGapsOrRepeats() {
    java.util.Random r = new java.util.Random(3);
    KvMachine m = new KvMachine(60_000, 10);
    java.util.TreeSet<String> all = new java.util.TreeSet<>(KvMachine.KEY_ORDER);
    for (int i = 1; i <= 500; i++) {
      String k = (r.nextBoolean() ? "p/" : "q/") + Integer.toString(r.nextInt(10_000), 36);
      apply(m, i, Command.put(1, 0, 0, k, new byte[r.nextInt(40)], -1));
      all.add(k);
    }
    for (KvMachine.Range range :
        java.util.List.of(
            KvMachine.Range.prefix("p/"),
            KvMachine.Range.between("p/5", java.util.Optional.of("q/5")),
            KvMachine.Range.all())) {
      java.util.List<String> expected = all.stream().filter(range::contains).toList();
      for (int limit : new int[] {1, 7, 1000}) {
        java.util.List<String> got = new java.util.ArrayList<>();
        java.util.Optional<String> after = NONE;
        int pages = 0;
        while (true) {
          KvMachine.Page p = m.scan(range, after, limit, 1 << 20, false);
          assertTrue(p.entries().size() <= limit);
          got.addAll(keys(p));
          pages++;
          if (!p.more()) {
            break;
          }
          assertEquals(limit, p.entries().size(), "a page ends early only at the end");
          after = java.util.Optional.of(got.get(got.size() - 1));
        }
        assertEquals(expected, got, range + " limit " + limit);
        assertEquals(Math.max(1, (expected.size() + limit - 1) / limit), pages);
      }
    }
    // A page that ends exactly at the last key does not claim there is more.
    KvMachine few = machineWith("a", "b");
    assertTrue(!few.scan(KvMachine.Range.all(), NONE, 2, 1 << 20, false).more());
    assertTrue(few.scan(KvMachine.Range.all(), NONE, 1, 1 << 20, false).more());
    // A token before the range starts the range from its beginning.
    assertEquals(
        java.util.List.of("b"),
        keys(
            few.scan(
                KvMachine.Range.between("b", NONE),
                java.util.Optional.of("a"),
                9,
                1 << 20,
                false)));
  }

  @Test
  void aPageStopsAtItsByteBudget() {
    KvMachine m = new KvMachine(60_000, 10);
    for (int i = 0; i < 10; i++) {
      apply(m, i + 1, Command.put(1, 0, 0, "k" + i, new byte[1000], -1));
    }
    // Each entry is 1002 bytes: three fit in 3500, the fourth would not.
    KvMachine.Page p = m.scan(KvMachine.Range.all(), NONE, 100, 3500, false);
    assertEquals(java.util.List.of("k0", "k1", "k2"), keys(p));
    assertTrue(p.more());
    // One entry larger than the budget is still returned on its own, so a scan always advances.
    p = m.scan(KvMachine.Range.all(), java.util.Optional.of("k2"), 100, 10, false);
    assertEquals(java.util.List.of("k3"), keys(p));
    assertTrue(p.more());
    // Without values, only the keys count.
    p = m.scan(KvMachine.Range.all(), NONE, 100, 3500, true);
    assertEquals(10, p.entries().size());
    assertTrue(!p.more());
  }

  @Test
  void restoredMachinesKeepTheKeyOrder() {
    String smile = new String(Character.toChars(0x1F600));
    KvMachine m = machineWith(smile, "\uE000", "a");
    KvMachine copy = new KvMachine(60_000, 10);
    restore(copy, bytes(m));
    assertEquals(
        java.util.List.of("a", "\uE000", smile),
        keys(copy.scan(KvMachine.Range.all(), NONE, 10, 1 << 20, false)));
    assertArrayEquals(bytes(m), bytes(copy));
  }
}
