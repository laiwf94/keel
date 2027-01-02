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
            case 1 -> {
              // Sessions with several requests in flight, some acknowledging, in any order.
              long client = r.nextInt(5);
              long seq = 1L + r.nextInt(80);
              Command put = Command.put(i * 3, client, seq, "k" + r.nextInt(20), b("v" + i), -1);
              yield client > 0 && r.nextBoolean() ? put.withAcked(r.nextLong(seq)) : put;
            }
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

  static Command ttlPut(long ts, String key, String value, long ttlMs) {
    return Command.putWithTtl(ts, 0, 0, key, b(value), Command.ANY_VERSION, ttlMs);
  }

  static java.util.List<String> allKeys(KvMachine m) {
    return keys(m.scan(KvMachine.Range.all(), NONE, 1000, 1 << 20, true));
  }

  @Test
  void aKeyExpiresWhenTheReplicatedClockReachesItsDeadline() {
    KvMachine m = new KvMachine(60_000, 10);
    assertEquals(new Result(Result.Status.OK, 1), apply(m, 1, ttlPut(100, "t", "v", 1_000)));
    apply(m, 2, Command.put(100, 0, 0, "plain", b("p"), -1));
    assertEquals(1_100, m.get("t").orElseThrow().expiresAt());
    assertEquals(0, m.get("plain").orElseThrow().expiresAt());
    // One millisecond before the deadline the key is there for reads and conditional writes.
    apply(m, 3, Command.put(1_099, 0, 0, "other", b("o"), -1));
    assertEquals("v", value(m, "t"));
    assertEquals(java.util.List.of("other", "plain", "t"), allKeys(m));
    // At the deadline it is gone for gets, scans and version checks, on the entry that moved the
    // clock, though it is still held in memory until an EXPIRE removes it.
    assertEquals(
        new Result(Result.Status.CONFLICT, 0),
        apply(m, 4, Command.put(1_100, 0, 0, "t", b("x"), 1)));
    assertEquals(null, value(m, "t"));
    assertEquals(java.util.List.of("other", "plain"), allKeys(m));
    assertEquals(3, m.size());
    assertEquals(1, m.expiringCount());
    // A create-only put succeeds on the expired key and replaces it with a key without a TTL.
    assertEquals(
        new Result(Result.Status.OK, 5),
        apply(m, 5, Command.put(1_100, 0, 0, "t", b("new"), Command.ABSENT)));
    assertEquals("new", value(m, "t"));
    assertEquals(0, m.expiringCount());
    assertTrue(m.nextDeadline().isEmpty());
    // Time passing does not touch keys without a TTL.
    apply(m, 6, Command.expire(1_000_000, 10));
    assertEquals(java.util.List.of("other", "plain", "t"), allKeys(m));
  }

  @Test
  void rewritingOrDeletingAKeyReplacesItsDeadline() {
    KvMachine m = new KvMachine(60_000, 10);
    apply(m, 1, ttlPut(0, "k", "a", 100));
    // A later put with a TTL counts from the clock when it applies, not from the first write.
    apply(m, 2, ttlPut(50, "k", "b", 100));
    assertEquals(150, m.get("k").orElseThrow().expiresAt());
    assertEquals(1, m.expiringCount());
    apply(m, 3, Command.expire(120, 10));
    assertEquals("b", value(m, "k"));
    // A plain put clears the TTL.
    apply(m, 4, Command.put(120, 0, 0, "k", b("c"), -1));
    assertEquals(0, m.expiringCount());
    assertEquals(new Result(Result.Status.OK, 0), apply(m, 5, Command.expire(10_000, 10)));
    assertEquals("c", value(m, "k"));
    // A delete drops the deadline with the key.
    apply(m, 6, ttlPut(10_000, "k", "d", 100));
    apply(m, 7, Command.delete(10_000, 0, 0, "k", 6));
    assertEquals(0, m.expiringCount());
    assertEquals(0, m.size());
    // Deleting a key that has expired but is still in memory removes it and reports no version.
    apply(m, 8, ttlPut(10_000, "e", "x", 10));
    apply(m, 9, Command.put(10_010, 0, 0, "tick", b(""), -1));
    assertEquals(
        new Result(Result.Status.OK, 0), apply(m, 10, Command.delete(10_010, 0, 0, "e", -1)));
    assertEquals(0, m.expiringCount());
    assertEquals(1, m.size());
  }

  @Test
  void theClockDoesNotRunBackwardsForDeadlines() {
    KvMachine m = new KvMachine(60_000, 10);
    apply(m, 1, Command.put(5_000, 0, 0, "a", b("a"), -1));
    // A new leader whose clock is behind stamps 1,000; the deadline counts from 5,000.
    apply(m, 2, ttlPut(1_000, "k", "v", 500));
    assertEquals(5_500, m.get("k").orElseThrow().expiresAt());
    assertEquals(5_000, m.clock());
    apply(m, 3, Command.expire(5_400, 10));
    assertEquals("v", value(m, "k"));
    apply(m, 4, Command.expire(5_500, 10));
    assertEquals(null, value(m, "k"));
    assertEquals(java.util.List.of("a"), allKeys(m));
    assertEquals(1, m.size());
  }

  @Test
  void aRetriedTtlPutKeepsTheFirstDeadline() {
    KvMachine m = new KvMachine(60_000, 10);
    long client = apply(m, 1, Command.register(0)).version();
    Command put = Command.putWithTtl(100, client, 1, "k", b("v"), -1, 1_000);
    assertEquals(new Result(Result.Status.OK, 2), apply(m, 2, put));
    // The retry arrives later in the log; the stored result comes back and nothing is re-stamped.
    apply(m, 3, Command.put(900, 0, 0, "x", b(""), -1));
    assertEquals(new Result(Result.Status.OK, 2), apply(m, 4, put));
    assertEquals(1_100, m.get("k").orElseThrow().expiresAt());
    assertEquals(1, m.expiringCount());
  }

  @Test
  void expireRemovesAtMostItsBatchEarliestDeadlineFirst() {
    KvMachine m = new KvMachine(60_000, 10);
    // 25 keys whose deadlines run backwards from the key order, 10 ms apart: k00 at 1,240 ... k24
    // at 1,000. Ties on the deadline go by key, so give two keys the same one.
    for (int i = 0; i < 25; i++) {
      apply(m, i + 1, ttlPut(0, String.format("k%02d", i), "v", 1_000 + 10L * (24 - i)));
    }
    apply(m, 26, ttlPut(0, "k25", "v", 1_000));
    apply(m, 27, Command.put(0, 0, 0, "plain", b("p"), -1));
    assertEquals(1_000, m.nextDeadline().getAsLong());
    // Nothing is due yet.
    assertEquals(new Result(Result.Status.OK, 0), apply(m, 28, Command.expire(999, 100)));
    assertEquals(27, m.size());
    // At 1,200 the 22 keys k04..k25 are due, k00..k03 are not. Batches of 10 take k24 and k25
    // (both due at 1,000) first, then the next deadlines in order.
    assertEquals(new Result(Result.Status.OK, 10), apply(m, 29, Command.expire(1_200, 10)));
    assertEquals(17, m.size());
    assertTrue(m.get("k24").isEmpty() && m.get("k25").isEmpty());
    assertEquals(1_090, m.nextDeadline().getAsLong());
    // Keys that are due but not yet removed are invisible all the same.
    assertEquals(java.util.List.of("k00", "k01", "k02", "k03", "plain"), allKeys(m));
    assertEquals(new Result(Result.Status.OK, 10), apply(m, 30, Command.expire(1_200, 10)));
    assertEquals(new Result(Result.Status.OK, 2), apply(m, 31, Command.expire(1_200, 10)));
    assertEquals(new Result(Result.Status.OK, 0), apply(m, 32, Command.expire(1_200, 10)));
    assertEquals(5, m.size());
    assertEquals(1_210, m.nextDeadline().getAsLong());
    assertEquals(4, m.expiringCount());
    assertEquals(new Result(Result.Status.OK, 4), apply(m, 33, Command.expire(5_000, 10)));
    assertEquals(java.util.List.of("plain"), allKeys(m));
    assertTrue(m.nextDeadline().isEmpty());
  }

  @Test
  void replicasThatApplyTheSameLogExpireTheSameKeys() {
    java.util.Random rnd = new java.util.Random(42);
    java.util.List<byte[]> log = new java.util.ArrayList<>();
    long ts = 0;
    for (int i = 0; i < 5_000; i++) {
      ts += rnd.nextInt(20);
      String key = "k" + rnd.nextInt(300);
      Command c =
          switch (rnd.nextInt(5)) {
            case 0 -> Command.put(ts, 0, 0, key, b("p" + i), -1);
            case 1 -> Command.delete(ts, 0, 0, key, -1);
            case 2 -> Command.expire(ts, 1 + rnd.nextInt(20));
            default -> ttlPut(ts, key, "t" + i, 1 + rnd.nextInt(2_000));
          };
      log.add(c.encode());
    }
    KvMachine a = new KvMachine(60_000, 10);
    KvMachine b = new KvMachine(60_000, 10);
    for (int i = 0; i < log.size(); i++) {
      byte[] ra = a.apply(i + 1, log.get(i));
      // The second replica restarts from a snapshot of the first every 700 entries.
      if (i % 700 == 699) {
        b = new KvMachine(60_000, 10);
        restore(b, bytes(a));
      } else {
        assertArrayEquals(ra, b.apply(i + 1, log.get(i)));
      }
      assertEquals(allKeys(a), allKeys(b));
      assertEquals(a.nextDeadline(), b.nextDeadline());
    }
    assertArrayEquals(bytes(a), bytes(b));
    assertTrue(a.expiringCount() > 0);
  }

  @Test
  void deadlinesSurviveASnapshotAndOldSnapshotsStillRestore() {
    KvMachine m = new KvMachine(60_000, 10);
    apply(m, 1, ttlPut(100, "b", "1", 1_000));
    apply(m, 2, Command.put(100, 0, 0, "a", b("2"), -1));
    apply(m, 3, ttlPut(100, "c", "3", 500));
    KvMachine copy = new KvMachine(60_000, 10);
    restore(copy, bytes(m));
    assertArrayEquals(bytes(m), bytes(copy));
    assertEquals(600, copy.nextDeadline().getAsLong());
    assertEquals(1_100, copy.get("b").orElseThrow().expiresAt());
    apply(copy, 4, Command.expire(600, 10));
    assertEquals(java.util.List.of("a", "b"), allKeys(copy));

    // A snapshot written before TTLs ends after the sessions and restores with no deadlines.
    byte[] old =
        new ByteWriter()
            .writeLong(100)
            .writeInt(1)
            .writeString("a")
            .writeBytes(b("2"))
            .writeLong(2)
            .writeInt(0)
            .toByteArray();
    restore(copy, old);
    assertEquals(java.util.List.of("a"), allKeys(copy));
    assertEquals(0, copy.expiringCount());
    assertEquals(100, copy.clock());

    // A deadline for a key the snapshot does not hold, or a second one for the same key, is
    // refused and leaves the machine as it was.
    byte[] before = bytes(copy);
    ByteWriter missing =
        new ByteWriter().writeLong(100).writeInt(1).writeString("a").writeBytes(b("2"));
    missing.writeLong(2).writeInt(0).writeInt(1).writeString("zz").writeLong(5);
    assertThrows(CodecException.class, () -> restore(copy, missing.toByteArray()));
    ByteWriter repeated =
        new ByteWriter().writeLong(100).writeInt(2).writeString("a").writeBytes(b("2"));
    repeated.writeLong(2).writeString("b").writeBytes(b("3")).writeLong(3).writeInt(0);
    repeated.writeInt(2).writeString("a").writeLong(5).writeString("a").writeLong(6);
    assertThrows(CodecException.class, () -> restore(copy, repeated.toByteArray()));
    assertArrayEquals(before, bytes(copy));
  }

  @Test
  void ttlAndExpireCommandsRoundTripAndPlainPutsKeepTheirEncoding() {
    Command t = Command.putWithTtl(7, 3, 4, "k", b("v"), 9, 1_500);
    Command d = Command.decode(t.encode());
    assertEquals(Command.Op.PUT_TTL, d.op());
    assertEquals(1_500, d.ttlMs());
    assertEquals(0, d.maxExpired());
    assertEquals(9, d.expectedVersion());
    assertArrayEquals(b("v"), d.value());
    assertArrayEquals(t.encode(), d.encode());
    Command e = Command.decode(Command.expire(11, 250).encode());
    assertEquals(Command.Op.EXPIRE, e.op());
    assertEquals(11, e.timestamp());
    assertEquals(250, e.maxExpired());
    assertEquals(0, e.ttlMs());
    // A plain put is encoded exactly as before TTLs: op 2, then the fields, then the value.
    byte[] plain =
        new ByteWriter()
            .writeByte(2)
            .writeLong(7)
            .writeLong(3)
            .writeLong(4)
            .writeString("k")
            .writeLong(9)
            .writeBytes(b("v"))
            .toByteArray();
    assertArrayEquals(plain, Command.put(7, 3, 4, "k", b("v"), 9).encode());
    assertEquals(0, Command.decode(plain).ttlMs());
    // Out-of-range TTLs and batch sizes are refused when built and when decoded.
    assertThrows(IllegalArgumentException.class, () -> ttlPut(0, "k", "v", 0));
    assertThrows(IllegalArgumentException.class, () -> ttlPut(0, "k", "v", Command.MAX_TTL_MS + 1));
    assertThrows(IllegalArgumentException.class, () -> Command.expire(0, 0));
    assertThrows(
        IllegalArgumentException.class,
        () -> Command.expire(0, Command.MAX_EXPIRED_PER_COMMAND + 1));
    byte[] badTtl =
        new ByteWriter()
            .writeByte(4)
            .writeLong(0)
            .writeLong(0)
            .writeLong(0)
            .writeString("k")
            .writeLong(-1)
            .writeLong(-5)
            .writeBytes(b("v"))
            .toByteArray();
    assertThrows(CodecException.class, () -> Command.decode(badTtl));
    byte[] badExpire = new ByteWriter().writeByte(5).writeLong(0).writeInt(-1).toByteArray();
    assertThrows(CodecException.class, () -> Command.decode(badExpire));
    KvMachine m = new KvMachine(60_000, 10);
    assertEquals(new Result(Result.Status.INVALID, 0), Result.decode(m.apply(1, badExpire)));
  }

  static Command put(long client, long seq, long acked, String key, String value) {
    return Command.put(50, client, seq, key, b(value), -1).withAcked(acked);
  }

  @Test
  void aWindowOfRequestsAppliesOnceEachInAnyOrderAndRetriesGetTheirOwnResults() {
    KvMachine m = new KvMachine(60_000, 10);
    long c = apply(m, 1, Command.register(10)).version();
    // Requests 1 to 4 are in flight together and reach the log as 3, 1, 4, 2.
    assertEquals(new Result(Result.Status.OK, 2), apply(m, 2, put(c, 3, 0, "c", "3")));
    assertEquals(new Result(Result.Status.OK, 3), apply(m, 3, put(c, 1, 0, "a", "1")));
    assertEquals(new Result(Result.Status.OK, 4), apply(m, 4, put(c, 4, 0, "d", "4")));
    assertEquals(new Result(Result.Status.OK, 5), apply(m, 5, put(c, 2, 0, "b", "2")));
    // Someone overwrites every key; retries of all four, in yet another order, change nothing
    // and get the result of their first application.
    for (int i = 0; i < 4; i++) {
      apply(m, 6 + i, Command.put(60, 0, 0, "abcd".substring(i, i + 1), b("x"), -1));
    }
    long index = 10;
    for (long seq : new long[] {2, 4, 1, 3}) {
      Result r = apply(m, index++, put(c, seq, 0, "abcd".substring((int) seq - 1, (int) seq), "!"));
      assertEquals(Result.Status.OK, r.status());
      assertEquals(new long[] {3, 5, 2, 4}[(int) seq - 1], r.version());
    }
    for (String k : new String[] {"a", "b", "c", "d"}) {
      assertEquals("x", value(m, k));
    }
    // Request 6 says the client has the answers up to 2: retries of 1 and 2 are now stale, while
    // 3 and 4 still return their results and 5, never seen, applies.
    assertEquals(Result.Status.OK, apply(m, index++, put(c, 6, 2, "f", "6")).status());
    assertEquals(Result.Status.STALE, apply(m, index++, put(c, 1, 0, "a", "!")).status());
    assertEquals(Result.Status.STALE, apply(m, index++, put(c, 2, 0, "b", "!")).status());
    assertEquals(new Result(Result.Status.OK, 2), apply(m, index++, put(c, 3, 2, "c", "!")));
    assertEquals(new Result(Result.Status.OK, 4), apply(m, index++, put(c, 4, 2, "d", "!")));
    long five = index;
    assertEquals(new Result(Result.Status.OK, five), apply(m, index++, put(c, 5, 2, "e", "5")));
    assertEquals(new Result(Result.Status.OK, five), apply(m, index++, put(c, 5, 4, "e", "!")));
    assertEquals("5", value(m, "e"));
    assertEquals("x", value(m, "c"));
  }

  @Test
  void failuresAndTransactionsAreRememberedPerRequestInTheWindow() {
    KvMachine m = new KvMachine(60_000, 10);
    long c = apply(m, 1, Command.register(10)).version();
    apply(m, 2, Command.put(10, 0, 0, "k", b("v"), -1));
    Command conflict = Command.put(20, c, 2, "k", b("w"), 99).withAcked(0);
    Command txn =
        Command.txn(
                20,
                c,
                1,
                java.util.List.of(Command.Compare.version("k", Command.Relation.EQUAL, 2)),
                java.util.List.of(Command.Mutation.put("t", b("1"))))
            .withAcked(0);
    assertEquals(new Result(Result.Status.CONFLICT, 2), apply(m, 3, conflict));
    assertEquals(new Result(Result.Status.OK, 4), apply(m, 4, txn));
    // k now has version 4, so the clause would fail and the conflict would read 4 on a fresh
    // application; the retries return what happened the first time.
    assertEquals(new Result(Result.Status.CONFLICT, 2), apply(m, 5, conflict));
    assertEquals(new Result(Result.Status.OK, 4), apply(m, 6, txn));
    assertEquals(new Result(Result.Status.OK, 4), apply(m, 7, Command.decode(txn.encode())));
  }

  @Test
  void theWindowHoldsAtMostItsSizeAndOlderRequestsBecomeStaleNotDuplicated() {
    KvMachine m = new KvMachine(60_000, 10);
    long c = apply(m, 1, Command.register(10)).version();
    int w = KvMachine.WINDOW;
    // A client that never acknowledges anything sends 1 to WINDOW: all are kept.
    for (int seq = 1; seq <= w; seq++) {
      assertEquals(Result.Status.OK, apply(m, 1 + seq, put(c, seq, 0, "k" + seq, "v")).status());
    }
    for (int seq = 1; seq <= w; seq++) {
      assertEquals(
          new Result(Result.Status.OK, 1 + seq),
          apply(m, 1000 + seq, put(c, seq, 0, "k" + seq, "again")));
    }
    // WINDOW + 3 pushes 1 to 3 out; their retries are refused rather than applied a second time.
    long index = 2000;
    assertEquals(Result.Status.OK, apply(m, index++, put(c, w + 3, 0, "far", "v")).status());
    for (int seq = 1; seq <= 3; seq++) {
      assertEquals(Result.Status.STALE, apply(m, index++, put(c, seq, 0, "k" + seq, "!")).status());
      assertEquals("v", value(m, "k" + seq));
    }
    assertEquals(new Result(Result.Status.OK, 5), apply(m, index++, put(c, 4, 0, "k4", "!")));
    // WINDOW + 1, skipped so far, still applies once.
    long skipped = index;
    assertEquals(
        new Result(Result.Status.OK, skipped), apply(m, index++, put(c, w + 1, 0, "s", "1")));
    assertEquals(
        new Result(Result.Status.OK, skipped), apply(m, index++, put(c, w + 1, 0, "s", "2")));
    assertEquals("1", value(m, "s"));
    // A request far beyond the window empties it.
    assertEquals(Result.Status.OK, apply(m, index++, put(c, 10 * w, 0, "far", "v")).status());
    assertEquals(Result.Status.STALE, apply(m, index++, put(c, w + 3, 0, "far", "!")).status());
  }

  @Test
  void requestsWithoutAnAcknowledgementKeepTheOneInFlightRules() {
    KvMachine m = new KvMachine(60_000, 10);
    long c = apply(m, 1, Command.register(10)).version();
    Command first = Command.put(10, c, 1, "k", b("1"), -1);
    assertEquals(0, first.acked());
    assertEquals(new Result(Result.Status.OK, 2), apply(m, 2, first));
    // Request 3 without an acknowledgement means the client has everything up to 2, so request
    // 2, which never applied, is refused as stale and 1 can no longer be retried.
    assertEquals(
        new Result(Result.Status.OK, 3), apply(m, 3, Command.put(10, c, 3, "k", b("3"), -1)));
    assertEquals(Result.Status.STALE, apply(m, 4, Command.put(10, c, 2, "k", b("2"), -1)).status());
    assertEquals(Result.Status.STALE, apply(m, 5, Command.put(10, c, 1, "k", b("1"), -1)).status());
    assertEquals(
        new Result(Result.Status.OK, 3), apply(m, 6, Command.put(10, c, 3, "k", b("x"), -1)));
    assertEquals("3", value(m, "k"));
  }

  @Test
  void theAcknowledgementIsEncodedOnlyWhenItIsNotTheDefault() {
    Command plain = Command.put(7, 3, 4, "k", b("v"), 9);
    assertEquals(3, plain.acked());
    assertArrayEquals(plain.encode(), plain.withAcked(3).encode());
    Command acked = plain.withAcked(1);
    byte[] bytes = acked.encode();
    assertEquals(plain.encode().length + 8, bytes.length);
    assertEquals(1, Command.decode(bytes).acked());
    assertArrayEquals(bytes, Command.decode(bytes).encode());
    Command del = Command.delete(7, 3, 9, "k", -1).withAcked(0);
    assertEquals(0, Command.decode(del.encode()).acked());
    assertEquals(Command.Op.DELETE, Command.decode(del.encode()).op());
    Command ttl = Command.putWithTtl(7, 3, 9, "k", b("v"), -1, 100).withAcked(5);
    assertEquals(5, Command.decode(ttl.encode()).acked());
    assertEquals(100, Command.decode(ttl.encode()).ttlMs());
    assertEquals(0, Command.register(1).acked());
    assertEquals(0, Command.put(1, 0, 0, "k", b("v"), -1).acked());
    // An acknowledgement must be below the request's own number, and only sessions have one.
    assertThrows(IllegalArgumentException.class, () -> plain.withAcked(4));
    assertThrows(IllegalArgumentException.class, () -> plain.withAcked(-1));
    assertThrows(
        IllegalArgumentException.class, () -> Command.put(1, 0, 0, "k", b("v"), -1).withAcked(0));
    ByteWriter tooHigh =
        new ByteWriter().writeByte(3).writeLong(7).writeLong(3).writeLong(4).writeString("k");
    tooHigh.writeLong(-1).writeLong(4);
    assertThrows(CodecException.class, () -> Command.decode(tooHigh.toByteArray()));
    // The default written out is refused, so every command has one encoding.
    ByteWriter redundant =
        new ByteWriter().writeByte(3).writeLong(7).writeLong(3).writeLong(4).writeString("k");
    redundant.writeLong(-1).writeLong(3);
    assertThrows(CodecException.class, () -> Command.decode(redundant.toByteArray()));
    ByteWriter outside =
        new ByteWriter().writeByte(3).writeLong(7).writeLong(0).writeLong(0).writeString("k");
    outside.writeLong(-1).writeLong(0);
    assertThrows(CodecException.class, () -> Command.decode(outside.toByteArray()));
    KvMachine m = new KvMachine(60_000, 10);
    assertEquals(
        new Result(Result.Status.INVALID, 0), Result.decode(m.apply(1, redundant.toByteArray())));
  }

  @Test
  void windowsSurviveASnapshotAndSessionsFromBeforeWindowsStillRestore() {
    KvMachine m = new KvMachine(60_000, 10);
    long a = apply(m, 1, Command.register(10)).version();
    long b = apply(m, 2, Command.register(10)).version();
    long idle = apply(m, 3, Command.register(10)).version();
    apply(m, 4, put(a, 5, 2, "a5", "v"));
    apply(m, 5, put(a, 3, 2, "a3", "v"));
    apply(m, 6, put(a, 40, 2, "a40", "v"));
    apply(m, 7, put(b, 1, 0, "b1", "v"));
    KvMachine copy = new KvMachine(60_000, 10);
    restore(copy, bytes(m));
    assertArrayEquals(bytes(m), bytes(copy));
    assertEquals(3, copy.sessionCount());
    for (KvMachine x : new KvMachine[] {m, copy}) {
      assertEquals(new Result(Result.Status.OK, 5), apply(x, 8, put(a, 3, 2, "a3", "!")));
      assertEquals(new Result(Result.Status.OK, 4), apply(x, 9, put(a, 5, 2, "a5", "!")));
      assertEquals(new Result(Result.Status.OK, 6), apply(x, 10, put(a, 40, 2, "a40", "!")));
      assertEquals(new Result(Result.Status.OK, 7), apply(x, 11, put(b, 1, 0, "b1", "!")));
      assertEquals(Result.Status.STALE, apply(x, 12, put(a, 2, 1, "a2", "!")).status());
      assertEquals(new Result(Result.Status.OK, 13), apply(x, 13, put(a, 4, 2, "a4", "v")));
      assertEquals(new Result(Result.Status.OK, 14), apply(x, 14, put(idle, 1, 0, "i", "v")));
    }
    assertArrayEquals(bytes(m), bytes(copy));

    // A snapshot from before windows: session 7 last applied request 3 with result OK 9, and
    // session 8 registered and never wrote. Both restore, with request 3's result still kept.
    ByteWriter old = new ByteWriter().writeLong(100).writeInt(0).writeInt(2);
    old.writeLong(7).writeLong(3).writeLong(100).writeBoolean(true);
    old.writeByte(0).writeLong(9);
    old.writeLong(8).writeLong(0).writeLong(100).writeBoolean(false);
    KvMachine fromOld = new KvMachine(60_000, 10);
    restore(fromOld, old.toByteArray());
    assertEquals(2, fromOld.sessionCount());
    assertEquals(new Result(Result.Status.OK, 9), apply(fromOld, 20, put(7, 3, 2, "k", "!")));
    assertEquals(Result.Status.STALE, apply(fromOld, 21, put(7, 2, 1, "k", "!")).status());
    assertEquals(new Result(Result.Status.OK, 22), apply(fromOld, 22, put(8, 1, 0, "k", "v")));
    assertEquals(null, fromOld.get("x").orElse(null));

    // Results for an unknown session, outside the window, repeated, or an empty list are refused
    // and leave the machine as it was.
    byte[] before = bytes(fromOld);
    for (long[] bad :
        new long[][] {
          {9, 1, 3}, // no session 9
          {7, 1, 3}, // request 3 is at the floor
          {7, 1, 4 + KvMachine.WINDOW}, // beyond the window
          {7, 2, 4, 4}, // repeated
          {7, 0}, // empty
        }) {
      ByteWriter w = new ByteWriter().writeLong(100).writeInt(0).writeInt(1);
      w.writeLong(7).writeLong(3).writeLong(100).writeBoolean(false).writeInt(0);
      w.writeInt(1).writeLong(bad[0]).writeInt((int) bad[1]);
      for (int i = 2; i < bad.length; i++) {
        w.writeLong(bad[i]).writeByte(0).writeLong(1);
      }
      assertThrows(CodecException.class, () -> restore(fromOld, w.toByteArray()), "" + bad[0]);
    }
    ByteWriter twice = new ByteWriter().writeLong(100).writeInt(0).writeInt(1);
    twice.writeLong(7).writeLong(3).writeLong(100).writeBoolean(false).writeInt(0).writeInt(2);
    twice.writeLong(7).writeInt(1).writeLong(4).writeByte(0).writeLong(1);
    twice.writeLong(7).writeInt(1).writeLong(5).writeByte(0).writeLong(1);
    assertThrows(CodecException.class, () -> restore(fromOld, twice.toByteArray()));
    ByteWriter zero = new ByteWriter().writeLong(100).writeInt(0).writeInt(1);
    zero.writeLong(7).writeLong(0).writeLong(100).writeBoolean(true).writeByte(0).writeLong(1);
    assertThrows(CodecException.class, () -> restore(fromOld, zero.toByteArray()));
    assertArrayEquals(before, bytes(fromOld));
  }

  @Test
  void aRestoredMachineExpiresTheSameSessionsAsTheOneItCameFrom() {
    KvMachine m = new KvMachine(1_000, 100);
    long b = apply(m, 1, Command.register(0)).version();
    apply(m, 2, Command.put(200, b, 1, "k", b("x"), -1));
    // c is used more recently than b and has no stored results.
    long c = apply(m, 3, Command.register(300)).version();
    KvMachine copy = new KvMachine(1_000, 100);
    restore(copy, bytes(m));
    assertArrayEquals(bytes(m), bytes(copy));
    // At 1250 b has been idle for 1050 ms and expires on both; c, idle for 950, is kept.
    Command late = Command.put(1250, b, 2, "k", b("y"), -1);
    assertEquals(new Result(Result.Status.SESSION_EXPIRED, 0), apply(m, 4, late));
    assertEquals(new Result(Result.Status.SESSION_EXPIRED, 0), apply(copy, 4, late));
    assertEquals(1, m.sessionCount());
    assertEquals(1, copy.sessionCount());
    assertEquals(
        new Result(Result.Status.OK, 5), apply(copy, 5, Command.put(1250, c, 1, "k", b("z"), -1)));
  }
}
