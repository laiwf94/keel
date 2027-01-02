package io.github.laiwf94.keel.kv;

import static io.github.laiwf94.keel.replica.MachineSnapshots.bytes;
import static io.github.laiwf94.keel.replica.MachineSnapshots.restore;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.codec.CodecException;
import io.github.laiwf94.keel.raft.Feature;
import io.github.laiwf94.keel.storage.DataFiles;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * A machine with its values in data files behaves exactly as one with them in the heap: the same
 * results, reads, scans and snapshots for the same commands.
 */
class KvMachineDataFilesTest {
  @TempDir Path tmp;

  private final List<DataFiles> opened = new ArrayList<>();

  KvMachine onDisk(String name, DataFiles.Options options) {
    DataFiles d = DataFiles.open(tmp.resolve(name), options, KvMachine.KEY_ORDER);
    opened.add(d);
    return new KvMachine(60_000, 100, new WatchHub(), Feature.LATEST, d);
  }

  static KvMachine inHeap() {
    return new KvMachine(60_000, 100, new WatchHub(), Feature.LATEST);
  }

  static byte[] b(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  static Command randomCommand(Random r, long clock, long[] clients) {
    String key = "k" + r.nextInt(60);
    byte[] value = new byte[r.nextInt(8) == 0 ? 2_000 + r.nextInt(3_000) : r.nextInt(40)];
    r.nextBytes(value);
    long client = r.nextInt(3) == 0 ? clients[r.nextInt(clients.length)] : 0;
    long seq = client == 0 ? 0 : 1 + r.nextInt(200);
    long expected = r.nextInt(5) == 0 ? r.nextInt(50) : Command.ANY_VERSION;
    return switch (r.nextInt(12)) {
      case 0, 1 -> Command.delete(clock, client, seq, key, expected);
      case 2 -> Command.putWithTtl(clock, client, seq, key, value, expected, 1 + r.nextInt(400));
      case 3 -> Command.expire(clock, 1 + r.nextInt(5));
      case 4 -> Command.register(clock);
      case 5 -> {
        String other = "k" + r.nextInt(60);
        List<Command.Compare> cmp =
            r.nextBoolean()
                ? List.of(Command.Compare.version(key, Command.Relation.LESS, r.nextInt(400)))
                : List.of(Command.Compare.value(key, Command.Relation.NOT_EQUAL, value));
        List<Command.Mutation> muts =
            other.equals(key)
                ? List.of(Command.Mutation.put(key, value))
                : List.of(
                    Command.Mutation.putWithTtl(key, value, 1 + r.nextInt(300)),
                    r.nextBoolean()
                        ? Command.Mutation.delete(other)
                        : Command.Mutation.put(other, b("t")));
        yield Command.txn(clock, client, seq, cmp, muts);
      }
      default -> Command.put(clock, client, seq, key, value, expected);
    };
  }

  static void assertSame(KvMachine heap, KvMachine disk) {
    assertEquals(heap.size(), disk.size());
    assertEquals(heap.expiringCount(), disk.expiringCount());
    assertEquals(heap.nextDeadline(), disk.nextDeadline());
    for (int i = 0; i < 60; i++) {
      String k = "k" + i;
      Optional<KvMachine.Value> h = heap.get(k);
      Optional<KvMachine.Value> d = disk.get(k);
      assertEquals(h.isPresent(), d.isPresent(), k);
      if (h.isPresent()) {
        assertArrayEquals(h.get().bytes(), d.get().bytes(), k);
        assertEquals(h.get().version(), d.get().version(), k);
        assertEquals(h.get().expiresAt(), d.get().expiresAt(), k);
      }
    }
    assertScansMatch(heap, disk, KvMachine.Range.all());
    assertScansMatch(heap, disk, KvMachine.Range.prefix("k1"));
    assertScansMatch(heap, disk, KvMachine.Range.between("k2", Optional.of("k5")));
    assertArrayEquals(bytes(heap), bytes(disk));
  }

  static void assertScansMatch(KvMachine heap, KvMachine disk, KvMachine.Range range) {
    for (boolean keysOnly : new boolean[] {false, true}) {
      Optional<String> after = Optional.empty();
      while (true) {
        KvMachine.Page h = heap.scan(range, after, 7, 6_000, keysOnly);
        KvMachine.Page d = disk.scan(range, after, 7, 6_000, keysOnly);
        assertEquals(h.more(), d.more());
        assertEquals(h.entries().size(), d.entries().size());
        for (int i = 0; i < h.entries().size(); i++) {
          KvMachine.Entry he = h.entries().get(i);
          KvMachine.Entry de = d.entries().get(i);
          assertEquals(he.key(), de.key());
          assertEquals(he.value().version(), de.value().version());
          assertArrayEquals(he.value().bytes(), de.value().bytes());
        }
        if (!h.more()) {
          break;
        }
        after = Optional.of(h.entries().get(h.entries().size() - 1).key());
      }
    }
  }

  @Test
  void randomCommandsGiveTheSameResultsStateAndSnapshots() {
    Random r = new Random(42);
    for (int round = 0; round < 20; round++) {
      KvMachine heap = inHeap();
      // Small files, so the values spread over many and files roll as the machine runs.
      KvMachine disk = onDisk("r" + round, new DataFiles.Options(16 << 10, 1 << 10));
      long clock = 1_000;
      long[] clients = {1, 2, 3};
      for (long index = 1; index <= 600; index++) {
        clock += r.nextInt(20);
        Command c = randomCommand(r, clock, clients);
        byte[] bytes = c.encode();
        assertArrayEquals(heap.apply(index, bytes), disk.apply(index, bytes), "index " + index);
        if (index % 97 == 0) {
          assertSame(heap, disk);
        }
        if (index % 211 == 0) {
          // Both restore the heap machine's snapshot, the disk one into new data files.
          byte[] snap = bytes(heap);
          restore(heap, snap);
          restore(disk, snap);
          assertSame(heap, disk);
        }
      }
      assertSame(heap, disk);
      // A snapshot of the disk machine restores into a heap machine as the same state.
      KvMachine copy = inHeap();
      restore(copy, bytes(disk));
      assertSame(copy, disk);
    }
  }

  @Test
  void valuesLiveInTheFilesAndAreReadBackWithTheirVersions() {
    DataFiles.Options small = new DataFiles.Options(4 << 10, 512);
    KvMachine m = onDisk("v", small);
    DataFiles files = opened.get(0);
    byte[] big = new byte[3_000];
    new Random(3).nextBytes(big);
    for (int i = 1; i <= 50; i++) {
      KvMachineTest.apply(m, i, Command.put(1, 0, 0, "k" + i, big, -1));
    }
    assertEquals(50, files.size());
    assertTrue(files.fileCount() > 30, "files: " + files.fileCount());
    assertTrue(files.liveBytes() >= 50L * big.length);
    KvMachine.Value v = m.get("k7").orElseThrow();
    assertArrayEquals(big, v.bytes());
    assertEquals(7, v.version());
    // Deletes leave tombstones and drop the keys from the directory.
    KvMachineTest.apply(m, 51, Command.delete(1, 0, 0, "k7", -1));
    assertEquals(49, files.size());
    assertEquals(Optional.empty(), m.get("k7"));
  }

  @Test
  void aCorruptSnapshotLeavesTheStateAndItsFilesAsTheyWere() {
    KvMachine m = onDisk("c", new DataFiles.Options(4 << 10, 512));
    DataFiles files = opened.get(0);
    for (int i = 1; i <= 20; i++) {
      KvMachineTest.apply(m, i, Command.putWithTtl(1, 0, 0, "k" + i, new byte[500], -1, 60_000));
    }
    byte[] snap = bytes(m);
    int filesBefore = files.fileCount();
    byte[] cut = Arrays.copyOf(snap, snap.length - 5);
    assertThrows(CodecException.class, () -> restore(m, cut));
    assertEquals(20, m.size());
    assertEquals(20, m.expiringCount());
    assertArrayEquals(snap, bytes(m));
    // What the failed restore wrote is gone; one empty file is left to append to.
    assertEquals(filesBefore + 1, files.fileCount());
    KvMachineTest.apply(m, 21, Command.put(1, 0, 0, "after", b("x"), -1));
    assertEquals("x", KvMachineTest.value(m, "after"));
    restore(m, snap);
    assertArrayEquals(snap, bytes(m));
  }

  @Test
  void valuesReadOnTheMachinesThreadStayReadableAfterTheirFilesAreReplaced() {
    KvMachine m = onDisk("t", new DataFiles.Options(4 << 10, 512));
    KvMachineTest.apply(m, 1, Command.put(1, 0, 0, "k", b("before"), -1));
    KvMachine.Value got = m.get("k").orElseThrow();
    KvMachine.Page page = m.scan(KvMachine.Range.all(), Optional.empty(), 10, 1 << 20, false);
    // A restore rewrites every value into new files and deletes the old ones.
    KvMachine other = inHeap();
    KvMachineTest.apply(other, 1, Command.put(1, 0, 0, "k", b("after"), -1));
    restore(m, bytes(other));
    assertEquals("before", new String(got.bytes(), StandardCharsets.UTF_8));
    assertEquals(
        "before", new String(page.entries().get(0).value().bytes(), StandardCharsets.UTF_8));
    assertEquals("after", KvMachineTest.value(m, "k"));
  }

  @org.junit.jupiter.api.AfterEach
  void close() {
    opened.forEach(DataFiles::close);
  }
}
