package io.github.laiwf94.keel.storage;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.kv.KvMachine;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.zip.CRC32C;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DataFilesTest {
  @TempDir Path tmp;

  static byte[] b(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  DataFiles open(long maxFileBytes, int bufferBytes) {
    return DataFiles.open(
        tmp.resolve("values"),
        new DataFiles.Options(maxFileBytes, bufferBytes),
        KvMachine.KEY_ORDER);
  }

  byte[] value(DataFiles d, String key) {
    DataFiles.Slot s = d.get(key);
    return s == null ? null : d.read(key, s);
  }

  /** What a scan of the files in id order finds, the last record of each key winning. */
  record Scanned(Map<String, byte[]> values, Map<String, Long> versions, int tombstones) {}

  static Scanned scan(Path dir) throws IOException {
    Map<String, byte[]> values = new HashMap<>();
    Map<String, Long> versions = new HashMap<>();
    int tombstones = 0;
    CRC32C crc = new CRC32C();
    for (Path p : DataFiles.list(dir)) {
      ByteBuffer f = ByteBuffer.wrap(Files.readAllBytes(p));
      assertEquals(DataFiles.MAGIC, f.getInt());
      assertEquals(DataFiles.VERSION, f.getInt());
      int id = f.getInt();
      assertEquals(DataFiles.fileName(id), p.getFileName().toString());
      crc.reset();
      crc.update(f.array(), 0, 12);
      assertEquals((int) crc.getValue(), f.getInt());
      while (f.hasRemaining()) {
        int length = f.getInt();
        int stored = f.getInt();
        crc.reset();
        crc.update(f.array(), f.position(), length);
        assertEquals((int) crc.getValue(), stored, p + " at " + (f.position() - 8));
        int start = f.position();
        byte flags = f.get();
        long version = f.getLong();
        int keyLength = f.getInt(start + length - 4);
        byte[] value = new byte[length - DataFiles.PAYLOAD_FIXED - keyLength];
        f.get(value);
        byte[] key = new byte[keyLength];
        f.get(key);
        f.getInt();
        String k = new String(key, StandardCharsets.UTF_8);
        if (flags == DataFiles.TOMBSTONE) {
          assertEquals(0, value.length);
          values.remove(k);
          versions.remove(k);
          tombstones++;
        } else {
          assertEquals(0, flags);
          values.put(k, value);
          versions.put(k, version);
        }
      }
    }
    return new Scanned(values, versions, tombstones);
  }

  @Test
  void putReadOverwriteAndRemove() throws IOException {
    try (DataFiles d = open(1 << 20, 4096)) {
      assertNull(d.get("k"));
      DataFiles.Slot s = d.put("k", b("one"), 3, 0);
      assertEquals(3, s.version());
      assertEquals(3, s.valueLength());
      assertEquals(0, s.expiresAt());
      assertEquals(1, s.file());
      assertEquals(DataFiles.HEADER, s.offset());
      assertArrayEquals(b("one"), value(d, "k"));
      d.put("k", b("two!"), 5, 9_000);
      assertEquals(9_000, d.get("k").expiresAt());
      assertEquals(5, d.get("k").version());
      assertArrayEquals(b("two!"), value(d, "k"));
      // The first record is dead now.
      assertEquals(Map.of(1, (long) s.recordLength()), d.deadBytes());
      assertEquals(d.get("k").recordLength(), d.liveBytes());
      assertTrue(d.remove("k"));
      assertFalse(d.remove("k"));
      assertNull(d.get("k"));
      assertEquals(0, d.size());
      assertEquals(0, d.liveBytes());
      assertEquals(d.diskBytes() - DataFiles.HEADER, d.deadBytes().get(1));
      d.put("other", new byte[0], 7, 0);
      assertArrayEquals(new byte[0], value(d, "other"));
      d.flushBuffer();
      Scanned sc = scan(d.directory());
      assertEquals(Map.of("other", 7L), sc.versions());
      assertEquals(1, sc.tombstones());
    }
  }

  @Test
  void keysAreInUtf8OrderAndReadableFromAnyKey() {
    try (DataFiles d = open(1 << 20, 4096)) {
      for (String k : List.of("b", "\uFFFD", "a", "\uD83D\uDE00", "c")) {
        d.put(k, b(k), 1, 0);
      }
      assertEquals(
          List.of("a", "b", "c", "\uFFFD", "\uD83D\uDE00"), new ArrayList<>(d.keys().keySet()));
      assertEquals(
          List.of("c", "\uFFFD"),
          new ArrayList<>(d.keys().subMap("b", false, "\uD83D\uDE00", false).keySet()));
      assertThrows(UnsupportedOperationException.class, () -> d.keys().remove("a"));
    }
  }

  @Test
  void rollsToANewFileAndGivesALargeRecordAFileOfItsOwn() throws IOException {
    try (DataFiles d = open(200, 64)) {
      // Each record is 8 + 13 + 1 + 40 = 62 bytes: two fit after the 16-byte header, three do not.
      d.put("a", new byte[40], 1, 0);
      d.put("b", new byte[40], 2, 0);
      d.put("c", new byte[40], 3, 0);
      assertEquals(1, d.get("a").file());
      assertEquals(1, d.get("b").file());
      assertEquals(2, d.get("c").file());
      // Larger than the buffer and than a file.
      byte[] big = new byte[1000];
      new Random(1).nextBytes(big);
      d.put("big", big, 4, 0);
      d.put("d", b("after"), 5, 0);
      assertEquals(3, d.get("big").file());
      assertEquals(DataFiles.HEADER, d.get("big").offset());
      assertEquals(4, d.get("d").file());
      assertArrayEquals(big, value(d, "big"));
      assertArrayEquals(b("after"), value(d, "d"));
      assertArrayEquals(new byte[40], value(d, "a"));
      assertEquals(4, d.fileCount());
      d.flushBuffer();
      long onDisk = 0;
      for (Path p : DataFiles.list(d.directory())) {
        onDisk += Files.size(p);
      }
      assertEquals(onDisk, d.diskBytes());
      Scanned sc = scan(d.directory());
      assertArrayEquals(big, sc.values().get("big"));
      assertEquals(5, sc.values().size());
    }
  }

  @Test
  void readsRecordsStillInTheBufferAndAfterItIsWritten() {
    try (DataFiles d = open(1 << 20, 256)) {
      Random r = new Random(7);
      Map<String, byte[]> model = new TreeMap<>();
      for (int i = 0; i < 2_000; i++) {
        String k = "k" + r.nextInt(300);
        int op = r.nextInt(10);
        if (op == 0) {
          assertEquals(model.remove(k) != null, d.remove(k));
        } else {
          byte[] v = new byte[r.nextInt(r.nextInt(10) == 0 ? 600 : 60)];
          r.nextBytes(v);
          d.put(k, v, i + 1, 0);
          model.put(k, v);
        }
        String probe = "k" + r.nextInt(300);
        byte[] want = model.get(probe);
        byte[] got = value(d, probe);
        if (want == null) {
          assertNull(got);
        } else {
          assertArrayEquals(want, got);
        }
      }
      assertEquals(model.size(), d.size());
      for (Map.Entry<String, byte[]> e : model.entrySet()) {
        assertArrayEquals(e.getValue(), value(d, e.getKey()));
      }
    }
  }

  @Test
  void aScanOfTheFilesFindsWhatTheKeyDirectoryHolds() throws IOException {
    try (DataFiles d = open(4096, 512)) {
      Random r = new Random(11);
      for (int i = 1; i <= 3_000; i++) {
        String k = "key-" + r.nextInt(500);
        if (r.nextInt(6) == 0) {
          d.remove(k);
        } else {
          byte[] v = new byte[r.nextInt(100)];
          r.nextBytes(v);
          d.put(k, v, i, 0);
        }
      }
      d.flushBuffer();
      assertTrue(d.fileCount() > 10);
      Scanned sc = scan(d.directory());
      assertEquals(d.size(), sc.values().size());
      for (Map.Entry<String, DataFiles.Slot> e : d.keys().entrySet()) {
        assertArrayEquals(d.read(e.getKey(), e.getValue()), sc.values().get(e.getKey()));
        assertEquals(e.getValue().version(), sc.versions().get(e.getKey()));
      }
      long dead = d.deadBytes().values().stream().mapToLong(Long::longValue).sum();
      assertEquals(d.diskBytes(), d.liveBytes() + dead + (long) DataFiles.HEADER * d.fileCount());
    }
  }

  @Test
  void aFlippedByteOrAWrongSlotIsCaughtOnRead() throws IOException {
    try (DataFiles d = open(1 << 20, 4096)) {
      DataFiles.Slot a = d.put("a", b("alpha"), 1, 0);
      DataFiles.Slot b = d.put("b", b("bravo"), 2, 0);
      d.flushBuffer();
      // A slot read under another key.
      assertThrows(StorageException.class, () -> d.read("b", a));
      // Every byte of b's record, flipped in turn.
      Path file = d.directory().resolve(DataFiles.fileName(1));
      for (int i = 0; i < b.recordLength(); i++) {
        long at = b.offset() + i;
        flip(file, at);
        assertThrows(StorageException.class, () -> d.read("b", b), "byte " + i);
        flip(file, at);
      }
      assertArrayEquals(b("bravo"), d.read("b", b));
      assertArrayEquals(b("alpha"), d.read("a", a));
      // A file cut short.
      try (FileChannel ch = FileChannel.open(file, StandardOpenOption.WRITE)) {
        ch.truncate(b.offset() + 3);
      }
      assertThrows(StorageException.class, () -> d.read("b", b));
    }
  }

  static void flip(Path file, long at) throws IOException {
    try (FileChannel ch =
        FileChannel.open(file, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
      ByteBuffer one = ByteBuffer.allocate(1);
      ch.read(one, at);
      one.put(0, (byte) (one.get(0) ^ 0x5A)).rewind();
      ch.write(one, at);
    }
  }

  @Test
  void openDeletesTheFilesOfAnEarlierRun() throws IOException {
    Path dir = tmp.resolve("values");
    try (DataFiles d = open(300, 64)) {
      for (int i = 0; i < 20; i++) {
        d.put("k" + i, new byte[50], i + 1, 0);
      }
      assertTrue(DataFiles.list(dir).size() > 3);
    }
    Files.writeString(dir.resolve("unrelated.txt"), "kept");
    try (DataFiles d = open(300, 64)) {
      assertEquals(0, d.size());
      assertEquals(List.of(dir.resolve(DataFiles.fileName(1))), DataFiles.list(dir));
      assertEquals(DataFiles.HEADER, d.diskBytes());
      assertTrue(Files.exists(dir.resolve("unrelated.txt")));
    }
  }

  @Test
  void aCommittedRebuildReplacesEveryKeyAndDeletesTheOldFiles() throws IOException {
    try (DataFiles d = open(300, 64)) {
      for (int i = 0; i < 20; i++) {
        d.put("old" + i, new byte[50], i + 1, 0);
      }
      int oldFiles = d.fileCount();
      DataFiles.Rebuild r = d.rebuild();
      assertThrows(IllegalStateException.class, () -> d.put("x", b("x"), 1, 0));
      assertThrows(IllegalStateException.class, () -> d.remove("old1"));
      assertThrows(IllegalStateException.class, d::rebuild);
      r.put("new", b("first"), 30);
      r.put("new", b("second"), 31);
      r.put("ttl", b("t"), 32);
      r.expire("ttl", 5_000);
      assertThrows(IllegalArgumentException.class, () -> r.expire("missing", 1));
      assertEquals(2, r.size());
      assertEquals(31, r.get("new").version());
      // The old keys are still there and readable until the commit.
      assertEquals(20, d.size());
      assertArrayEquals(new byte[50], value(d, "old3"));
      r.commit();
      r.abort();
      assertThrows(IllegalStateException.class, () -> r.put("late", b("x"), 1));
      assertEquals(2, d.size());
      assertNull(d.get("old3"));
      assertArrayEquals(b("second"), value(d, "new"));
      assertEquals(5_000, d.get("ttl").expiresAt());
      assertEquals(32, d.get("ttl").version());
      for (Path p : DataFiles.list(d.directory())) {
        int id = Integer.parseInt(p.getFileName().toString().substring(0, 8));
        assertTrue(id > oldFiles, p.toString());
      }
      d.put("after", b("a"), 40, 0);
      assertArrayEquals(b("a"), value(d, "after"));
      d.flushBuffer();
      assertEquals(Map.of("new", 31L, "ttl", 32L, "after", 40L), scan(d.directory()).versions());
    }
  }

  @Test
  void anAbortedRebuildLeavesTheKeysAsTheyWere() throws IOException {
    try (DataFiles d = open(300, 64)) {
      for (int i = 0; i < 10; i++) {
        d.put("k" + i, b("v" + i), i + 1, 0);
      }
      List<Path> before = DataFiles.list(d.directory());
      long disk = d.diskBytes();
      DataFiles.Rebuild r = d.rebuild();
      for (int i = 0; i < 30; i++) {
        r.put("n" + i, new byte[60], 100 + i);
      }
      r.abort();
      assertEquals(10, d.size());
      for (int i = 0; i < 10; i++) {
        assertArrayEquals(b("v" + i), value(d, "k" + i));
      }
      List<Path> after = DataFiles.list(d.directory());
      assertTrue(after.containsAll(before));
      assertEquals(before.size() + 1, after.size(), "one new, empty file to append to");
      assertEquals(disk + DataFiles.HEADER, d.diskBytes());
      d.put("k0", b("again"), 50, 0);
      assertArrayEquals(b("again"), value(d, "k0"));
    }
  }

  @Test
  void countsAreReadableAndCloseIsFinal() {
    DataFiles d = open(1 << 20, 4096);
    d.put("a", b("1"), 1, 0);
    assertEquals(1, d.size());
    assertEquals(1, d.fileCount());
    assertTrue(d.liveBytes() > 0);
    d.close();
    d.close();
    d.flushBuffer();
    assertThrows(IllegalStateException.class, () -> d.put("b", b("2"), 2, 0));
  }

  @Test
  void optionsAreChecked() {
    assertThrows(IllegalArgumentException.class, () -> new DataFiles.Options(10, 4096));
    assertThrows(IllegalArgumentException.class, () -> new DataFiles.Options(1L << 41, 4096));
    assertThrows(IllegalArgumentException.class, () -> new DataFiles.Options(1 << 20, 8));
  }

  @Test
  void aDirectoryThatCannotBeCreatedIsAStorageError() throws IOException {
    Path file = tmp.resolve("file");
    Files.writeString(file, "x");
    assertThrows(
        StorageException.class,
        () ->
            DataFiles.open(
                file.resolve("values"), DataFiles.Options.DEFAULTS, KvMachine.KEY_ORDER));
  }
}
