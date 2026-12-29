package io.github.laiwf94.keel.storage;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.codec.ByteWriter;
import io.github.laiwf94.keel.net.Golden;
import io.github.laiwf94.keel.raft.Codec;
import io.github.laiwf94.keel.raft.Configuration;
import io.github.laiwf94.keel.raft.Entry;
import io.github.laiwf94.keel.raft.EntryType;
import io.github.laiwf94.keel.raft.HardState;
import io.github.laiwf94.keel.raft.Member;
import io.github.laiwf94.keel.raft.Snapshot;
import io.github.laiwf94.keel.raft.SnapshotMeta;
import io.github.laiwf94.keel.raft.Storage;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The bytes of every file in a data directory, in every format version, pinned by golden files
 * under src/test/resources/golden/disk, and the path from each older version to the current one. A
 * directory written in version 0 must open with the same contents and, once opened, hold exactly
 * the bytes a directory written by this release holds.
 */
class DiskFormatTest {
  @TempDir Path tmp;

  static final Configuration CONFIG =
      Configuration.ofVoters(
          List.of(
              new Member("a", "a:7001", "a:8001", true),
              new Member("b", "b:7001", "b:8001", true),
              new Member("c", "c:7001", "c:8001", true)));
  static final HardState HARD_STATE = new HardState(5, "b");
  static final String CLUSTER = "c-golden";
  static final List<Entry> ENTRIES = entries();
  static final SnapshotMeta SNAPSHOT_META = new SnapshotMeta(3, 2, CONFIG);
  static final byte[] SNAPSHOT_DATA = snapshotData();
  static final Path SEGMENT = Path.of("wal", "00000000000000000001.seg");

  private static List<Entry> entries() {
    List<Entry> out = new ArrayList<>();
    out.add(new Entry(1, 1, EntryType.NOOP, new byte[0]));
    out.add(new Entry(2, 1, EntryType.CONFIG, CONFIG.encode()));
    for (long i = 3; i <= 6; i++) {
      out.add(
          new Entry(
              i, 2, EntryType.COMMAND, ("put k" + i + " v" + i).getBytes(StandardCharsets.UTF_8)));
    }
    return out;
  }

  private static byte[] snapshotData() {
    byte[] b = new byte[300];
    for (int i = 0; i < b.length; i++) {
      b[i] = (byte) (i * 7);
    }
    return b;
  }

  /** Writes the reference directory with this release: the log, a bound state and a snapshot. */
  private static void writeCurrent(Path dir) {
    try (FileStorage s = new FileStorage(dir)) {
      s.load();
      s.append(ENTRIES);
      s.saveHardState(HARD_STATE);
      s.sync();
      s.bindCluster(CLUSTER);
      s.saveSnapshot(new Snapshot(SNAPSHOT_META, SNAPSHOT_DATA), ENTRIES.subList(3, 6));
    }
  }

  /** The files of version 0, made as the releases before versioned files wrote them. */
  static byte[] stateV0(HardState hs, String cluster) {
    ByteWriter w = new ByteWriter().writeLong(hs.term()).writeString(hs.votedFor());
    if (cluster != null) {
      w.writeString(cluster);
    }
    return SegmentedLog.record(w.toByteArray());
  }

  static byte[] logV0() {
    ByteWriter w = new ByteWriter();
    for (Entry e : ENTRIES) {
      w.writeRaw(SegmentedLog.entryRecord(e));
    }
    return w.toByteArray();
  }

  static byte[] snapshotV0() {
    ByteWriter w = new ByteWriter();
    Codec.writeLegacySnapshot(w, new Snapshot(SNAPSHOT_META, SNAPSHOT_DATA));
    return SegmentedLog.record(w.toByteArray());
  }

  private static void assertReference(FileStorage s) {
    Storage.State st = s.load();
    assertEquals(HARD_STATE, st.hardState());
    assertEquals(Optional.of(CLUSTER), s.clusterId());
    Snapshot snap = st.snapshot().orElseThrow();
    assertEquals(SNAPSHOT_META, snap.meta());
    assertArrayEquals(SNAPSHOT_DATA, snap.data().toByteArray());
    assertEquals(ENTRIES.subList(3, 6), st.entries());
  }

  private static List<String> files(Path dir) throws IOException {
    try (Stream<Path> s = Files.list(dir)) {
      return s.map(p -> p.getFileName().toString()).sorted().toList();
    }
  }

  @Test
  void theCurrentFormatsArePinned() throws IOException {
    Path dir = tmp.resolve("n");
    writeCurrent(dir);
    assertEquals(List.of("lock", "snapshot", "state", "wal"), files(dir));
    assertEquals(List.of(SEGMENT.getFileName().toString()), files(dir.resolve("wal")));
    byte[] state = Files.readAllBytes(dir.resolve("state"));
    assertEquals(DiskFormat.STATE_MAGIC, ByteBuffer.wrap(state).getInt(0));
    assertEquals(DiskFormat.STATE_VERSION, ByteBuffer.wrap(state).getInt(4));
    Golden.check("disk/state-v1.hex", state);
    Golden.check("disk/segment-v1.hex", Files.readAllBytes(dir.resolve(SEGMENT)));
    Golden.check("disk/snapshot-v1.hex", Files.readAllBytes(dir.resolve("snapshot")));
    try (FileStorage s = new FileStorage(dir)) {
      assertReference(s);
    }
  }

  @Test
  void theGoldenFilesOfTheCurrentFormatsOpen() throws IOException {
    Path dir = tmp.resolve("n");
    Files.createDirectories(dir.resolve("wal"));
    Files.write(dir.resolve("state"), Golden.read("disk/state-v1.hex"));
    Files.write(dir.resolve(SEGMENT), Golden.read("disk/segment-v1.hex"));
    Files.write(dir.resolve("snapshot"), Golden.read("disk/snapshot-v1.hex"));
    try (FileStorage s = new FileStorage(dir)) {
      assertReference(s);
      // Nothing was rewritten: the files of the current version are only read.
      assertEquals(0, s.fsyncs());
    }
  }

  @Test
  void aVersionZeroDirectoryIsUpgradedOnOpenToTheBytesThisReleaseWrites() throws IOException {
    Golden.check("disk/state-v0.hex", stateV0(HARD_STATE, CLUSTER));
    Golden.check("disk/log-v0.hex", logV0());
    Golden.check("disk/snapshot-v0.hex", snapshotV0());
    Path old = tmp.resolve("old");
    Files.createDirectories(old);
    Files.write(old.resolve("state"), Golden.read("disk/state-v0.hex"));
    Files.write(old.resolve("log"), Golden.read("disk/log-v0.hex"));
    Files.write(old.resolve("snapshot"), Golden.read("disk/snapshot-v0.hex"));
    try (FileStorage s = new FileStorage(old)) {
      assertReference(s);
    }
    assertEquals(List.of("lock", "snapshot", "state", "wal"), files(old));
    Path fresh = tmp.resolve("fresh");
    writeCurrent(fresh);
    for (Path f : List.of(Path.of("state"), SEGMENT, Path.of("snapshot"))) {
      assertArrayEquals(
          Files.readAllBytes(fresh.resolve(f)), Files.readAllBytes(old.resolve(f)), f.toString());
    }
    Golden.check("disk/state-v1.hex", Files.readAllBytes(old.resolve("state")));
    Golden.check("disk/segment-v1.hex", Files.readAllBytes(old.resolve(SEGMENT)));
    Golden.check("disk/snapshot-v1.hex", Files.readAllBytes(old.resolve("snapshot")));
    // A second open finds nothing left to upgrade.
    try (FileStorage s = new FileStorage(old)) {
      assertReference(s);
      assertEquals(0, s.fsyncs());
    }
  }

  @Test
  void anUnboundVersionZeroStateFileIsUpgradedAndStaysUnbound() throws IOException {
    Golden.check("disk/state-v0-unbound.hex", stateV0(new HardState(7, "a"), null));
    Path dir = tmp.resolve("n");
    Files.createDirectories(dir);
    Files.write(dir.resolve("state"), Golden.read("disk/state-v0-unbound.hex"));
    try (FileStorage s = new FileStorage(dir)) {
      assertEquals(new HardState(7, "a"), s.load().hardState());
      assertEquals(Optional.empty(), s.clusterId());
      // The state file and the directory for the upgrade, and the new log directory.
      assertEquals(3, s.fsyncs());
    }
    byte[] state = Files.readAllBytes(dir.resolve("state"));
    assertEquals(DiskFormat.STATE_MAGIC, ByteBuffer.wrap(state).getInt(0));
    assertEquals(DiskFormat.STATE_VERSION, ByteBuffer.wrap(state).getInt(4));
    try (FileStorage s = new FileStorage(dir)) {
      assertEquals(new HardState(7, "a"), s.load().hardState());
      assertEquals(Optional.empty(), s.clusterId());
      s.bindCluster(CLUSTER);
    }
    try (FileStorage s = new FileStorage(dir)) {
      assertEquals(Optional.of(CLUSTER), s.clusterId());
    }
  }

  /** A golden file with its version field set; a segment's header CRC is made to match. */
  private static byte[] withVersion(String golden, int version) {
    ByteBuffer b = ByteBuffer.wrap(Golden.read(golden));
    b.putInt(4, version);
    if (golden.contains("segment")) {
      b.putInt(16, SegmentedLog.crc32c(b.array(), 0, 16));
    }
    return b.array();
  }

  @Test
  void aFileInANewerVersionStopsTheNodeAndIsLeftAsItWas() throws IOException {
    List<String> names = List.of("state", SEGMENT.toString(), "snapshot");
    List<String> goldens =
        List.of("disk/state-v1.hex", "disk/segment-v1.hex", "disk/snapshot-v1.hex");
    List<String> kinds = List.of("state", "log segment", "snapshot");
    for (int i = 0; i < names.size(); i++) {
      for (int version : new int[] {2, 0x7FFF_FFFF, 0, -1}) {
        Path dir = tmp.resolve("v" + i + "-" + version);
        Files.createDirectories(dir.resolve("wal"));
        for (int j = 0; j < names.size(); j++) {
          Files.write(dir.resolve(names.get(j)), Golden.read(goldens.get(j)));
        }
        byte[] changed = withVersion(goldens.get(i), version);
        Files.write(dir.resolve(names.get(i)), changed);
        StorageException e = assertThrows(StorageException.class, () -> new FileStorage(dir));
        String m = e.getMessage();
        assertTrue(m.contains(kinds.get(i) + " format version " + version), m);
        if (version > 1) {
          assertTrue(m.contains("a newer keel wrote; this release reads versions up to 1"), m);
        } else {
          assertTrue(m.contains("invalid"), m);
        }
        for (int j = 0; j < names.size(); j++) {
          byte[] expect = j == i ? changed : Golden.read(goldens.get(j));
          assertArrayEquals(expect, Files.readAllBytes(dir.resolve(names.get(j))), names.get(j));
        }
        assertFalse(Files.exists(dir.resolve("state.tmp")));
        // The lock is released: the release that wrote the file can open the directory.
        Files.write(dir.resolve(names.get(i)), Golden.read(goldens.get(i)));
        try (FileStorage s = new FileStorage(dir)) {
          assertReference(s);
        }
      }
    }
  }

  @Test
  void aStateFileCutInsideItsHeadIsCorrupt() throws IOException {
    byte[] state = Golden.read("disk/state-v1.hex");
    for (int len : new int[] {4, 7, 8, 15, state.length - 1}) {
      Path dir = tmp.resolve("cut" + len);
      Files.createDirectories(dir);
      Files.write(dir.resolve("state"), java.util.Arrays.copyOf(state, len));
      StorageException e = assertThrows(StorageException.class, () -> new FileStorage(dir));
      assertTrue(e.getMessage().contains("truncated"), e.getMessage());
    }
  }
}
