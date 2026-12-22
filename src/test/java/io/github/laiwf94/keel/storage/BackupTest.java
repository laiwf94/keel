package io.github.laiwf94.keel.storage;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.codec.CodecException;
import io.github.laiwf94.keel.raft.Configuration;
import io.github.laiwf94.keel.raft.Entry;
import io.github.laiwf94.keel.raft.EntryType;
import io.github.laiwf94.keel.raft.Member;
import io.github.laiwf94.keel.raft.SnapshotData;
import io.github.laiwf94.keel.raft.SnapshotMeta;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class BackupTest {
  static final Configuration THREE =
      Configuration.ofVoters(
          List.of(
              new Member("n1", "127.0.0.1:7001", "127.0.0.1:8081", true),
              new Member("n2", "127.0.0.1:7002", "127.0.0.1:8082", true),
              new Member("n3", "127.0.0.1:7003", "127.0.0.1:8083", true)));

  static final Configuration FOUR =
      THREE.withLearner(new Member("n4", "127.0.0.1:7004", "127.0.0.1:8084", false));

  static Entry command(long index, long term, String data) {
    return new Entry(index, term, EntryType.COMMAND, data.getBytes(StandardCharsets.UTF_8));
  }

  /** A snapshot at 10 in term 2 and entries 11 to 15, with a configuration change at 13. */
  static Backup.Point point() {
    byte[] state = new byte[3000];
    new Random(7).nextBytes(state);
    List<Entry> entries =
        List.of(
            command(11, 2, "a"),
            command(12, 3, "bb"),
            new Entry(13, 3, EntryType.CONFIG, FOUR.encode()),
            new Entry(14, 3, EntryType.NOOP, new byte[0]),
            command(15, 4, "c".repeat(300)));
    return new Backup.Point(
        new SnapshotMeta(10, 2, THREE), Optional.of(SnapshotData.of(state)), entries);
  }

  static byte[] write(Backup.Point p, Backup.Manifest m) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    Backup.write(out, p, m);
    return out.toByteArray();
  }

  static byte[] write(Backup.Point p) throws IOException {
    return write(p, p.manifest("cid", "n1", 1_700_000_000_000L));
  }

  /** What a visitor saw. */
  static final class Seen implements Backup.Visitor {
    Backup.Manifest manifest;
    SnapshotMeta meta;
    byte[] state;
    final List<Entry> entries = new ArrayList<>();

    @Override
    public void manifest(Backup.Manifest m) {
      manifest = m;
    }

    @Override
    public void snapshot(SnapshotMeta m, InputStream data) throws IOException {
      meta = m;
      state = data.readAllBytes();
    }

    @Override
    public void entry(Entry e) {
      entries.add(e);
    }
  }

  @Test
  void roundTripsTheSnapshotEntriesAndManifest() throws Exception {
    Backup.Point p = point();
    Backup.Manifest m = p.manifest("cid", "n1", 1_700_000_000_000L);
    assertEquals(15, m.index());
    assertEquals(4, m.term());
    assertEquals(FOUR, m.config());
    assertEquals(3000, m.snapshotBytes());
    assertEquals(5, m.entries());

    ByteArrayOutputStream out = new ByteArrayOutputStream();
    String sha = Backup.write(out, p, m);
    byte[] b = out.toByteArray();
    assertEquals(Backup.size(p, m), b.length);
    // The trailer is the magic and the SHA-256 of every byte before it.
    byte[] digest = MessageDigest.getInstance("SHA-256").digest(Arrays.copyOf(b, b.length - 36));
    assertEquals(HexFormat.of().formatHex(digest), sha);
    assertArrayEquals(digest, Arrays.copyOfRange(b, b.length - 32, b.length));

    Seen seen = new Seen();
    Backup.Verified v = Backup.read(new ByteArrayInputStream(b), seen);
    assertEquals(m, v.manifest());
    assertEquals(sha, v.sha256());
    assertEquals(m, seen.manifest);
    assertEquals(p.snapshot(), seen.meta);
    assertArrayEquals(p.data().orElseThrow().toByteArray(), seen.state);
    assertEquals(p.entries(), seen.entries);
    // The manifest is readable JSON right after the head, for people and tools.
    String head = new String(b, 12, 400, StandardCharsets.UTF_8);
    assertTrue(head.startsWith("{\"format\":1,\"cluster_id\":\"cid\",\"node\":\"n1\""), head);
  }

  @Test
  void aBackupWithoutASnapshotHoldsTheWholeLog() throws Exception {
    Backup.Point p =
        new Backup.Point(
            new SnapshotMeta(0, 0, THREE),
            Optional.empty(),
            List.of(new Entry(1, 1, EntryType.NOOP, new byte[0]), command(2, 1, "x")));
    byte[] b = write(p);
    Seen seen = new Seen();
    Backup.Verified v = Backup.read(new ByteArrayInputStream(b), seen);
    assertEquals(2, v.manifest().index());
    assertEquals(0, v.manifest().snapshotIndex());
    assertEquals(null, seen.meta, "no snapshot is handed over");
    assertEquals(p.entries(), seen.entries);

    Backup.Point empty =
        new Backup.Point(new SnapshotMeta(0, 0, THREE), Optional.empty(), List.of());
    assertEquals(0, Backup.verify(new ByteArrayInputStream(write(empty))).manifest().index());
    Backup.Point onlySnapshot =
        new Backup.Point(
            new SnapshotMeta(5, 2, THREE), Optional.of(SnapshotData.of(new byte[] {1})), List.of());
    Backup.Manifest m = Backup.verify(new ByteArrayInputStream(write(onlySnapshot))).manifest();
    assertEquals(5, m.index());
    assertEquals(2, m.term());
  }

  @Test
  void aVisitorMayLeaveSnapshotBytesUnread() throws Exception {
    List<Entry> got = new ArrayList<>();
    Backup.read(
        new ByteArrayInputStream(write(point())),
        new Backup.Visitor() {
          @Override
          public void snapshot(SnapshotMeta meta, InputStream data) throws IOException {
            assertEquals(7, data.read(new byte[7]));
          }

          @Override
          public void entry(Entry e) {
            got.add(e);
          }
        });
    assertEquals(point().entries(), got);
  }

  @Test
  void everyCutIsRefused() throws Exception {
    byte[] b = write(point());
    for (int len = 0; len < b.length; len++) {
      byte[] cut = Arrays.copyOf(b, len);
      assertThrows(
          CodecException.class,
          () -> Backup.verify(new ByteArrayInputStream(cut)),
          "cut at " + len + " of " + b.length);
    }
  }

  @Test
  void everyChangedByteIsRefused() throws Exception {
    byte[] b = write(point());
    for (int i = 0; i < b.length; i++) {
      for (int bit : new int[] {0, 7}) {
        byte[] bad = b.clone();
        bad[i] ^= (byte) (1 << bit);
        // Some flips break the framing so badly that a length asks for more than there is; every
        // one must be refused, never accepted or answered with another kind of failure.
        assertThrows(
            CodecException.class,
            () -> Backup.verify(new ByteArrayInputStream(bad)),
            "bit " + bit + " of byte " + i + " of " + b.length);
      }
    }
  }

  @Test
  void bytesAfterTheTrailerAreRefused() throws Exception {
    byte[] b = write(point());
    byte[] longer = Arrays.copyOf(b, b.length + 1);
    CodecException e =
        assertThrows(CodecException.class, () -> Backup.verify(new ByteArrayInputStream(longer)));
    assertTrue(e.getMessage().contains("follow the backup trailer"), e.getMessage());
  }

  @Test
  void aManifestThatDisagreesWithTheSectionsIsRefused() throws Exception {
    Backup.Point p = point();
    Backup.Manifest real = p.manifest("cid", "n1", 1L);
    List<Backup.Manifest> wrong =
        List.of(
            // Members other than the log's last configuration.
            new Backup.Manifest("cid", "n1", 1L, 15, 4, 10, 2, 3000, 5, THREE),
            // A last term other than the last entry's.
            new Backup.Manifest("cid", "n1", 1L, 15, 5, 10, 2, 3000, 5, FOUR),
            // A snapshot term other than the snapshot's.
            new Backup.Manifest("cid", "n1", 1L, 15, 4, 10, 1, 3000, 5, FOUR),
            // One entry more than there are.
            new Backup.Manifest("cid", "n1", 1L, 16, 4, 10, 2, 3000, 6, FOUR));
    for (Backup.Manifest m : wrong) {
      assertTrue(!m.equals(real));
      byte[] b = write(p, m);
      assertThrows(
          CodecException.class, () -> Backup.verify(new ByteArrayInputStream(b)), m.toString());
    }
    // A manifest whose snapshot size is not the snapshot's is caught while writing.
    Backup.Manifest size = new Backup.Manifest("cid", "n1", 1L, 15, 4, 10, 2, 2999, 5, FOUR);
    assertThrows(IOException.class, () -> write(p, size));
  }

  @Test
  void otherFilesAndFormatsAreRefused() throws Exception {
    byte[] b = write(point());
    byte[] magic = b.clone();
    magic[0] = 'X';
    assertTrue(
        assertThrows(CodecException.class, () -> Backup.verify(new ByteArrayInputStream(magic)))
            .getMessage()
            .contains("not a keel backup"));
    byte[] version = b.clone();
    version[7] = 2;
    assertTrue(
        assertThrows(CodecException.class, () -> Backup.verify(new ByteArrayInputStream(version)))
            .getMessage()
            .contains("format 2"));
  }

  @Test
  void pointsMustBeAContiguousLog() {
    SnapshotMeta at10 = new SnapshotMeta(10, 2, THREE);
    Optional<SnapshotData> data = Optional.of(SnapshotData.of(new byte[1]));
    assertThrows(
        IllegalArgumentException.class,
        () -> new Backup.Point(at10, data, List.of(command(12, 2, "gap"))));
    assertThrows(
        IllegalArgumentException.class,
        () -> new Backup.Point(at10, data, List.of(command(11, 1, "older term"))));
    assertThrows(
        IllegalArgumentException.class,
        () -> new Backup.Point(at10, Optional.empty(), List.of()),
        "a snapshot at 10 has bytes");
    assertThrows(
        IllegalArgumentException.class,
        () -> new Backup.Point(new SnapshotMeta(0, 0, THREE), data, List.of()),
        "no snapshot, no bytes");
  }

  /**
   * Snapshot bytes are streamed from where they are kept to the output and from the input to the
   * visitor, never held whole: a 64 MiB snapshot generated on the fly goes through a file and back
   * with the visitor checking every byte.
   */
  @Test
  void largeSnapshotsAreStreamed(@TempDir Path dir) throws Exception {
    long size = 64L << 20;
    SnapshotData generated =
        new SnapshotData() {
          @Override
          public long size() {
            return size;
          }

          @Override
          public byte[] read(long offset, int length) {
            throw new UnsupportedOperationException("streamed only");
          }

          @Override
          public InputStream open() {
            return new InputStream() {
              long at;

              @Override
              public int read() {
                return at < size ? pattern(at++) : -1;
              }

              @Override
              public int read(byte[] b, int off, int len) {
                if (at == size) {
                  return -1;
                }
                int n = (int) Math.min(len, size - at);
                for (int i = 0; i < n; i++) {
                  b[off + i] = (byte) pattern(at++);
                }
                return n;
              }
            };
          }
        };
    Backup.Point p =
        new Backup.Point(
            new SnapshotMeta(1_000_000, 9, THREE),
            Optional.of(generated),
            List.of(command(1_000_001, 9, "after")));
    Backup.Manifest m = p.manifest("", "n2", 5L);
    Path file = dir.resolve("big.backup");
    try (OutputStream out = Files.newOutputStream(file)) {
      Backup.write(out, p, m);
    }
    assertEquals(Backup.size(p, m), Files.size(file));
    long[] checked = {0};
    try (InputStream in = Files.newInputStream(file)) {
      Backup.read(
          in,
          new Backup.Visitor() {
            @Override
            public void snapshot(SnapshotMeta meta, InputStream data) throws IOException {
              byte[] buf = new byte[1 << 16];
              for (int n; (n = data.read(buf)) > 0; ) {
                for (int i = 0; i < n; i++) {
                  if (buf[i] != (byte) pattern(checked[0])) {
                    throw new AssertionError("byte " + checked[0]);
                  }
                  checked[0]++;
                }
              }
            }
          });
    }
    assertEquals(size, checked[0]);
  }

  static int pattern(long at) {
    return (int) ((at * 31 + (at >>> 13)) & 0xff);
  }
}
