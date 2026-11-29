package io.github.laiwf94.keel.storage;

import static io.github.laiwf94.keel.storage.FileStorageTest.CONFIG;
import static io.github.laiwf94.keel.storage.FileStorageTest.SMALL;
import static io.github.laiwf94.keel.storage.FileStorageTest.copyTree;
import static io.github.laiwf94.keel.storage.FileStorageTest.entries;
import static io.github.laiwf94.keel.storage.FileStorageTest.reopen;
import static io.github.laiwf94.keel.storage.FileStorageTest.segments;
import static io.github.laiwf94.keel.storage.FileStorageTest.writeSegment;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.raft.Snapshot;
import io.github.laiwf94.keel.raft.SnapshotMeta;
import io.github.laiwf94.keel.raft.Storage;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Compaction hands covered segments to a thread that deletes them, so these tests hold that thread
 * back, fail it, and take crash images of the directory while it is part way through.
 */
class SegmentReaperTest {
  @TempDir Path tmp;

  /**
   * Deletes for real, but each deletion waits for a permit first, so a test can stop the reaper
   * after any number of files. A deletion of {@code failOn} throws instead.
   */
  static final class Gate implements SegmentReaper.Deleter {
    final Semaphore permits = new Semaphore(0);
    final Semaphore arrived = new Semaphore(0);
    final List<String> deleted = Collections.synchronizedList(new ArrayList<>());
    volatile String failOn;

    @Override
    public void delete(Path file) throws IOException {
      arrived.release();
      permits.acquireUninterruptibly();
      if (file.getFileName().toString().equals(failOn)) {
        throw new IOException("injected failure deleting " + file.getFileName());
      }
      SegmentReaper.UNLINK.delete(file);
      deleted.add(file.getFileName().toString());
    }

    /** Lets {@code n} more deletions run and waits until the next one is waiting for a permit. */
    void allowAndPark(int n) throws InterruptedException {
      int before = deleted.size();
      permits.release(n);
      assertTrue(arrived.tryAcquire(before + n + 1 - consumed, 10, TimeUnit.SECONDS));
      consumed = before + n + 1;
    }

    private int consumed;
  }

  static Snapshot snap(long index, long term) {
    return new Snapshot(new SnapshotMeta(index, term, CONFIG), new byte[] {(byte) index});
  }

  static List<String> names(List<Path> files) {
    return files.stream().map(f -> f.getFileName().toString()).toList();
  }

  static List<String> segmentNames(long... firsts) {
    List<String> out = new ArrayList<>();
    for (long f : firsts) {
      out.add(SegmentedLog.name(f));
    }
    return out;
  }

  @Test
  void compactionDoesNotWaitForTheDeletions() throws IOException, InterruptedException {
    Path dir = tmp.resolve("n");
    Gate gate = new Gate();
    try (FileStorage s = new FileStorage(dir, SMALL, gate)) {
      s.load();
      s.append(entries(1, 20, 1));
      s.sync();
      // Segments 1..13 end at or below entry 15. Nothing has been deleted when this returns.
      s.saveSnapshot(snap(15, 1), entries(16, 20, 1));
      assertEquals(3, s.segmentCount());
      assertEquals(7, s.segmentsCompacted());
      assertEquals(7, s.pendingDeletions());
      assertEquals(10, segments(dir).size());
      // The node goes on writing, rolling new segments, while they wait.
      s.append(entries(21, 30, 1));
      s.sync();
      assertThrows(IllegalStateException.class, () -> s.append(entries(15, 15, 2)));
      // A second compaction queues behind the first.
      s.saveSnapshot(snap(25, 1), entries(26, 30, 1));
      assertEquals(12, s.segmentsCompacted());
      assertEquals(12, s.pendingDeletions());
      assertTrue(gate.deleted.isEmpty());
      long before = s.fsyncs();
      gate.permits.release(Integer.MAX_VALUE / 2);
      s.awaitDeletions();
      assertEquals(0, s.pendingDeletions());
      // One directory fsync per deleted segment, from the first one forward.
      assertEquals(before + 12, s.fsyncs());
      assertEquals(segmentNames(1, 3, 5, 7, 9, 11, 13, 15, 17, 19, 21, 23), gate.deleted);
      assertEquals(segmentNames(25, 27, 29), names(segments(dir)));
    }
    assertEquals(entries(26, 30, 1), reopen(dir, SMALL).entries());
  }

  @Test
  void aCrashWithDeletionsUnfinishedLeavesASuffixThatRecoveryDeletes()
      throws IOException, InterruptedException {
    for (int k = 0; k <= 7; k++) {
      Path dir = tmp.resolve("n" + k);
      Path crashed = tmp.resolve("c" + k);
      Gate gate = new Gate();
      try (FileStorage s = new FileStorage(dir, SMALL, gate)) {
        s.load();
        s.append(entries(1, 20, 1));
        s.sync();
        s.saveSnapshot(snap(15, 1), entries(16, 20, 1));
        // Entries written after the snapshot, into a segment started after the compaction.
        s.append(entries(21, 23, 1));
        s.sync();
        // The crash comes after k of the 7 deletions; the copy is the disk at that moment.
        if (k < 7) {
          gate.allowAndPark(k);
        } else {
          gate.permits.release(7);
          s.awaitDeletions();
        }
        assertEquals(k, gate.deleted.size());
        copyTree(dir, crashed);
        gate.permits.release(Integer.MAX_VALUE / 2);
      }
      List<String> left = names(segments(crashed));
      assertEquals(SegmentedLog.name(1 + 2L * k), left.get(0), "k=" + k);
      assertEquals(12 - k, left.size(), "k=" + k);
      try (FileStorage s = new FileStorage(crashed, SMALL)) {
        Storage.State st = s.load();
        assertEquals(entries(16, 23, 1), st.entries(), "k=" + k);
        assertEquals(15, st.snapshot().orElseThrow().meta().index());
        // Recovery hands what is left of the suffix to its own reaper.
        assertEquals(7 - k, s.segmentsCompacted(), "k=" + k);
        assertEquals(0, s.logRewrites());
      }
      assertEquals(segmentNames(15, 17, 19, 21, 23), names(segments(crashed)), "k=" + k);
      assertEquals(entries(16, 23, 1), reopen(crashed, SMALL).entries(), "k=" + k);
      assertEquals(names(segments(crashed)), names(segments(dir)), "k=" + k);
    }
  }

  @Test
  void aFailedDeletionStopsTheRestAndIsReported() throws IOException, InterruptedException {
    Path dir = tmp.resolve("n");
    Gate gate = new Gate();
    gate.failOn = SegmentedLog.name(5);
    gate.permits.release(Integer.MAX_VALUE / 2);
    FileStorage s = new FileStorage(dir, SMALL, gate);
    s.load();
    s.append(entries(1, 20, 1));
    s.sync();
    s.saveSnapshot(snap(15, 1), entries(16, 20, 1));
    StorageException ex = assertThrows(StorageException.class, s::awaitDeletions);
    assertTrue(ex.getMessage().contains(SegmentedLog.name(5)), ex.getMessage());
    // Nothing after the failed file was tried, so the files left have no gap.
    assertEquals(segmentNames(1, 3), gate.deleted);
    assertEquals(segmentNames(5, 7, 9, 11, 13, 15, 17, 19), names(segments(dir)));
    // The node hears of it on its next sync and on its next compaction. That snapshot is
    // installed before its compaction fails, which recovery then finishes.
    assertThrows(StorageException.class, s::sync);
    assertThrows(StorageException.class, () -> s.saveSnapshot(snap(18, 1), entries(19, 20, 1)));
    // Closing reports it too, and still releases the directory.
    assertThrows(StorageException.class, s::close);
    try (FileStorage again = new FileStorage(dir, SMALL)) {
      assertEquals(entries(19, 20, 1), again.load().entries());
      assertEquals(7, again.segmentsCompacted());
    }
    assertEquals(segmentNames(19), names(segments(dir)));
  }

  @Test
  void anEmptyLastSegmentIsKeptAndWrittenInto() throws IOException, InterruptedException {
    // Entries 1..10, a snapshot at 10, and a segment for entry 11 that a crash left with a header
    // and no records. Recovery compacts 1..9 and must not hand segment 11 over, since the next
    // append writes there.
    Path dir = tmp.resolve("n");
    try (FileStorage s = new FileStorage(dir, SMALL)) {
      s.load();
      s.append(entries(1, 10, 1));
      s.sync();
    }
    Path snapped = tmp.resolve("s");
    try (FileStorage s = new FileStorage(snapped, SMALL)) {
      s.load();
      s.saveSnapshot(snap(10, 1), List.of());
    }
    Files.copy(snapped.resolve("snapshot"), dir.resolve("snapshot"));
    writeSegment(dir.resolve("wal").resolve(SegmentedLog.name(11)), 11, List.of());
    Gate gate = new Gate();
    try (FileStorage s = new FileStorage(dir, SMALL, gate)) {
      assertTrue(s.load().entries().isEmpty());
      assertEquals(5, s.pendingDeletions());
      assertEquals(1, s.segmentCount());
      s.append(entries(11, 12, 2));
      s.sync();
      gate.permits.release(Integer.MAX_VALUE / 2);
      s.awaitDeletions();
      assertFalse(gate.deleted.contains(SegmentedLog.name(11)));
    }
    assertEquals(segmentNames(11), names(segments(dir)));
    assertEquals(entries(11, 12, 2), reopen(dir, SMALL).entries());
  }

  @Test
  void aReplacedLogIsDeletedBehindTheNewOne() throws IOException, InterruptedException {
    Path dir = tmp.resolve("n");
    Path crashed = tmp.resolve("c");
    Gate gate = new Gate();
    try (FileStorage s = new FileStorage(dir, SMALL, gate)) {
      s.load();
      s.append(entries(1, 10, 1));
      s.sync();
      // Installed from a leader whose entry 6 has another term: the whole log goes.
      s.saveSnapshot(snap(6, 2), List.of());
      assertEquals(1, s.logRewrites());
      assertEquals(6, s.pendingDeletions());
      s.append(entries(7, 7, 2));
      s.sync();
      // A crash after two of its files went leaves the rest of wal.old for recovery.
      gate.allowAndPark(2);
      copyTree(dir, crashed);
      gate.permits.release(Integer.MAX_VALUE / 2);
      s.awaitDeletions();
      // The segments first, then the directory.
      assertEquals(segmentNames(1, 3, 5, 7, 9), gate.deleted.subList(0, 5));
      assertEquals("wal.old", gate.deleted.get(5));
      assertTrue(Files.notExists(dir.resolve("wal.old")));
    }
    assertTrue(Files.isDirectory(crashed.resolve("wal.old")));
    assertEquals(entries(7, 7, 2), reopen(crashed, SMALL).entries());
    assertTrue(Files.notExists(crashed.resolve("wal.old")));
    assertEquals(entries(7, 7, 2), reopen(dir, SMALL).entries());
  }

  @Test
  void aRewriteWaitsForEarlierDeletionsBeforeMovingTheLog() throws Exception {
    Path dir = tmp.resolve("n");
    Gate gate = new Gate();
    try (FileStorage s = new FileStorage(dir, SMALL, gate)) {
      s.load();
      s.append(entries(1, 10, 1));
      s.sync();
      s.saveSnapshot(snap(4, 1), entries(5, 10, 1));
      assertEquals(2, s.pendingDeletions());
      // A conflicting snapshot renames wal away, which must wait until nothing deletes inside it.
      CompletableFuture<Void> rewrite =
          CompletableFuture.runAsync(() -> s.saveSnapshot(snap(8, 2), List.of()));
      assertThrows(TimeoutException.class, () -> rewrite.get(200, TimeUnit.MILLISECONDS));
      assertTrue(Files.isDirectory(dir.resolve("wal")));
      assertFalse(Files.exists(dir.resolve("wal.old")));
      gate.permits.release(Integer.MAX_VALUE / 2);
      rewrite.get(10, TimeUnit.SECONDS);
      s.awaitDeletions();
      assertEquals(segmentNames(1, 3, 5, 7, 9), gate.deleted.subList(0, 5));
      assertEquals("wal.old", gate.deleted.get(gate.deleted.size() - 1));
      assertEquals(1, s.logRewrites());
    }
    assertTrue(reopen(dir, SMALL).entries().isEmpty());
    assertEquals(8, reopen(dir, SMALL).snapshot().orElseThrow().meta().index());
  }

  @Test
  void theReaperDeletesInOrderAndRefusesWorkOnceClosed() throws Exception {
    Gate gate = new Gate();
    SegmentReaper r = new SegmentReaper(gate);
    Path a = Files.createFile(tmp.resolve("a"));
    Path b = Files.createFile(tmp.resolve("b"));
    r.delete(List.of());
    r.await();
    r.delete(List.of(a, b));
    assertEquals(2, r.pending());
    gate.permits.release(2);
    r.await();
    assertEquals(0, r.pending());
    assertEquals(2, r.deleted());
    assertTrue(Files.notExists(a) && Files.notExists(b));
    // The worker exits once the queue is empty, and a new one starts for new work.
    Path c = Files.createFile(tmp.resolve("c"));
    r.delete(List.of(c));
    gate.permits.release(1);
    r.close();
    assertTrue(Files.notExists(c));
    assertThrows(IllegalStateException.class, () -> r.delete(List.of(a)));
  }
}
