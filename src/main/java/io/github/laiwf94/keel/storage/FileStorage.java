package io.github.laiwf94.keel.storage;

import io.github.laiwf94.keel.codec.ByteReader;
import io.github.laiwf94.keel.codec.ByteWriter;
import io.github.laiwf94.keel.codec.CodecException;
import io.github.laiwf94.keel.raft.Codec;
import io.github.laiwf94.keel.raft.Entry;
import io.github.laiwf94.keel.raft.HardState;
import io.github.laiwf94.keel.raft.Snapshot;
import io.github.laiwf94.keel.raft.SnapshotMeta;
import io.github.laiwf94.keel.raft.SnapshotSink;
import io.github.laiwf94.keel.raft.Storage;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Durable storage in one directory.
 *
 * <ul>
 *   <li>{@code state} holds a magic number and format version, then a checksummed record of the
 *       term, the vote and the id of the cluster the directory belongs to. It is replaced
 *       atomically: write a temporary file, fsync it, rename it over the old one, fsync the
 *       directory. A state file from before it had a version is rewritten with one on open. A state
 *       file from before cluster ids has none, and the directory is unbound until {@link
 *       #bindCluster} is called.
 *   <li>{@code snapshot} holds the latest snapshot in the streamed layout of {@link SnapshotFile}.
 *       A new snapshot is written a block at a time to {@code snapshot.N.tmp}, fsynced, and renamed
 *       over it, followed by a directory fsync, so neither writing nor installing one needs the
 *       snapshot in memory. Temporary files left by a crash are deleted on startup.
 *   <li>{@code wal} holds the log as fixed-size segment files; see {@link SegmentedLog}. Appends
 *       are buffered by the OS until {@link #sync()}, which calls fdatasync. Truncating a
 *       conflicting suffix deletes the later segments and cuts the one holding the first entry to
 *       drop. A snapshot that the log agrees with compacts it by dropping the segments wholly at or
 *       below the snapshot index; live entries are never rewritten, and the files are deleted on a
 *       thread of the log's own ({@link SegmentReaper}), so {@link #saveSnapshot} does not wait for
 *       them. Only a snapshot that conflicts with the log (one installed from the leader that
 *       replaces it) writes a new log into {@code wal.new}; the two directories are swapped by
 *       renames and the old one is deleted on that thread too.
 * </ul>
 *
 * <p>On startup a record that fails its length or CRC check is a torn final write if it is in the
 * last segment and nothing valid follows it, and the segment is cut there; that data was never
 * synced, so no peer was told about it. Anywhere else the damage is in data the node may have
 * acknowledged, and startup fails rather than silently dropping entries.
 *
 * <p>A directory written before the log was segmented has a single {@code log} file of the same
 * records; it is read with the same rules and moved into segments on first open. A snapshot file
 * written before snapshots were streamed is one checksummed record; it is read and rewritten in the
 * streamed layout on first open. {@link DiskFormat} lists the format versions of every file.
 */
public final class FileStorage implements Storage, AutoCloseable {
  private static final int HEADER = SegmentedLog.RECORD_HEADER;
  private static final int MAX_STATE = 1024;
  private static final int STATE_HEAD = 8;

  private final Path dir;
  private final Path wal;
  private final Path walNew;
  private final Path walOld;
  private final long segmentBytes;
  private final SegmentReaper.Deleter deleter;
  private final FileChannel lockChannel;
  private final FileLock lock;
  private SegmentedLog log;
  private HardState pendingState;
  // Guards writes of the state file and the two fields below: the node loop saves its hard state
  // while a peer handshake may bind the cluster id from another thread.
  private final ReentrantLock stateLock = new ReentrantLock();
  private HardState savedState = HardState.INITIAL;
  private volatile String clusterId = "";
  private long fsyncs;
  private long tornBytesDropped;
  private long segmentsCompacted;
  private long logRewrites;
  private long snapIndex;
  private long snapTerm;
  private SnapshotFile.Data current;
  private final Set<SnapshotFile.Data> staged = Collections.newSetFromMap(new IdentityHashMap<>());
  private long tempSnapshots;
  private State loaded;
  private volatile Stats stats;

  /** Opens (creating if needed) the storage directory and recovers its contents. */
  public FileStorage(Path dir) {
    this(dir, SegmentedLog.DEFAULT_SEGMENT_BYTES);
  }

  /**
   * Opens the storage directory with log segments of {@code segmentBytes}. The size applies to
   * segments started from now on; existing segments are read whatever their size.
   */
  public FileStorage(Path dir, long segmentBytes) {
    this(dir, segmentBytes, SegmentReaper.UNLINK);
  }

  /** Opens the storage directory with {@code deleter} deleting the files compaction drops. */
  FileStorage(Path dir, long segmentBytes, SegmentReaper.Deleter deleter) {
    this.dir = dir;
    this.deleter = deleter;
    this.wal = dir.resolve("wal");
    this.walNew = dir.resolve("wal.new");
    this.walOld = dir.resolve("wal.old");
    this.segmentBytes = segmentBytes;
    FileChannel lc = null;
    FileLock fl = null;
    try {
      Files.createDirectories(dir);
      lc =
          FileChannel.open(
              dir.resolve("lock"), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
      try {
        fl = lc.tryLock();
      } catch (OverlappingFileLockException e) {
        fl = null;
      }
      if (fl == null) {
        throw new StorageException(dir + " is in use by another process");
      }
      this.lockChannel = lc;
      this.lock = fl;
      recover();
      publishStats();
    } catch (IOException | RuntimeException e) {
      closeQuietly(fl, lc);
      if (e instanceof StorageException se) {
        throw se;
      }
      throw new StorageException("cannot open " + dir + ": " + e.getMessage(), e);
    }
  }

  private void closeQuietly(FileLock fl, FileChannel lc) {
    try {
      if (log != null) {
        log.close();
      }
      if (current != null) {
        current.release();
        current = null;
      }
      if (fl != null) {
        fl.release();
      }
      if (lc != null) {
        lc.close();
      }
    } catch (IOException | RuntimeException ignored) {
      // Already failing; the original error is the one worth reporting.
    }
  }

  private void recover() throws IOException {
    HardState hs = readState();
    savedState = hs;
    deleteTempSnapshots();
    Optional<Snapshot> snapshot = readSnapshot();
    snapIndex = snapshot.map(s -> s.meta().index()).orElse(0L);
    snapTerm = snapshot.map(s -> s.meta().term()).orElse(0L);
    finishRewrite();
    migrateLegacyLog();
    List<Entry> entries = new ArrayList<>();
    log = SegmentedLog.open(wal, segmentBytes, deleter, entries);
    tornBytesDropped += log.tornBytesDropped();

    // Keep only entries after the snapshot. The first segment may begin with entries the
    // snapshot covers, and a crash during compaction may leave whole segments of them; those are
    // deleted now. If the log does not hold the snapshot's last entry with the same term, its
    // entries conflict with the snapshot (we crashed between installing a snapshot from the
    // leader and replacing the log) and are dropped.
    List<Entry> kept = entries;
    if (entries.isEmpty()) {
      // A crash right after a segment was started can leave one with a header and no records.
      if (log.segmentCount() == 0) {
        log.startAt(snapIndex + 1);
      } else if (log.nextIndex() != snapIndex + 1) {
        rewriteLog(snapIndex + 1, kept);
      }
    } else if (snapshot.isPresent()) {
      int at = -1;
      for (int i = 0; i < entries.size(); i++) {
        if (entries.get(i).index() == snapIndex) {
          at = i;
        }
      }
      if (at >= 0 && entries.get(at).term() == snapTerm) {
        kept = entries.subList(at + 1, entries.size());
        segmentsCompacted += log.compactTo(snapIndex);
      } else if (entries.get(0).index() != snapIndex + 1) {
        kept = List.of();
        rewriteLog(snapIndex + 1, kept);
      }
    }
    loaded = new State(hs, snapshot, kept);
  }

  /**
   * Completes or abandons a log rewrite a crash interrupted. {@code wal.new} is renamed into place
   * only once it is complete and only after {@code wal} was renamed away, so {@code wal.new}
   * without {@code wal} is complete, and {@code wal.new} beside {@code wal} is not.
   */
  private void finishRewrite() throws IOException {
    if (!Files.exists(wal) && Files.isDirectory(walNew)) {
      Files.move(walNew, wal, StandardCopyOption.ATOMIC_MOVE);
      syncDirectory();
      fsyncs++;
    }
    boolean removed = deleteTree(walNew);
    removed |= deleteTree(walOld);
    if (removed) {
      syncDirectory();
      fsyncs++;
    }
  }

  /** Moves a single-file {@code log} from before segments into {@code wal}. */
  private void migrateLegacyLog() throws IOException {
    Path legacy = dir.resolve("log");
    if (!Files.isRegularFile(legacy)) {
      return;
    }
    if (!Files.exists(wal)) {
      List<Entry> entries = new ArrayList<>();
      try (FileChannel ch = FileChannel.open(legacy, StandardOpenOption.READ)) {
        long end = SegmentedLog.readLegacy(ch, legacy, entries);
        tornBytesDropped += ch.size() - end;
      }
      long first = entries.isEmpty() ? 1 : entries.get(0).index();
      try (SegmentedLog moved =
          SegmentedLog.create(walNew, segmentBytes, deleter, first, entries)) {
        fsyncs += moved.fsyncs();
      }
      Files.move(walNew, wal, StandardCopyOption.ATOMIC_MOVE);
      syncDirectory();
      fsyncs++;
    }
    // wal exists, so a migration before a crash completed.
    Files.delete(legacy);
    syncDirectory();
    fsyncs++;
  }

  /** Deletes a directory of segment files, if it exists; returns whether it did. */
  private static boolean deleteTree(Path d) throws IOException {
    if (!Files.isDirectory(d)) {
      return false;
    }
    try (DirectoryStream<Path> files = Files.newDirectoryStream(d)) {
      for (Path f : files) {
        Files.delete(f);
      }
    }
    Files.delete(d);
    return true;
  }

  /**
   * Reads the state file. One in version 0, the bare record from before the file had a version, is
   * rewritten in the current version before the node starts.
   */
  private HardState readState() throws IOException {
    Path p = dir.resolve("state");
    if (!Files.exists(p)) {
      return HardState.INITIAL;
    }
    long size = Files.size(p);
    if (size > STATE_HEAD + HEADER + MAX_STATE) {
      throw new StorageException(p + " has an impossible size " + size);
    }
    byte[] all = Files.readAllBytes(p);
    boolean versioned = all.length >= 4 && ByteBuffer.wrap(all).getInt(0) == DiskFormat.STATE_MAGIC;
    int from = 0;
    if (versioned) {
      if (all.length < STATE_HEAD) {
        throw new StorageException(p + " is truncated");
      }
      DiskFormat.checkVersion(p, "state", ByteBuffer.wrap(all).getInt(4), DiskFormat.STATE_VERSION);
      from = STATE_HEAD;
    }
    byte[] payload = checkRecord(p, all, from);
    HardState hs;
    try {
      ByteReader r = new ByteReader(payload);
      hs = new HardState(r.readNonNegativeLong(), r.readString(64));
      if (r.remaining() > 0) {
        clusterId = r.readString(64);
      }
      r.expectEnd();
    } catch (CodecException | IllegalArgumentException e) {
      throw new StorageException(p + " is corrupt: " + e.getMessage(), e);
    }
    if (!versioned) {
      writeState(hs, null);
    }
    return hs;
  }

  /** Deletes temporary snapshot files a crash left behind; none of them was ever installed. */
  private void deleteTempSnapshots() throws IOException {
    boolean removed = false;
    try (DirectoryStream<Path> tmps = Files.newDirectoryStream(dir, "snapshot*.tmp")) {
      for (Path f : tmps) {
        Files.delete(f);
        removed = true;
      }
    }
    if (removed) {
      syncDirectory();
      fsyncs++;
    }
  }

  private Optional<Snapshot> readSnapshot() throws IOException {
    Path p = dir.resolve("snapshot");
    if (!Files.exists(p)) {
      return Optional.empty();
    }
    if (SnapshotFile.isStreamed(p)) {
      Snapshot s = SnapshotFile.open(p);
      current = (SnapshotFile.Data) s.data();
      return Optional.of(s);
    }
    byte[] payload = readChecked(p, Codec.MAX_LEGACY_SNAPSHOT_BYTES + 64 * 1024);
    Snapshot legacy;
    try {
      ByteReader r = new ByteReader(payload);
      legacy = Codec.readLegacySnapshot(r);
      r.expectEnd();
    } catch (CodecException e) {
      throw new StorageException(p + " is corrupt: " + e.getMessage(), e);
    }
    // Rewrite it in the streamed layout; the old file stays until the new one replaces it.
    return Optional.of(install(legacy));
  }

  /** Reads a file that is one checksummed record, checking its size before reading it. */
  private static byte[] readChecked(Path p, int max) throws IOException {
    long size = Files.size(p);
    if (size < HEADER || size > (long) max + HEADER) {
      throw new StorageException(p + " has an impossible size " + size);
    }
    return checkRecord(p, Files.readAllBytes(p), 0);
  }

  /** The payload of the checksummed record that fills {@code all} from {@code from} on. */
  private static byte[] checkRecord(Path p, byte[] all, int from) {
    if (all.length - from < HEADER) {
      throw new StorageException(p + " is truncated");
    }
    ByteBuffer b = ByteBuffer.wrap(all, from, all.length - from);
    int len = b.getInt();
    int crc = b.getInt();
    if (len != all.length - from - HEADER) {
      throw new StorageException(p + " is truncated");
    }
    byte[] payload = new byte[len];
    b.get(payload);
    if (SegmentedLog.crc32c(payload, 0, payload.length) != crc) {
      throw new StorageException(p + " fails its checksum");
    }
    return payload;
  }

  /** Replaces the file {@code name} with {@code head} followed by a record of {@code payload}. */
  private void replaceAtomically(String name, byte[] head, byte[] payload) throws IOException {
    Path tmp = dir.resolve(name + ".tmp");
    try (FileChannel ch =
        FileChannel.open(
            tmp,
            StandardOpenOption.CREATE,
            StandardOpenOption.WRITE,
            StandardOpenOption.TRUNCATE_EXISTING)) {
      byte[] record = SegmentedLog.record(payload);
      ByteBuffer b = ByteBuffer.allocate(head.length + record.length).put(head).put(record).flip();
      while (b.hasRemaining()) {
        ch.write(b);
      }
      ch.force(true);
    }
    Files.move(tmp, dir.resolve(name), StandardCopyOption.ATOMIC_MOVE);
    syncDirectory();
    fsyncs += 2;
  }

  private void syncDirectory() throws IOException {
    try (FileChannel d = FileChannel.open(dir, StandardOpenOption.READ)) {
      d.force(true);
    }
  }

  /**
   * Replaces the log with {@code entries}, which start at {@code first}: they are written to a new
   * directory, made durable, and swapped in with two renames, each followed by a directory fsync.
   * The old directory is handed to the new log's reaper. Closing the old log first waits for its
   * own reaper, so nothing is still deleting inside {@code wal} when it is renamed.
   */
  private void rewriteLog(long first, List<Entry> entries) throws IOException {
    deleteTree(walNew);
    SegmentedLog fresh = SegmentedLog.create(walNew, segmentBytes, deleter, first, entries);
    log.close();
    fsyncs += log.fsyncs();
    log = fresh;
    Files.move(wal, walOld, StandardCopyOption.ATOMIC_MOVE);
    syncDirectory();
    Files.move(walNew, wal, StandardCopyOption.ATOMIC_MOVE);
    fresh.movedTo(wal);
    syncDirectory();
    fsyncs += 2;
    logRewrites++;
    // Recovery deletes wal.old if a crash leaves any of it, so the order of these deletions only
    // matters in that the directory goes last.
    List<Path> old = new ArrayList<>();
    try (DirectoryStream<Path> files = Files.newDirectoryStream(walOld)) {
      for (Path f : files) {
        old.add(f);
      }
    }
    old.sort(null);
    old.add(walOld);
    fresh.discard(old);
  }

  /**
   * Whether the log already is {@code snapshot} followed by {@code remaining}: it holds the
   * snapshot's last entry with the same term (or an earlier compaction already dropped it at the
   * same point) and then exactly the entries of {@code remaining}. Within that range only the first
   * and last entries are read back and compared; by the Log Matching property two logs that agree
   * on an entry's index and term agree on every entry before it, and the node appends through this
   * storage, so the entries between agree too.
   */
  private boolean logIs(SnapshotMeta meta, List<Entry> remaining) throws IOException {
    long index = meta.index();
    long last = remaining.isEmpty() ? index : remaining.get(remaining.size() - 1).index();
    if (log.nextIndex() - 1 != last
        || (!remaining.isEmpty() && remaining.get(0).index() != index + 1)) {
      return false;
    }
    boolean base =
        index < log.firstIndex()
            ? index == snapIndex && meta.term() == snapTerm
            : log.read(index).map(e -> e.term() == meta.term()).orElse(false);
    if (!base || remaining.isEmpty()) {
      return base;
    }
    return log.read(index + 1).map(remaining.get(0)::equals).orElse(false)
        && log.read(last).map(remaining.get(remaining.size() - 1)::equals).orElse(false);
  }

  @Override
  public State load() {
    if (loaded == null) {
      throw new IllegalStateException("load may be called once, right after opening");
    }
    State s = loaded;
    loaded = null;
    return s;
  }

  @Override
  public void saveHardState(HardState state) {
    pendingState = state;
  }

  @Override
  public void append(List<Entry> entries) {
    try {
      log.append(entries);
    } catch (IOException e) {
      throw new StorageException("append failed: " + e.getMessage(), e);
    }
  }

  /**
   * Starts a snapshot in a new temporary file. The sink writes in blocks of 256 KiB, so a snapshot
   * of any size is written with that much memory.
   */
  @Override
  public SnapshotSink beginSnapshot() {
    Path tmp = dir.resolve("snapshot." + tempSnapshots++ + ".tmp");
    try {
      return new SnapshotFile.Sink(tmp, () -> fsyncs++, staged::add);
    } catch (IOException e) {
      throw new StorageException("cannot start snapshot " + tmp + ": " + e.getMessage(), e);
    }
  }

  /**
   * Makes {@code snapshot} the stored snapshot and returns it as stored. A snapshot finished by one
   * of this storage's sinks is renamed into place; any other is first copied through a new sink a
   * block at a time. Either way the file is durable before the rename, and the directory is synced
   * after it. Storage then holds the one reference to the new file and drops its reference to the
   * old one, which stays readable for any transfer still holding it.
   */
  private Snapshot install(Snapshot snapshot) throws IOException {
    Snapshot s = snapshot;
    if (!(s.data() instanceof SnapshotFile.Data d && staged.remove(d))) {
      SnapshotSink sink = beginSnapshot();
      try (InputStream in = s.data().open()) {
        byte[] block = new byte[64 << 10];
        for (int n; (n = in.read(block)) >= 0; ) {
          sink.write(block, 0, n);
        }
      } catch (IOException | RuntimeException e) {
        sink.abort();
        throw e;
      }
      s = sink.finish(s.meta());
      staged.remove((SnapshotFile.Data) s.data());
    }
    SnapshotFile.Data data = (SnapshotFile.Data) s.data();
    Path target = dir.resolve("snapshot");
    Files.move(data.path(), target, StandardCopyOption.ATOMIC_MOVE);
    data.movedTo(target);
    syncDirectory();
    fsyncs++;
    if (current != null) {
      current.release();
    }
    current = data;
    return s;
  }

  @Override
  public void saveSnapshot(Snapshot snapshot, List<Entry> remaining) {
    try {
      install(snapshot);
      // The snapshot is durable before any segment goes, so a crash in between leaves segments
      // that recovery recognises as covered by it and deletes.
      SnapshotMeta meta = snapshot.meta();
      if (logIs(meta, remaining)) {
        segmentsCompacted += log.compactTo(meta.index());
      } else {
        rewriteLog(meta.index() + 1, remaining);
      }
      snapIndex = meta.index();
      snapTerm = meta.term();
      publishStats();
    } catch (IOException e) {
      throw new StorageException("snapshot failed: " + e.getMessage(), e);
    }
  }

  @Override
  public void sync() {
    try {
      if (pendingState != null) {
        writeState(pendingState, null);
        pendingState = null;
      }
      log.sync();
      publishStats();
    } catch (IOException e) {
      throw new StorageException("sync failed: " + e.getMessage(), e);
    }
  }

  /**
   * What the directory holds and what storage has done since opening, as of the last sync or
   * snapshot, for metrics.
   *
   * @param segments log segment files in use
   * @param logBytes bytes those segments take
   * @param snapshotBytes bytes of the stored snapshot's state machine data, 0 if there is none
   * @param segmentsCompacted segment files compaction has dropped
   * @param logRewrites times the log was replaced wholesale
   * @param fsyncs fsync calls made, on files and on directories
   */
  public record Stats(
      int segments,
      long logBytes,
      long snapshotBytes,
      long segmentsCompacted,
      long logRewrites,
      long fsyncs) {}

  /** The figures as of the last sync or snapshot. Safe to call from any thread. */
  public Stats stats() {
    return stats;
  }

  private void publishStats() {
    stats =
        new Stats(
            log.segmentCount(),
            log.bytes(),
            current == null ? 0 : current.size(),
            segmentsCompacted,
            logRewrites,
            fsyncs());
  }

  /** Writes the state file with {@code hs} and {@code cluster}, or the stored id if it is null. */
  private void writeState(HardState hs, String clusterOrNull) throws IOException {
    stateLock.lock();
    try {
      String cluster = clusterOrNull == null ? clusterId : clusterOrNull;
      ByteWriter w = new ByteWriter(160);
      w.writeLong(hs.term()).writeString(hs.votedFor()).writeString(cluster);
      byte[] head =
          ByteBuffer.allocate(STATE_HEAD)
              .putInt(DiskFormat.STATE_MAGIC)
              .putInt(DiskFormat.STATE_VERSION)
              .array();
      replaceAtomically("state", head, w.toByteArray());
      savedState = hs;
      clusterId = cluster;
    } finally {
      stateLock.unlock();
    }
  }

  /** The id of the cluster this directory belongs to; empty if it is not bound to one yet. */
  public Optional<String> clusterId() {
    String c = clusterId;
    return c.isEmpty() ? Optional.empty() : Optional.of(c);
  }

  /**
   * Binds the directory to cluster {@code id}, storing it durably before returning, or checks that
   * it already belongs to that cluster. A founding node binds a new directory at bootstrap; a
   * joining node binds when it learns the id from its first peer. It may be called from any thread.
   *
   * @throws ClusterMismatchException if the directory belongs to another cluster
   * @throws StorageException if the id cannot be stored; the directory stays unbound
   */
  public void bindCluster(String id) {
    if (id.isEmpty() || id.length() > 64) {
      throw new IllegalArgumentException("bad cluster id: " + id);
    }
    stateLock.lock();
    try {
      if (clusterId.equals(id)) {
        return;
      }
      if (!clusterId.isEmpty()) {
        throw new ClusterMismatchException(dir, clusterId, id);
      }
      writeState(savedState, id);
    } catch (IOException e) {
      throw new StorageException("cannot store the cluster id: " + e.getMessage(), e);
    } finally {
      stateLock.unlock();
    }
  }

  /** A data directory belongs to a different cluster than the node expects. */
  public static final class ClusterMismatchException extends StorageException {
    private static final long serialVersionUID = 1L;

    ClusterMismatchException(Path dir, String stored, String expected) {
      super(dir + " belongs to cluster " + stored + ", not " + expected);
    }
  }

  /** Number of log segment files, for metrics and tests. */
  public int segmentCount() {
    return log.segmentCount();
  }

  /**
   * Number of segment files compaction has dropped since opening, for metrics and tests. Their
   * deletion may still be in progress; see {@link #pendingDeletions()}.
   */
  public long segmentsCompacted() {
    return segmentsCompacted;
  }

  /** Files compaction or a log rewrite dropped that are not yet deleted from disk. */
  public int pendingDeletions() {
    return log.pendingDeletions();
  }

  /**
   * Waits until every file compaction or a log rewrite dropped is deleted from disk. The node never
   * needs to; benchmarks and tests do.
   */
  public void awaitDeletions() throws InterruptedException {
    log.awaitDeletions();
  }

  /** Number of times the log was replaced wholesale since opening, for metrics and tests. */
  public long logRewrites() {
    return logRewrites;
  }

  /** Number of fsync calls made so far, for metrics. */
  public long fsyncs() {
    return fsyncs + log.fsyncs();
  }

  /** Bytes cut from a torn log tail during recovery. */
  public long tornBytesDropped() {
    return tornBytesDropped;
  }

  /** The stored snapshot's data, for tests; null if there is none. */
  SnapshotFile.Data currentSnapshot() {
    return current;
  }

  /**
   * Closes the storage. It waits for deletions still in progress, so the directory is released only
   * once nothing writes to it, and reports one that failed after releasing the directory.
   */
  @Override
  public void close() {
    try {
      try {
        if (current != null) {
          current.release();
          current = null;
        }
        log.close();
      } finally {
        try {
          lock.release();
        } finally {
          lockChannel.close();
        }
      }
    } catch (IOException e) {
      throw new StorageException("close failed: " + e.getMessage(), e);
    }
  }
}
