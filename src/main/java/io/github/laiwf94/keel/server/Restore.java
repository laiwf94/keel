package io.github.laiwf94.keel.server;

import io.github.laiwf94.keel.codec.CodecException;
import io.github.laiwf94.keel.net.ClusterId;
import io.github.laiwf94.keel.raft.Configuration;
import io.github.laiwf94.keel.raft.Entry;
import io.github.laiwf94.keel.raft.EntryType;
import io.github.laiwf94.keel.raft.HardState;
import io.github.laiwf94.keel.raft.Member;
import io.github.laiwf94.keel.raft.Snapshot;
import io.github.laiwf94.keel.raft.SnapshotMeta;
import io.github.laiwf94.keel.raft.SnapshotSink;
import io.github.laiwf94.keel.replica.StateMachine;
import io.github.laiwf94.keel.storage.Backup;
import io.github.laiwf94.keel.storage.FileStorage;
import io.github.laiwf94.keel.storage.StorageException;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.channels.FileChannel;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.SecureRandom;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Stream;

/**
 * Turns a backup into the data directory of a new single-node cluster.
 *
 * <p>The backup file is read twice. The first pass only checks it, to its SHA-256 trailer, so a
 * file that is cut short or damaged anywhere is refused before anything is written. The second pass
 * restores the snapshot into a state machine and applies the entries after it, as the node that
 * wrote the backup did, and checks the file again: it must have the same SHA-256 as the first time.
 *
 * <p>The state machine is then serialized into a snapshot at the backup's index and term whose
 * configuration is the one new member, in a fresh directory bound to a new cluster id, with an
 * empty log after the snapshot. The directory is written next to the target under a temporary name,
 * synced, and renamed into place, so the target either does not appear or holds the whole restore.
 * A node started on it leads a cluster of one at once and goes on from the backup's index; the old
 * cluster's nodes refuse it at the handshake because the cluster id differs, so the copy can never
 * mix with the cluster it came from.
 */
public final class Restore {
  private static final int BUFFER = 64 << 10;

  private Restore() {}

  /**
   * What a restore wrote.
   *
   * @param source the backup's manifest
   * @param sha256 the backup's SHA-256 in hex
   * @param clusterId the new cluster's id
   * @param config the new cluster's configuration: the one member
   * @param snapshotBytes the size of the snapshot written into the directory
   */
  public record Result(
      Backup.Manifest source,
      String sha256,
      String clusterId,
      Configuration config,
      long snapshotBytes) {}

  /**
   * Restores {@code backup} into {@code dataDir} for a cluster whose only member is {@code member},
   * replaying it into {@code machine}, which must be empty and of the kind the backed-up cluster
   * ran.
   *
   * @param clusterId the new cluster's id; empty for a random one
   * @throws CodecException if the backup is cut short, damaged or inconsistent
   * @throws StorageException if {@code dataDir} is not empty, or the backup cannot be restored as
   *     asked
   * @throws IOException if a file cannot be read or written
   */
  public static Result restore(
      Path backup, Path dataDir, Member member, Optional<String> clusterId, StateMachine machine)
      throws IOException {
    Objects.requireNonNull(machine, "machine");
    Configuration config = Configuration.ofVoters(List.of(member));
    clusterId.ifPresent(ClusterId::validate);
    requireEmptyTarget(dataDir);

    Backup.Verified checked;
    try (InputStream in = Files.newInputStream(backup)) {
      checked = Backup.verify(in);
    }
    Backup.Manifest manifest = checked.manifest();
    requireEntries(manifest);
    String newId = clusterId.orElseGet(Restore::randomId);
    if (newId.equals(manifest.clusterId())) {
      throw new StorageException(
          "the restored cluster needs a new id, not the backed-up cluster's " + newId);
    }

    replayChecked(backup, machine, checked);

    Path parent = dataDir.toAbsolutePath().getParent();
    Files.createDirectories(parent);
    Path staging = Files.createTempDirectory(parent, "." + dataDir.getFileName() + ".restore-");
    try {
      long size = write(staging, manifest, config, newId, machine);
      // The directory may have been created meanwhile; it must still be empty to be replaced.
      requireEmptyTarget(dataDir);
      Files.deleteIfExists(dataDir);
      Files.move(staging, dataDir, StandardCopyOption.ATOMIC_MOVE);
      syncDirectory(parent);
      return new Result(manifest, checked.sha256(), newId, config, size);
    } catch (IOException | RuntimeException e) {
      deleteTree(staging);
      throw e;
    }
  }

  /**
   * Checks {@code backup} as a restore would take it, without writing anything: reads it whole and
   * checks it to its SHA-256, then replays its snapshot and entries into {@code machine}, which
   * must be empty and of the kind the backed-up cluster ran, and checks that the file did not
   * change meanwhile. Afterwards {@code machine} holds the state a restore would write, so its size
   * is the number of keys the restored cluster serves.
   *
   * @throws CodecException if the backup is cut short, damaged or inconsistent
   * @throws StorageException if the backup holds no committed entry, so a restore refuses it
   * @throws IOException if the file cannot be read
   */
  public static Backup.Verified check(Path backup, StateMachine machine) throws IOException {
    Objects.requireNonNull(machine, "machine");
    Backup.Verified checked;
    try (InputStream in = Files.newInputStream(backup)) {
      checked = Backup.verify(in);
    }
    requireEntries(checked.manifest());
    replayChecked(backup, machine, checked);
    return checked;
  }

  /**
   * Replays {@code backup}, already found whole as {@code checked}, into {@code machine}, and
   * refuses it if it is no longer the file that was checked.
   */
  private static void replayChecked(Path backup, StateMachine machine, Backup.Verified checked)
      throws IOException {
    Backup.Verified replayed = replay(backup, machine);
    if (!replayed.sha256().equals(checked.sha256())) {
      throw new StorageException(backup + " changed while it was being read");
    }
  }

  private static void requireEntries(Backup.Manifest manifest) throws StorageException {
    if (manifest.index() == 0) {
      throw new StorageException(
          "the backup holds no committed entry, so there is nothing to restore");
    }
  }

  /** Restores the backup's snapshot into {@code machine} and applies its entries. */
  private static Backup.Verified replay(Path backup, StateMachine machine) throws IOException {
    try (InputStream in = Files.newInputStream(backup)) {
      return Backup.read(
          in,
          new Backup.Visitor() {
            @Override
            public void snapshot(SnapshotMeta meta, InputStream data) throws IOException {
              machine.restore(new BufferedInputStream(data, BUFFER));
              machine.restored(meta.index());
            }

            @Override
            public void entry(Entry e) {
              if (e.type() == EntryType.COMMAND) {
                machine.apply(e.index(), e.data());
              }
            }
          });
    }
  }

  /**
   * Writes the new node's storage into {@code dir}: the machine's state as a snapshot at the
   * backup's index and term with {@code config}, an empty log after it, the backup's term with no
   * vote, and the cluster id. Returns the snapshot's size.
   */
  private static long write(
      Path dir, Backup.Manifest manifest, Configuration config, String clusterId, StateMachine m)
      throws IOException {
    try (FileStorage storage = new FileStorage(dir)) {
      storage.load();
      SnapshotSink sink = storage.beginSnapshot();
      Snapshot snapshot;
      try (OutputStream out = new BufferedOutputStream(sink.stream(), BUFFER)) {
        m.snapshot(out);
      } catch (IOException | RuntimeException e) {
        sink.abort();
        throw e;
      }
      long size = sink.size();
      snapshot = sink.finish(new SnapshotMeta(manifest.index(), manifest.term(), config));
      storage.saveSnapshot(snapshot, List.of());
      storage.bindCluster(clusterId);
      storage.saveHardState(new HardState(manifest.term(), HardState.NO_VOTE));
      storage.sync();
      return size;
    } catch (UncheckedIOException e) {
      throw e.getCause();
    }
  }

  /** Refuses a target that exists and is not an empty directory. */
  private static void requireEmptyTarget(Path dataDir) throws IOException {
    if (!Files.exists(dataDir)) {
      return;
    }
    if (!Files.isDirectory(dataDir)) {
      throw new StorageException(dataDir + " exists and is not a directory");
    }
    try (DirectoryStream<Path> d = Files.newDirectoryStream(dataDir)) {
      if (d.iterator().hasNext()) {
        throw new StorageException(
            dataDir + " is not empty; a restore writes a new data directory and replaces nothing");
      }
    }
  }

  /** 16 random bytes in hex, the length of a derived cluster id. */
  static String randomId() {
    byte[] b = new byte[ClusterId.DERIVED_CHARS / 2];
    new SecureRandom().nextBytes(b);
    return HexFormat.of().formatHex(b);
  }

  private static void syncDirectory(Path dir) throws IOException {
    try (FileChannel ch = FileChannel.open(dir, StandardOpenOption.READ)) {
      ch.force(true);
    }
  }

  private static void deleteTree(Path dir) {
    try (Stream<Path> files = Files.walk(dir)) {
      for (Path f : files.sorted(Comparator.reverseOrder()).toList()) {
        Files.deleteIfExists(f);
      }
    } catch (NoSuchFileException e) {
      // Already gone.
    } catch (IOException e) {
      // The restore is failing already; that error is the one to report.
    }
  }
}
