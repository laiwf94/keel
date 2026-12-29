package io.github.laiwf94.keel.storage;

import java.nio.file.Path;

/**
 * The format versions of the files in a data directory, and the one rule every reader applies to
 * them.
 *
 * <pre>
 *   file       version  layout
 *   state      0        one checksummed record: term, vote, and the cluster id if bound
 *              1        "KSTA", version, then the same record
 *   wal        0        a single file "log" of checksummed records
 *              1        segment files, each with a header of "KSEG", version, first index, CRC32C
 *   snapshot   0        one checksummed record: metadata, then the state machine bytes
 *              1        "KSNP", version, data, metadata, checksummed trailer
 * </pre>
 *
 * <p>Version 0 of each file has no version field. The log's is told apart by its name; the state
 * and snapshot files start with a record length, at most 256 MiB, so they can never start with one
 * of the magic numbers, which are all above 1 GiB as integers. A file in an older version is read
 * and rewritten in the current one when the directory is opened, each by an atomic replacement, so
 * a crash leaves either the old file or the new one. A file in a version newer than this release
 * knows stops the node with a message saying so, and is left as it was for the release that wrote
 * it.
 */
final class DiskFormat {
  /** The {@code state} file. */
  static final int STATE_MAGIC = 0x4B53_5441; // "KSTA"

  static final int STATE_VERSION = 1;

  private DiskFormat() {}

  /**
   * Checks the version field of {@code file}, the {@code kind} file of a data directory, against
   * the newest version this release reads.
   *
   * @throws StorageException if the version is newer than {@code current} or not a valid version
   */
  static void checkVersion(Path file, String kind, int found, int current) {
    if (found > current) {
      throw new StorageException(
          file
              + " is in "
              + kind
              + " format version "
              + found
              + ", which a newer keel wrote; this release reads versions up to "
              + current
              + ". Start the node with the release that wrote it or a later one");
    }
    if (found < 1) {
      throw new StorageException(file + " has an invalid " + kind + " format version " + found);
    }
  }
}
