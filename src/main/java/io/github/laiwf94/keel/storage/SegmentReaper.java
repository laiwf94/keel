package io.github.laiwf94.keel.storage;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.List;

/**
 * Deletes files the log no longer needs on a thread of its own, so the node's thread does not wait
 * for them. Unlinking a 64 MiB segment took about 30 ms on the volume the log benchmark ran on, and
 * a snapshot of a large log covers hundreds of segments, so doing it inline paused the node for
 * longer than an election timeout.
 *
 * <p>Files are deleted one at a time in the order they were handed over, each deletion followed by
 * an fsync of the directory that held it, so a crash leaves a suffix of what was handed over and
 * never a gap. Every file handed over is already garbage: a compacted segment is covered by a
 * snapshot that is durable before it is handed over, and recovery deletes any such segment a crash
 * left behind, so an unfinished deletion only costs disk space until the next start.
 *
 * <p>The first failed deletion stops the reaper, and the rest of the queue is dropped so no gap can
 * open behind it. The failure is reported to the node's thread by the next {@link #checkFailed()};
 * the files stay for recovery to delete.
 *
 * <p>The worker thread is started when work arrives and exits when the queue is empty, so idle
 * storage holds no thread. {@link #close()} waits for the queue to finish.
 */
final class SegmentReaper implements AutoCloseable {
  /** How one file is deleted. Tests replace it to hold back or fail a deletion. */
  interface Deleter {
    /** Deletes {@code file} if it exists and makes the deletion durable. */
    void delete(Path file) throws IOException;
  }

  /** Unlinks the file and fsyncs its directory. */
  static final Deleter UNLINK =
      file -> {
        Files.deleteIfExists(file);
        SegmentedLog.syncDirectory(file.toAbsolutePath().getParent());
      };

  private final Deleter deleter;
  private final ArrayDeque<Path> queue = new ArrayDeque<>();
  private Thread worker;
  private Path failedFile;
  private Exception failure;
  private boolean closed;
  private long deleted;

  SegmentReaper(Deleter deleter) {
    this.deleter = deleter;
  }

  /**
   * Queues {@code files} for deletion after everything queued before them. Throws if an earlier
   * deletion failed.
   */
  synchronized void delete(List<Path> files) {
    checkFailed();
    if (closed) {
      throw new IllegalStateException("reaper is closed");
    }
    if (files.isEmpty()) {
      return;
    }
    queue.addAll(files);
    if (worker == null) {
      worker = Thread.ofPlatform().daemon().name("keel-segment-reaper").start(this::run);
    }
  }

  private void run() {
    while (true) {
      Path f;
      synchronized (this) {
        f = queue.peek();
        if (f == null) {
          worker = null;
          notifyAll();
          return;
        }
      }
      try {
        deleter.delete(f);
      } catch (IOException | RuntimeException e) {
        synchronized (this) {
          failedFile = f;
          failure = e;
          queue.clear();
          worker = null;
          notifyAll();
          return;
        }
      }
      synchronized (this) {
        queue.poll();
        deleted++;
      }
    }
  }

  /** Throws a {@link StorageException} if a deletion has failed. */
  synchronized void checkFailed() {
    if (failure != null) {
      throw new StorageException(
          "deleting " + failedFile + " failed: " + failure.getMessage(), failure);
    }
  }

  /** Waits until every queued file is deleted, then reports a failure if there was one. */
  synchronized void await() throws InterruptedException {
    while (worker != null) {
      wait();
    }
    checkFailed();
  }

  /** Files queued and not yet deleted, the one being deleted included. */
  synchronized int pending() {
    return queue.size();
  }

  /** Files deleted so far, each with one directory fsync. */
  synchronized long deleted() {
    return deleted;
  }

  /**
   * Stops taking work and waits for the queue to finish, so no deletion outlives the storage that
   * owns the directory. Reports a failure if there was one.
   */
  @Override
  public void close() {
    boolean interrupted = false;
    synchronized (this) {
      closed = true;
      while (worker != null) {
        try {
          wait();
        } catch (InterruptedException e) {
          interrupted = true;
        }
      }
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
    checkFailed();
  }
}
