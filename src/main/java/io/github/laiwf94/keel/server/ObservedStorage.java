package io.github.laiwf94.keel.server;

import io.github.laiwf94.keel.obs.Metrics;
import io.github.laiwf94.keel.raft.Entry;
import io.github.laiwf94.keel.raft.HardState;
import io.github.laiwf94.keel.raft.Snapshot;
import io.github.laiwf94.keel.raft.SnapshotSink;
import io.github.laiwf94.keel.raft.Storage;
import java.util.List;

/**
 * Wraps a {@link Storage} and records how much it appends, how long each sync takes and how long
 * storing a snapshot and compacting the log behind it takes.
 */
final class ObservedStorage implements Storage {
  private final Storage inner;
  private final Metrics.Histogram syncSeconds;
  private final Metrics.Histogram snapshotSaveSeconds;
  private final Metrics.Counter appendedEntries;
  private final Metrics.Counter appendedBytes;
  private boolean dirty;

  ObservedStorage(Storage inner, Metrics metrics) {
    this.inner = inner;
    this.syncSeconds =
        metrics.histogram("keel_storage_sync_seconds", "Time to make a batch of writes durable.");
    this.snapshotSaveSeconds =
        metrics.histogram(
            "keel_storage_snapshot_save_seconds",
            "Time to store a finished snapshot and drop the log it covers.");
    this.appendedEntries =
        metrics.counter("keel_storage_appended_entries_total", "Log entries written to storage.");
    this.appendedBytes =
        metrics.counter(
            "keel_storage_appended_bytes_total", "Bytes of entry data written to the log.");
  }

  @Override
  public State load() {
    return inner.load();
  }

  @Override
  public void saveHardState(HardState state) {
    dirty = true;
    inner.saveHardState(state);
  }

  @Override
  public void append(List<Entry> entries) {
    dirty |= !entries.isEmpty();
    inner.append(entries);
    long bytes = 0;
    for (Entry e : entries) {
      bytes += e.data().length;
    }
    appendedEntries.add(entries.size());
    appendedBytes.add(bytes);
  }

  @Override
  public SnapshotSink beginSnapshot() {
    return inner.beginSnapshot();
  }

  @Override
  public void saveSnapshot(Snapshot snapshot, List<Entry> remaining) {
    long start = System.nanoTime();
    inner.saveSnapshot(snapshot, remaining);
    snapshotSaveSeconds.observeNanos(System.nanoTime() - start);
  }

  @Override
  public void sync() {
    if (!dirty) {
      return;
    }
    long start = System.nanoTime();
    inner.sync();
    syncSeconds.observeNanos(System.nanoTime() - start);
    dirty = false;
  }
}
