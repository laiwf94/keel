package io.github.laiwf94.keel.kv;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Predicate;

/**
 * The recent history of changes to the store, shared by every watcher of one node.
 *
 * <p>The state machine appends the changes of each entry it applies, on the event loop, as one
 * {@link Batch} whose version is the entry's index. Batches are kept in a ring bounded both in
 * changes and in key and value bytes; once either bound is passed the oldest batches are dropped
 * and the {@link #horizon} moves past them. Every change at or after the horizon is held, so a
 * watcher can start or resume from any version from the horizon on, and one asking for an older
 * version is told it was compacted.
 *
 * <p>Watchers pull: each keeps its own cursor and calls {@link #poll} from its own thread. A poll
 * copies at most {@link #EXAMINE} batch references while holding the lock and filters them after
 * releasing it, so the event loop never waits for a watcher's filter or its network, and a watcher
 * that falls behind costs nothing but its cursor until the history it needs is dropped. What a poll
 * returns is bounded by the caller's limits, plus at most one batch, so each watcher's buffer is
 * bounded too. Values are the arrays the store holds; nothing is copied.
 *
 * <p>The history is local to a node and not part of snapshots: after a restore it starts again at
 * the snapshot's index.
 */
public final class WatchHub {
  /** One key written, or removed when {@link #deleted} is true. */
  public static final class Change {
    private final String key;
    private final byte[] value;

    /** A put of {@code value}, or a removal when it is null. */
    public Change(String key, byte[] value) {
      this.key = Objects.requireNonNull(key, "key");
      this.value = value;
    }

    public String key() {
      return key;
    }

    /**
     * The value written, which the store holds too: callers must not modify it. Null if removed.
     */
    public byte[] value() {
      return value;
    }

    public boolean deleted() {
      return value == null;
    }

    /** Bytes charged to the history: the key, the value and a fixed overhead for the objects. */
    long size() {
      return 2L * key.length() + (value == null ? 0 : value.length) + 64;
    }
  }

  /** The changes made by the entry at {@code version}, in the order they were applied. */
  public record Batch(long version, List<Change> changes) {}

  /** The outcome of a {@link #poll}. */
  public sealed interface Poll {}

  /**
   * Batches with changes that pass the filter, in version order, and the cursor to poll from next.
   * Both are empty or unchanged when nothing new arrived before the wait ran out. Every change
   * before {@code next} that passes the filter is in this result or an earlier one.
   */
  public record Changes(List<Batch> batches, long next) implements Poll {}

  /**
   * The changes from the requested version on are no longer held; the oldest held is {@code
   * horizon}.
   */
  public record Compacted(long horizon, long applied) implements Poll {}

  /** The hub was closed or the waiting thread interrupted. */
  public record Closed() implements Poll {}

  /** Batch references copied per lock hold, which bounds how long a poll holds the lock. */
  static final int EXAMINE = 1024;

  /** Changes held by default: enough for about a minute of writes at a thousand a second. */
  public static final int DEFAULT_MAX_CHANGES = 65_536;

  /** Key and value bytes held by default. */
  public static final long DEFAULT_MAX_BYTES = 16L << 20;

  private final int maxChanges;
  private final long maxBytes;
  private final ReentrantLock lock = new ReentrantLock();
  private final Condition appended = lock.newCondition();

  // Guarded by lock. The ring holds count batches starting at head, in version order.
  private Batch[] ring = new Batch[16];
  private int head;
  private int count;
  private long changes;
  private long bytes;
  private long horizon = 1;
  private long applied;
  // After a restore whose index is not known yet: polls wait, and the next entry sets the horizon.
  private boolean unknown;
  private boolean closed;
  private long dropped;

  public WatchHub(int maxChanges, long maxBytes) {
    if (maxChanges < 1 || maxBytes < 1) {
      throw new IllegalArgumentException("history limits must be positive");
    }
    this.maxChanges = maxChanges;
    this.maxBytes = maxBytes;
  }

  public WatchHub() {
    this(DEFAULT_MAX_CHANGES, DEFAULT_MAX_BYTES);
  }

  /** Records the changes of the entry at {@code version}; an empty list only moves the index. */
  void append(long version, List<Change> batch) {
    lock.lock();
    try {
      if (unknown || version <= applied) {
        // After a restore, or if entries were applied again (which a replica never does, but a
        // machine used on its own may): the history so far cannot be trusted to follow on.
        while (count > 0) {
          dropOldest();
        }
        unknown = false;
        horizon = version;
      }
      applied = version;
      if (!batch.isEmpty()) {
        if (count == ring.length) {
          grow();
        }
        ring[(head + count) % ring.length] = new Batch(version, batch);
        count++;
        changes += batch.size();
        for (Change c : batch) {
          bytes += c.size();
        }
        while (count > 0 && (changes > maxChanges || bytes > maxBytes)) {
          dropOldest();
        }
      }
      appended.signalAll();
    } finally {
      lock.unlock();
    }
  }

  /**
   * Forgets the history because the state was replaced. Until {@link #reset} gives the index of the
   * new state, polls wait, and the next entry recorded starts the history.
   */
  void forget() {
    lock.lock();
    try {
      while (count > 0) {
        dropOldest();
      }
      unknown = true;
    } finally {
      lock.unlock();
    }
  }

  /** Forgets the history: the state is now that of a snapshot taken at {@code index}. */
  void reset(long index) {
    lock.lock();
    try {
      while (count > 0) {
        dropOldest();
      }
      unknown = false;
      applied = index;
      horizon = index + 1;
      appended.signalAll();
    } finally {
      lock.unlock();
    }
  }

  private void grow() {
    // The ring never needs more slots than changes held, since every batch has at least one.
    Batch[] bigger = new Batch[(int) Math.min((long) ring.length * 2, maxChanges + 1L)];
    for (int i = 0; i < count; i++) {
      bigger[i] = ring[(head + i) % ring.length];
    }
    ring = bigger;
    head = 0;
  }

  private void dropOldest() {
    Batch b = ring[head];
    ring[head] = null;
    head = (head + 1) % ring.length;
    count--;
    changes -= b.changes().size();
    for (Change c : b.changes()) {
      bytes -= c.size();
    }
    horizon = b.version() + 1;
    dropped += b.changes().size();
  }

  /** Ends every poll, now and later, with {@link Closed}. */
  public void close() {
    lock.lock();
    try {
      closed = true;
      appended.signalAll();
    } finally {
      lock.unlock();
    }
  }

  /**
   * The changes from version {@code from} on whose keys pass {@code filter}. Waits up to {@code
   * wait} if the node has not applied {@code from} yet, then returns whatever there is, possibly
   * nothing. Stops at a batch boundary once the result holds {@code maxChanges} changes or {@code
   * maxBytes} of keys and values, so it never holds more than that plus one batch.
   */
  public Poll poll(
      long from, Predicate<String> filter, int maxChanges, long maxBytes, Duration wait) {
    if (from < 1 || maxChanges < 1 || maxBytes < 1) {
      throw new IllegalArgumentException("from and limits must be positive");
    }
    List<Batch> out = new ArrayList<>();
    long found = 0;
    long size = 0;
    long next = from;
    long deadline = System.nanoTime() + wait.toNanos();
    while (true) {
      Batch[] slice;
      int n;
      long upTo;
      lock.lock();
      try {
        while (!closed && (unknown || applied < next) && out.isEmpty()) {
          long left = deadline - System.nanoTime();
          if (left <= 0) {
            return new Changes(out, next);
          }
          appended.awaitNanos(left);
        }
        if (closed) {
          return new Closed();
        }
        if (unknown || (next < horizon && !out.isEmpty())) {
          return new Changes(out, next);
        }
        if (next < horizon) {
          return new Compacted(horizon, applied);
        }
        if (applied < next) {
          return new Changes(out, next);
        }
        int i = firstAtOrAfter(next);
        n = Math.min(count - i, EXAMINE);
        slice = new Batch[n];
        for (int k = 0; k < n; k++) {
          slice[k] = ring[(head + i + k) % ring.length];
        }
        // Without more batches to look at, everything up to the applied index has been seen.
        upTo = i + n < count ? ring[(head + i + n) % ring.length].version() : applied + 1;
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return new Closed();
      } finally {
        lock.unlock();
      }
      for (int k = 0; k < n; k++) {
        Batch b = slice[k];
        if (found >= maxChanges || size >= maxBytes) {
          return new Changes(out, b.version());
        }
        List<Change> matched = null;
        for (Change c : b.changes()) {
          if (filter.test(c.key())) {
            if (matched == null) {
              matched = new ArrayList<>(Math.min(b.changes().size(), 16));
            }
            matched.add(c);
            found++;
            size += c.key().length() + (c.value() == null ? 0 : c.value().length);
          }
        }
        if (matched != null) {
          out.add(
              matched.size() == b.changes().size()
                  ? b
                  : new Batch(b.version(), List.copyOf(matched)));
        }
      }
      next = upTo;
      if (!out.isEmpty() && (found >= maxChanges || size >= maxBytes)) {
        return new Changes(out, next);
      }
      if (n < EXAMINE) {
        // Everything applied has been looked at.
        if (!out.isEmpty() || System.nanoTime() - deadline >= 0) {
          return new Changes(out, next);
        }
      }
    }
  }

  /** The ring position of the first batch at or after {@code version}; {@code count} if none. */
  private int firstAtOrAfter(long version) {
    int lo = 0;
    int hi = count;
    while (lo < hi) {
      int mid = (lo + hi) >>> 1;
      if (ring[(head + mid) % ring.length].version() < version) {
        lo = mid + 1;
      } else {
        hi = mid;
      }
    }
    return lo;
  }

  /** The oldest version whose changes are all still held. */
  public long horizon() {
    lock.lock();
    try {
      return horizon;
    } finally {
      lock.unlock();
    }
  }

  /** The index of the last entry recorded. */
  public long applied() {
    lock.lock();
    try {
      return applied;
    } finally {
      lock.unlock();
    }
  }

  /** Changes held. */
  public long changes() {
    lock.lock();
    try {
      return changes;
    } finally {
      lock.unlock();
    }
  }

  /** Bytes charged for the changes held. */
  public long bytes() {
    lock.lock();
    try {
      return bytes;
    } finally {
      lock.unlock();
    }
  }

  /** Changes dropped from the history to keep it within its bounds. */
  public long dropped() {
    lock.lock();
    try {
      return dropped;
    } finally {
      lock.unlock();
    }
  }
}
