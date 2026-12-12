package io.github.laiwf94.keel.kv;

import io.github.laiwf94.keel.codec.ByteWriter;
import io.github.laiwf94.keel.codec.CodecException;
import io.github.laiwf94.keel.codec.StreamReader;
import io.github.laiwf94.keel.replica.StateMachine;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * The replicated key-value store, with client sessions for exactly-once writes (thesis section
 * 6.3).
 *
 * <p>A client registers once and then numbers its requests. The machine remembers, per session, the
 * highest sequence number applied and its result. A retry of that request returns the stored result
 * instead of applying again; anything older is refused as stale. Sessions expire after a period
 * without requests, measured with the leader timestamps carried in the log, never the local clock,
 * so every replica expires the same sessions at the same index.
 *
 * <p>Keys are kept sorted in {@link #KEY_ORDER}, the order of their UTF-8 bytes, so ranges and
 * prefixes can be read in order and in pages with {@link #scan}.
 *
 * <p>A key written with a time to live gets a deadline on the same replicated clock: the clock at
 * the write plus the TTL. Once the clock reaches the deadline the key is gone for every read and
 * write, at the same log index on every replica. Removing it from memory is separate and bounded:
 * an {@code EXPIRE} command, which the leader proposes when deadlines have passed, removes at most
 * the number of keys it names, earliest deadline first, so no single entry of the log takes long to
 * apply however many keys expire at once.
 *
 * <p>A transaction ({@code TXN}) checks all its clauses against the store before it, then applies
 * all its writes at its own index, or none of them, within one call to {@link #apply}. Nothing else
 * runs on the machine in between, so no reader sees part of it.
 *
 * <p>Every key an entry puts or removes is recorded, after the entry applies, in the {@link
 * WatchHub} for watchers, under the entry's index. Expired keys are recorded as removed by the
 * {@code EXPIRE} that removes them.
 */
public final class KvMachine implements StateMachine {
  /**
   * A stored value and its version, which is the log index of the write that set it. A value with a
   * deadline is an instance of a subclass, so keys without a TTL pay nothing for the field.
   */
  public static class Value {
    private final byte[] bytes;
    private final long version;

    Value(byte[] bytes, long version) {
      this.bytes = bytes;
      this.version = version;
    }

    /** The replicated time at which the key expires, or 0 if it does not. */
    public long expiresAt() {
      return 0;
    }

    /** The stored bytes. Callers must not modify them. */
    public byte[] bytes() {
      return bytes;
    }

    public long version() {
      return version;
    }
  }

  private static final class Expiring extends Value {
    private final long expiresAt;

    Expiring(byte[] bytes, long version, long expiresAt) {
      super(bytes, version);
      this.expiresAt = expiresAt;
    }

    @Override
    public long expiresAt() {
      return expiresAt;
    }
  }

  /** A key's deadline, in the order keys expire: by time, then by key. */
  private record Deadline(long at, String key) {}

  private static final Comparator<Deadline> DEADLINE_ORDER =
      Comparator.comparingLong(Deadline::at).thenComparing(Deadline::key, KvMachine::compareKeys);

  /** A key and its value, as returned by {@link #scan}. */
  public record Entry(String key, Value value) {}

  /**
   * One page of a {@link #scan}.
   *
   * @param more whether keys in the range follow the last entry; continue with that key as {@code
   *     after}
   */
  public record Page(List<Entry> entries, boolean more) {}

  /**
   * The keys {@code k} with {@code start <= k < end} that begin with {@code prefix}, in {@link
   * #KEY_ORDER}. An empty {@code end} is unbounded, an empty {@code start} or {@code prefix} puts
   * no limit on that side.
   */
  public record Range(String start, Optional<String> end, String prefix) {
    public Range {
      Objects.requireNonNull(start, "start");
      Objects.requireNonNull(end, "end");
      Objects.requireNonNull(prefix, "prefix");
    }

    /** Every key. */
    public static Range all() {
      return new Range("", Optional.empty(), "");
    }

    /** The keys that begin with {@code prefix}. */
    public static Range prefix(String prefix) {
      return new Range("", Optional.empty(), prefix);
    }

    /** The keys from {@code start} inclusive to {@code end} exclusive. */
    public static Range between(String start, Optional<String> end) {
      return new Range(start, end, "");
    }

    public boolean contains(String key) {
      return KEY_ORDER.compare(key, start) >= 0
          && (end.isEmpty() || KEY_ORDER.compare(key, end.get()) < 0)
          && key.startsWith(prefix);
    }
  }

  /**
   * Orders keys by their UTF-8 bytes, which is the order of their code points. {@link
   * String#compareTo} compares UTF-16 units instead, which puts characters above U+FFFF before
   * those from U+E000 to U+FFFF. A client that sorts the bytes of its keys gets the same order.
   */
  public static final Comparator<String> KEY_ORDER = KvMachine::compareKeys;

  static int compareKeys(String a, String b) {
    int n = Math.min(a.length(), b.length());
    for (int i = 0; i < n; i++) {
      int x = a.charAt(i);
      int y = b.charAt(i);
      if (x != y) {
        // Only where both units are at or above the surrogates can the two orders differ: move
        // U+E000..U+FFFF below the surrogates, which stand for code points above U+FFFF.
        if (x >= 0xD800 && y >= 0xD800) {
          x = x >= 0xE000 ? x - 0x800 : x + 0x2000;
          y = y >= 0xE000 ? y - 0x800 : y + 0x2000;
        }
        return x - y;
      }
    }
    return a.length() - b.length();
  }

  private static final class Session {
    long lastSeq;
    long lastActive;
    Result lastResult;

    Session(long lastSeq, long lastActive, Result lastResult) {
      this.lastSeq = lastSeq;
      this.lastActive = lastActive;
      this.lastResult = lastResult;
    }
  }

  private static final int MAX_SNAPSHOT_KEYS = 50_000_000;
  private static final int FLUSH = 64 << 10;

  private final long sessionTimeoutMs;
  private final int maxSessions;
  private final TreeMap<String, Value> data = new TreeMap<>(KEY_ORDER);
  // One entry for every stored key with a TTL, including keys whose deadline has passed and that
  // an EXPIRE has not removed yet.
  private final TreeSet<Deadline> deadlines = new TreeSet<>(DEADLINE_ORDER);
  // Access order: the first session is always the one used least recently. Because the clock
  // only moves forward, that is also the one that expires first.
  private final LinkedHashMap<Long, Session> sessions = new LinkedHashMap<>(16, 0.75f, true);
  private long clock;
  private final WatchHub watches;
  // The changes made by the entry being applied, handed to the watch history when it is done.
  private final List<WatchHub.Change> changed = new ArrayList<>();

  public KvMachine(long sessionTimeoutMs, int maxSessions) {
    this(sessionTimeoutMs, maxSessions, new WatchHub());
  }

  /** A machine that records its changes in {@code watches}. */
  public KvMachine(long sessionTimeoutMs, int maxSessions, WatchHub watches) {
    if (sessionTimeoutMs < 1 || maxSessions < 1) {
      throw new IllegalArgumentException("session limits must be positive");
    }
    this.sessionTimeoutMs = sessionTimeoutMs;
    this.maxSessions = maxSessions;
    this.watches = Objects.requireNonNull(watches, "watches");
  }

  /** The recent changes, for watchers. */
  public WatchHub watches() {
    return watches;
  }

  @Override
  public byte[] apply(long index, byte[] bytes) {
    Command c;
    try {
      c = Command.decode(bytes);
    } catch (CodecException e) {
      watches.append(index, List.of());
      return new Result(Result.Status.INVALID, 0).encode();
    }
    clock = Math.max(clock, c.timestamp());
    expireSessions();
    Result r = execute(index, c);
    watches.append(index, changed.isEmpty() ? List.of() : List.copyOf(changed));
    changed.clear();
    return r.encode();
  }

  @Override
  public void restored(long index) {
    watches.reset(index);
  }

  /** Notes for watchers that {@code key} was set to {@code value}, or removed when it is null. */
  private void changed(String key, byte[] value) {
    changed.add(new WatchHub.Change(key, value));
  }

  private Result execute(long index, Command c) {
    if (c.op() == Command.Op.EXPIRE) {
      return new Result(Result.Status.OK, removeExpired(c.maxExpired()));
    }
    if (c.op() == Command.Op.REGISTER) {
      sessions.put(index, new Session(0, clock, null));
      while (sessions.size() > maxSessions) {
        Iterator<Long> it = sessions.keySet().iterator();
        it.next();
        it.remove();
      }
      return new Result(Result.Status.OK, index);
    }
    Session s = null;
    if (c.clientId() != 0) {
      s = sessions.get(c.clientId());
      if (s == null) {
        return new Result(Result.Status.SESSION_EXPIRED, 0);
      }
      s.lastActive = clock;
      if (c.seq() == s.lastSeq) {
        return s.lastResult;
      }
      if (c.seq() < s.lastSeq) {
        return new Result(Result.Status.STALE, 0);
      }
    }
    Result r = write(index, c);
    if (s != null) {
      s.lastSeq = c.seq();
      s.lastResult = r;
    }
    return r;
  }

  private Result write(long index, Command c) {
    if (c.op() == Command.Op.TXN) {
      return txn(index, c);
    }
    Value stored = data.get(c.key());
    Value current = live(stored);
    long currentVersion = current == null ? 0 : current.version();
    if (c.expectedVersion() != Command.ANY_VERSION && c.expectedVersion() != currentVersion) {
      return new Result(Result.Status.CONFLICT, currentVersion);
    }
    if (stored != null && stored.expiresAt() != 0) {
      deadlines.remove(new Deadline(stored.expiresAt(), c.key()));
    }
    if (c.op() == Command.Op.DELETE) {
      if (data.remove(c.key()) != null) {
        changed(c.key(), null);
      }
      return new Result(Result.Status.OK, currentVersion);
    }
    changed(c.key(), c.value());
    if (c.op() == Command.Op.PUT_TTL) {
      // clock + ttl cannot overflow: the clock is a leader's wall-clock time in milliseconds and
      // the TTL at most ten years.
      long at = clock + c.ttlMs();
      data.put(c.key(), new Expiring(c.value(), index, at));
      deadlines.add(new Deadline(at, c.key()));
    } else {
      data.put(c.key(), new Value(c.value(), index));
    }
    return new Result(Result.Status.OK, index);
  }

  /**
   * Checks every clause against the store as it is, then applies every write at {@code index}. A
   * transaction's keys are distinct, so the order of its writes does not matter.
   */
  private Result txn(long index, Command c) {
    List<Command.Compare> compares = c.compares();
    for (int i = 0; i < compares.size(); i++) {
      if (!holds(compares.get(i))) {
        return new Result(Result.Status.COMPARE_FAILED, i);
      }
    }
    for (Command.Mutation m : c.mutations()) {
      Value stored = data.get(m.key());
      if (stored != null && stored.expiresAt() != 0) {
        deadlines.remove(new Deadline(stored.expiresAt(), m.key()));
      }
      if (m.delete()) {
        if (stored != null) {
          data.remove(m.key());
          changed(m.key(), null);
        }
        continue;
      }
      changed(m.key(), m.value());
      if (m.ttlMs() > 0) {
        long at = clock + m.ttlMs();
        data.put(m.key(), new Expiring(m.value(), index, at));
        deadlines.add(new Deadline(at, m.key()));
      } else {
        data.put(m.key(), new Value(m.value(), index));
      }
    }
    return new Result(Result.Status.OK, index);
  }

  private boolean holds(Command.Compare cmp) {
    Value current = live(data.get(cmp.key()));
    if (cmp.target() == Command.Target.VERSION) {
      long version = current == null ? 0 : current.version();
      return cmp.relation().holds(Long.compare(version, cmp.version()));
    }
    return current != null
        && cmp.relation().holds(Arrays.compareUnsigned(current.bytes(), cmp.value()));
  }

  /** {@code v} if it is present and its deadline, if any, is still ahead of the clock. */
  private Value live(Value v) {
    return v == null || v.expiresAt() == 0 || v.expiresAt() > clock ? v : null;
  }

  /** Removes up to {@code max} keys whose deadline has passed, earliest first; returns how many. */
  private int removeExpired(int max) {
    int removed = 0;
    while (removed < max && !deadlines.isEmpty() && deadlines.first().at() <= clock) {
      String key = deadlines.pollFirst().key();
      data.remove(key);
      changed(key, null);
      removed++;
    }
    return removed;
  }

  private void expireSessions() {
    Iterator<Session> it = sessions.values().iterator();
    while (it.hasNext()) {
      Session s = it.next();
      if (clock - s.lastActive <= sessionTimeoutMs) {
        break;
      }
      it.remove();
    }
  }

  /** The key's value, unless it is absent or has expired by the replicated clock. */
  public Optional<Value> get(String key) {
    return Optional.ofNullable(live(data.get(key)));
  }

  /** Keys held in memory, including expired keys that no {@code EXPIRE} has removed yet. */
  public int size() {
    return data.size();
  }

  /** Keys held in memory that have a TTL, whether or not it has run out. */
  public int expiringCount() {
    return deadlines.size();
  }

  /** The replicated clock: the latest leader timestamp applied, in milliseconds. */
  public long clock() {
    return clock;
  }

  /**
   * The earliest deadline of a key still held in memory, if any. Once it is at or before the
   * leader's clock, an {@code EXPIRE} has keys to remove.
   */
  public OptionalLong nextDeadline() {
    return deadlines.isEmpty() ? OptionalLong.empty() : OptionalLong.of(deadlines.first().at());
  }

  /**
   * Reads the keys in {@code range} in order, starting after {@code after} if given, up to {@code
   * limit} entries. A page also stops before an entry that would take the key and value bytes past
   * {@code maxBytes}, unless it is the first, so one page never holds more than one large value
   * beyond the budget. With {@code keysOnly}, values do not count against the budget. Entries share
   * the stored values; nothing is copied, so a page costs a few references per key. Expired keys
   * that are still held in memory are skipped.
   */
  public Page scan(
      Range range, Optional<String> after, int limit, long maxBytes, boolean keysOnly) {
    if (limit < 1 || maxBytes < 1) {
      throw new IllegalArgumentException("limit and maxBytes must be positive");
    }
    String from =
        KEY_ORDER.compare(range.prefix(), range.start()) > 0 ? range.prefix() : range.start();
    Iterator<Map.Entry<String, Value>> it;
    if (after.isPresent() && KEY_ORDER.compare(after.get(), from) >= 0) {
      it = data.tailMap(after.get(), false).entrySet().iterator();
    } else {
      it = data.tailMap(from, true).entrySet().iterator();
    }
    List<Entry> out = new ArrayList<>(Math.min(limit, 256));
    long bytes = 0;
    while (it.hasNext()) {
      Map.Entry<String, Value> e = it.next();
      if (!inRange(range, e.getKey())) {
        return new Page(out, false);
      }
      if (live(e.getValue()) == null) {
        continue;
      }
      long size = (long) e.getKey().length() + (keysOnly ? 0 : e.getValue().bytes().length);
      if (out.size() == limit || (!out.isEmpty() && bytes + size > maxBytes)) {
        return new Page(out, true);
      }
      out.add(new Entry(e.getKey(), e.getValue()));
      bytes += size;
    }
    return new Page(out, false);
  }

  /**
   * Whether a key at or after the range's first key is still in it. Keys with the prefix are
   * contiguous in key order, so the first key without it ends the range.
   */
  private static boolean inRange(Range range, String key) {
    return (range.end().isEmpty() || KEY_ORDER.compare(key, range.end().get()) < 0)
        && key.startsWith(range.prefix());
  }

  public int sessionCount() {
    return sessions.size();
  }

  /**
   * Writes the state as a stream: the clock, the keys in order, the sessions, then the deadlines of
   * keys with a TTL as key and time. Records are buffered and flushed every 64 KiB, so the
   * serialized state is never held in memory at once. The deadlines come last so that a snapshot
   * written before TTLs, which ends after the sessions, still restores.
   */
  @Override
  public void snapshot(OutputStream out) throws IOException {
    ByteWriter w = new ByteWriter(FLUSH + 1024);
    w.writeLong(clock);
    w.writeInt(data.size());
    for (Map.Entry<String, Value> e : data.entrySet()) {
      w.writeString(e.getKey()).writeBytes(e.getValue().bytes()).writeLong(e.getValue().version());
      if (w.size() >= FLUSH) {
        w.drainTo(out);
      }
    }
    w.writeInt(sessions.size());
    for (Map.Entry<Long, Session> e : sessions.entrySet()) {
      Session s = e.getValue();
      w.writeLong(e.getKey()).writeLong(s.lastSeq).writeLong(s.lastActive);
      w.writeBoolean(s.lastResult != null);
      if (s.lastResult != null) {
        s.lastResult.writeTo(w);
      }
      if (w.size() >= FLUSH) {
        w.drainTo(out);
      }
    }
    w.writeInt(deadlines.size());
    for (Deadline d : deadlines) {
      w.writeString(d.key()).writeLong(d.at());
      if (w.size() >= FLUSH) {
        w.drainTo(out);
      }
    }
    w.drainTo(out);
    out.flush();
  }

  /**
   * Reads a snapshot from a stream into new maps and swaps them in only once the whole stream has
   * read cleanly, so a corrupt or truncated snapshot leaves the state as it was.
   */
  @Override
  public void restore(InputStream in) throws IOException {
    StreamReader r = new StreamReader(in);
    long newClock = r.readNonNegativeLong();
    TreeMap<String, Value> newData = new TreeMap<>(KEY_ORDER);
    int n = r.readCount(MAX_SNAPSHOT_KEYS);
    for (int i = 0; i < n; i++) {
      String key = r.readString(Command.MAX_KEY_BYTES);
      byte[] value = r.readBytes(Command.MAX_VALUE_BYTES);
      newData.put(key, new Value(value, r.readNonNegativeLong()));
    }
    LinkedHashMap<Long, Session> newSessions = new LinkedHashMap<>(16, 0.75f, true);
    int m = r.readCount(maxSessions);
    for (int i = 0; i < m; i++) {
      long id = r.readNonNegativeLong();
      long seq = r.readNonNegativeLong();
      long active = r.readNonNegativeLong();
      Result last = r.readBoolean() ? Result.readFrom(r) : null;
      newSessions.put(id, new Session(seq, active, last));
    }
    TreeSet<Deadline> newDeadlines = new TreeSet<>(DEADLINE_ORDER);
    if (!r.atEnd()) {
      int d = r.readCount(newData.size());
      for (int i = 0; i < d; i++) {
        String key = r.readString(Command.MAX_KEY_BYTES);
        long at = r.readNonNegativeLong();
        Value v = newData.get(key);
        if (v == null || v.expiresAt() != 0) {
          throw new CodecException("deadline for a missing or repeated key");
        }
        newData.put(key, new Expiring(v.bytes(), v.version(), at));
        newDeadlines.add(new Deadline(at, key));
      }
    }
    r.expectEnd();
    watches.forget();
    clock = newClock;
    data.clear();
    data.putAll(newData);
    sessions.clear();
    sessions.putAll(newSessions);
    deadlines.clear();
    deadlines.addAll(newDeadlines);
  }
}
