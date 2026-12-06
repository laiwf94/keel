package io.github.laiwf94.keel.kv;

import io.github.laiwf94.keel.codec.ByteWriter;
import io.github.laiwf94.keel.codec.CodecException;
import io.github.laiwf94.keel.codec.StreamReader;
import io.github.laiwf94.keel.replica.StateMachine;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;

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
 */
public final class KvMachine implements StateMachine {
  /** A stored value and its version, which is the log index of the write that set it. */
  public static final class Value {
    private final byte[] bytes;
    private final long version;

    Value(byte[] bytes, long version) {
      this.bytes = bytes;
      this.version = version;
    }

    /** The stored bytes. Callers must not modify them. */
    public byte[] bytes() {
      return bytes;
    }

    public long version() {
      return version;
    }
  }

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
  // Access order: the first session is always the one used least recently. Because the clock
  // only moves forward, that is also the one that expires first.
  private final LinkedHashMap<Long, Session> sessions = new LinkedHashMap<>(16, 0.75f, true);
  private long clock;

  public KvMachine(long sessionTimeoutMs, int maxSessions) {
    if (sessionTimeoutMs < 1 || maxSessions < 1) {
      throw new IllegalArgumentException("session limits must be positive");
    }
    this.sessionTimeoutMs = sessionTimeoutMs;
    this.maxSessions = maxSessions;
  }

  @Override
  public byte[] apply(long index, byte[] bytes) {
    Command c;
    try {
      c = Command.decode(bytes);
    } catch (CodecException e) {
      return new Result(Result.Status.INVALID, 0).encode();
    }
    clock = Math.max(clock, c.timestamp());
    expireSessions();
    return execute(index, c).encode();
  }

  private Result execute(long index, Command c) {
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
    Value current = data.get(c.key());
    long currentVersion = current == null ? 0 : current.version();
    if (c.expectedVersion() != Command.ANY_VERSION && c.expectedVersion() != currentVersion) {
      return new Result(Result.Status.CONFLICT, currentVersion);
    }
    if (c.op() == Command.Op.PUT) {
      data.put(c.key(), new Value(c.value(), index));
      return new Result(Result.Status.OK, index);
    }
    data.remove(c.key());
    return new Result(Result.Status.OK, currentVersion);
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

  public Optional<Value> get(String key) {
    return Optional.ofNullable(data.get(key));
  }

  public int size() {
    return data.size();
  }

  /**
   * Reads the keys in {@code range} in order, starting after {@code after} if given, up to {@code
   * limit} entries. A page also stops before an entry that would take the key and value bytes past
   * {@code maxBytes}, unless it is the first, so one page never holds more than one large value
   * beyond the budget. With {@code keysOnly}, values do not count against the budget. Entries share
   * the stored values; nothing is copied, so a page costs a few references per key.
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
   * Writes the state as a stream: the clock, the keys in order, then the sessions. Records are
   * buffered and flushed every 64 KiB, so the serialized state is never held in memory at once.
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
    r.expectEnd();
    clock = newClock;
    data.clear();
    data.putAll(newData);
    sessions.clear();
    sessions.putAll(newSessions);
  }
}
