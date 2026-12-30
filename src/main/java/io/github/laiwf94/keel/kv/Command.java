package io.github.laiwf94.keel.kv;

import io.github.laiwf94.keel.codec.ByteReader;
import io.github.laiwf94.keel.codec.ByteWriter;
import io.github.laiwf94.keel.codec.CodecException;
import io.github.laiwf94.keel.raft.Feature;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * A write to the key-value store, as stored in the log. Every command carries the proposing
 * leader's wall-clock time so that all replicas expire client sessions and keys at the same log
 * position.
 *
 * <p>A put with a time to live is its own op, {@code PUT_TTL}, so the encoding of a plain {@code
 * PUT} is unchanged and logs written before TTLs still decode. {@code EXPIRE} carries no key: the
 * leader proposes it to move the replicated clock forward and remove up to {@link #maxExpired()}
 * expired keys. {@code FEATURE} carries no key either: the leader proposes it to raise the
 * cluster's {@linkplain Feature feature version} once every member supports the new version, and
 * since the op itself is new in {@link Feature#FEATURE_VERSION}, it is proposed only then.
 *
 * <p>{@code TXN} is a transaction on several keys: a list of {@link Compare} clauses on the keys'
 * versions and values, and a list of {@link Mutation}s, puts and deletes, that apply together, all
 * at the entry's index, if every clause holds, and not at all otherwise.
 *
 * <p>A request in a session carries, besides its sequence number, {@link #acked()}: the highest
 * number below which the client has the answer to every request. The state machine forgets the
 * results it kept for those, so a client can have several requests in flight. The field is written
 * after everything else, and only when it is not {@code seq - 1}, which is what a request without
 * it means, so commands from clients with one request in flight and logs written before the field
 * still decode to the same thing.
 */
public final class Command {
  public enum Op {
    REGISTER(1),
    PUT(2),
    DELETE(3),
    PUT_TTL(4),
    EXPIRE(5),
    TXN(6),
    FEATURE(7);

    private final int code;

    Op(int code) {
      this.code = code;
    }

    static Op fromCode(int code) {
      for (Op op : values()) {
        if (op.code == code) {
          return op;
        }
      }
      throw new CodecException("unknown op " + code);
    }
  }

  /** {@code expectedVersion} that matches anything. */
  public static final long ANY_VERSION = -1;

  /** {@code expectedVersion} that matches only a key that does not exist. */
  public static final long ABSENT = 0;

  public static final int MAX_KEY_BYTES = 1024;
  public static final int MAX_VALUE_BYTES = 1 << 20;

  /** The longest time to live a key can have: ten years. */
  public static final long MAX_TTL_MS = 10L * 366 * 24 * 3600 * 1000;

  /** The most keys one {@code EXPIRE} may remove, so applying one stays short. */
  public static final int MAX_EXPIRED_PER_COMMAND = 10_000;

  /** The most compare clauses, and separately the most mutations, in one transaction. */
  public static final int MAX_TXN_ITEMS = 128;

  /**
   * The most value bytes one transaction may carry across its clauses and mutations: two values of
   * the largest size. With at most 256 keys of 1 KiB, an entry stays well under the log's 8 MiB
   * limit and applying it stays short.
   */
  public static final int MAX_TXN_BYTES = 2 << 20;

  /** What a {@link Compare} clause looks at. */
  public enum Target {
    /** The key's version: the log index of its last write, 0 if it is absent or has expired. */
    VERSION(1),
    /** The key's value, compared as unsigned bytes. An absent key has no value to compare. */
    VALUE(2);

    private final int code;

    Target(int code) {
      this.code = code;
    }

    static Target fromCode(int code) {
      for (Target t : values()) {
        if (t.code == code) {
          return t;
        }
      }
      throw new CodecException("unknown compare target " + code);
    }
  }

  /** How a {@link Compare} clause relates the key's current version or value to its operand. */
  public enum Relation {
    EQUAL(1),
    NOT_EQUAL(2),
    LESS(3),
    GREATER(4);

    private final int code;

    Relation(int code) {
      this.code = code;
    }

    static Relation fromCode(int code) {
      for (Relation r : values()) {
        if (r.code == code) {
          return r;
        }
      }
      throw new CodecException("unknown compare relation " + code);
    }

    /** Whether {@code cmp}, the sign of current compared with the operand, satisfies this. */
    public boolean holds(int cmp) {
      return switch (this) {
        case EQUAL -> cmp == 0;
        case NOT_EQUAL -> cmp != 0;
        case LESS -> cmp < 0;
        case GREATER -> cmp > 0;
      };
    }
  }

  /**
   * A condition of a transaction: the key's current version or value, related to {@code version} or
   * {@code value}. A clause on the value of an absent or expired key never holds, whatever the
   * relation, as in etcd; to require that a key is absent, compare its version with 0.
   *
   * <p>{@code version} is the operand of a {@code VERSION} clause and 0 for a {@code VALUE} clause;
   * {@code value} is the operand of a {@code VALUE} clause and empty for a {@code VERSION} clause.
   * Callers must not modify it.
   */
  public static final class Compare {
    private final String key;
    private final Target target;
    private final Relation relation;
    private final long version;
    private final byte[] value;

    public Compare(String key, Target target, Relation relation, long version, byte[] value) {
      validateKey(key);
      Objects.requireNonNull(target, "target");
      Objects.requireNonNull(relation, "relation");
      Objects.requireNonNull(value, "value");
      if (target == Target.VERSION && (version < 0 || value.length != 0)) {
        throw new IllegalArgumentException("a version clause takes a version of 0 or more");
      }
      if (target == Target.VALUE && version != 0) {
        throw new IllegalArgumentException("a value clause takes no version");
      }
      if (value.length > MAX_VALUE_BYTES) {
        throw new IllegalArgumentException("value larger than " + MAX_VALUE_BYTES + " bytes");
      }
      this.key = key;
      this.target = target;
      this.relation = relation;
      this.version = version;
      this.value = value;
    }

    public String key() {
      return key;
    }

    public Target target() {
      return target;
    }

    public Relation relation() {
      return relation;
    }

    public long version() {
      return version;
    }

    public byte[] value() {
      return value;
    }

    public static Compare version(String key, Relation relation, long version) {
      return new Compare(key, Target.VERSION, relation, version, new byte[0]);
    }

    public static Compare value(String key, Relation relation, byte[] value) {
      return new Compare(key, Target.VALUE, relation, 0, value);
    }

    @Override
    public boolean equals(Object o) {
      return o instanceof Compare c
          && key.equals(c.key)
          && target == c.target
          && relation == c.relation
          && version == c.version
          && Arrays.equals(value, c.value);
    }

    @Override
    public int hashCode() {
      return Objects.hash(key, target, relation, version, Arrays.hashCode(value));
    }

    @Override
    public String toString() {
      return "Compare[" + key + " " + target + " " + relation + " " + version + "]";
    }
  }

  /**
   * A write in a transaction: a put, with a time to live when {@code ttlMs} is above 0, or a
   * delete, whose value is empty. Deleting an absent key does nothing. Callers must not modify the
   * value.
   */
  public static final class Mutation {
    private final String key;
    private final boolean delete;
    private final byte[] value;
    private final long ttlMs;

    public Mutation(String key, boolean delete, byte[] value, long ttlMs) {
      validateKey(key);
      Objects.requireNonNull(value, "value");
      if (value.length > MAX_VALUE_BYTES) {
        throw new IllegalArgumentException("value larger than " + MAX_VALUE_BYTES + " bytes");
      }
      if (ttlMs < 0 || ttlMs > MAX_TTL_MS) {
        throw new IllegalArgumentException("ttl must be 1 to " + MAX_TTL_MS + " ms");
      }
      if (delete && (value.length != 0 || ttlMs != 0)) {
        throw new IllegalArgumentException("a delete takes no value or ttl");
      }
      this.key = key;
      this.delete = delete;
      this.value = value;
      this.ttlMs = ttlMs;
    }

    public String key() {
      return key;
    }

    public boolean delete() {
      return delete;
    }

    public byte[] value() {
      return value;
    }

    /** The time to live of a put in milliseconds, or 0 if the key does not expire. */
    public long ttlMs() {
      return ttlMs;
    }

    public static Mutation put(String key, byte[] value) {
      return new Mutation(key, false, value, 0);
    }

    /** A put whose key expires {@code ttlMs} after the replicated clock when it applies. */
    public static Mutation putWithTtl(String key, byte[] value, long ttlMs) {
      if (ttlMs < 1) {
        throw new IllegalArgumentException("ttl must be 1 to " + MAX_TTL_MS + " ms");
      }
      return new Mutation(key, false, value, ttlMs);
    }

    public static Mutation delete(String key) {
      return new Mutation(key, true, new byte[0], 0);
    }

    @Override
    public boolean equals(Object o) {
      return o instanceof Mutation m
          && key.equals(m.key)
          && delete == m.delete
          && ttlMs == m.ttlMs
          && Arrays.equals(value, m.value);
    }

    @Override
    public int hashCode() {
      return Objects.hash(key, delete, ttlMs, Arrays.hashCode(value));
    }

    @Override
    public String toString() {
      return "Mutation[" + (delete ? "delete " : "put ") + key + " ttl=" + ttlMs + "]";
    }
  }

  // Mutation kinds in the encoding of a TXN.
  private static final int M_PUT = 1;
  private static final int M_PUT_TTL = 2;
  private static final int M_DELETE = 3;

  private final Op op;
  private final long timestamp;
  private final long clientId;
  private final long seq;
  private final String key;
  private final byte[] value;
  private final long expectedVersion;
  // For PUT_TTL the time to live in milliseconds; for EXPIRE the most keys to remove; for FEATURE
  // the feature version; else 0.
  private final long extra;
  // For TXN the clauses and the writes; empty for every other op.
  private final List<Compare> compares;
  private final List<Mutation> mutations;
  private final long acked;

  private Command(
      Op op,
      long timestamp,
      long clientId,
      long seq,
      String key,
      byte[] value,
      long expectedVersion,
      long extra) {
    this(
        op,
        timestamp,
        clientId,
        seq,
        key,
        value,
        expectedVersion,
        extra,
        List.of(),
        List.of(),
        clientId > 0 ? seq - 1 : 0);
  }

  private Command(
      Op op,
      long timestamp,
      long clientId,
      long seq,
      String key,
      byte[] value,
      long expectedVersion,
      long extra,
      List<Compare> compares,
      List<Mutation> mutations,
      long acked) {
    if (timestamp < 0 || clientId < 0 || seq < 0 || expectedVersion < ANY_VERSION) {
      throw new IllegalArgumentException("negative field");
    }
    if (clientId > 0 && seq == 0) {
      throw new IllegalArgumentException("a session request needs a sequence number");
    }
    if (clientId > 0 ? acked < 0 || acked >= seq : acked != 0) {
      throw new IllegalArgumentException("acked must be below the sequence number");
    }
    if (op == Op.PUT_TTL && (extra < 1 || extra > MAX_TTL_MS)) {
      throw new IllegalArgumentException("ttl must be 1 to " + MAX_TTL_MS + " ms");
    }
    if (op == Op.EXPIRE && (extra < 1 || extra > MAX_EXPIRED_PER_COMMAND)) {
      throw new IllegalArgumentException(
          "an expiry sweep removes 1 to " + MAX_EXPIRED_PER_COMMAND + " keys");
    }
    if (op == Op.FEATURE
        && (extra < Feature.FEATURE_VERSION.version() || extra > Integer.MAX_VALUE)) {
      throw new IllegalArgumentException(
          "a feature version command raises the version to "
              + Feature.FEATURE_VERSION.version()
              + " or more");
    }
    if (op == Op.TXN) {
      validateTxn(compares, mutations);
    } else if (op != Op.REGISTER && op != Op.EXPIRE && op != Op.FEATURE) {
      validateKey(key);
    }
    if (value.length > MAX_VALUE_BYTES) {
      throw new IllegalArgumentException("value larger than " + MAX_VALUE_BYTES + " bytes");
    }
    this.op = op;
    this.timestamp = timestamp;
    this.clientId = clientId;
    this.seq = seq;
    this.key = key;
    this.value = value;
    this.expectedVersion = expectedVersion;
    this.extra = extra;
    this.compares = compares;
    this.mutations = mutations;
    this.acked = acked;
  }

  private static void validateTxn(List<Compare> compares, List<Mutation> mutations) {
    if (compares.size() > MAX_TXN_ITEMS || mutations.size() > MAX_TXN_ITEMS) {
      throw new IllegalArgumentException(
          "a transaction has at most "
              + MAX_TXN_ITEMS
              + " compares and "
              + MAX_TXN_ITEMS
              + " writes");
    }
    long bytes = 0;
    for (Compare c : compares) {
      bytes += c.value().length;
    }
    Set<String> written = new HashSet<>();
    for (Mutation m : mutations) {
      if (!written.add(m.key())) {
        throw new IllegalArgumentException("a transaction writes key " + m.key() + " twice");
      }
      bytes += m.value().length;
    }
    if (bytes > MAX_TXN_BYTES) {
      throw new IllegalArgumentException(
          "a transaction carries more than " + MAX_TXN_BYTES + " bytes of values");
    }
  }

  /** Throws if the key is empty, too long or contains control characters. */
  public static String validateKey(String key) {
    Objects.requireNonNull(key, "key");
    int bytes = key.getBytes(StandardCharsets.UTF_8).length;
    if (bytes == 0 || bytes > MAX_KEY_BYTES) {
      throw new IllegalArgumentException("key must be 1 to " + MAX_KEY_BYTES + " bytes");
    }
    for (int i = 0; i < key.length(); i++) {
      if (Character.isISOControl(key.charAt(i))) {
        throw new IllegalArgumentException("key contains a control character");
      }
    }
    return key;
  }

  public static Command register(long timestamp) {
    return new Command(Op.REGISTER, timestamp, 0, 0, "", new byte[0], ANY_VERSION, 0);
  }

  public static Command put(
      long timestamp, long clientId, long seq, String key, byte[] value, long expectedVersion) {
    return new Command(Op.PUT, timestamp, clientId, seq, key, value, expectedVersion, 0);
  }

  /**
   * A put whose key expires {@code ttlMs} after the replicated clock at the time it is applied,
   * which is at least {@code timestamp}. Writing the key again replaces its expiry.
   */
  public static Command putWithTtl(
      long timestamp,
      long clientId,
      long seq,
      String key,
      byte[] value,
      long expectedVersion,
      long ttlMs) {
    return new Command(Op.PUT_TTL, timestamp, clientId, seq, key, value, expectedVersion, ttlMs);
  }

  public static Command delete(
      long timestamp, long clientId, long seq, String key, long expectedVersion) {
    return new Command(Op.DELETE, timestamp, clientId, seq, key, new byte[0], expectedVersion, 0);
  }

  /**
   * Moves the replicated clock to at least {@code timestamp} and removes up to {@code maxKeys} keys
   * that have expired by then, earliest deadline first.
   */
  public static Command expire(long timestamp, int maxKeys) {
    return new Command(Op.EXPIRE, timestamp, 0, 0, "", new byte[0], ANY_VERSION, maxKeys);
  }

  /**
   * Raises the cluster's feature version to {@code version}, which must be at least {@link
   * Feature#FEATURE_VERSION}. Applying it never lowers the version.
   */
  public static Command feature(long timestamp, int version) {
    return new Command(Op.FEATURE, timestamp, 0, 0, "", new byte[0], ANY_VERSION, version);
  }

  /**
   * A transaction: if every clause in {@code compares} holds, every write in {@code mutations}
   * applies, all at this entry's index; otherwise nothing changes. A key may be written at most
   * once. Clauses see the store as it was before the transaction.
   */
  public static Command txn(
      long timestamp, long clientId, long seq, List<Compare> compares, List<Mutation> mutations) {
    return new Command(
        Op.TXN,
        timestamp,
        clientId,
        seq,
        "",
        new byte[0],
        ANY_VERSION,
        0,
        List.copyOf(compares),
        List.copyOf(mutations),
        clientId > 0 ? seq - 1 : 0);
  }

  /**
   * This request, saying that the client has the answer to every request of its session numbered
   * {@code acked} or lower. It must be below the sequence number; without it a request means {@code
   * seq - 1}.
   */
  public Command withAcked(long acked) {
    if (clientId == 0) {
      throw new IllegalArgumentException("only a session request acknowledges answers");
    }
    return new Command(
        op,
        timestamp,
        clientId,
        seq,
        key,
        value,
        expectedVersion,
        extra,
        compares,
        mutations,
        acked);
  }

  public Op op() {
    return op;
  }

  public long timestamp() {
    return timestamp;
  }

  public long clientId() {
    return clientId;
  }

  public long seq() {
    return seq;
  }

  /**
   * The highest sequence number at and below which the client has the answer to every request of
   * its session: {@code seq - 1} unless set with {@link #withAcked}, and 0 outside a session.
   */
  public long acked() {
    return acked;
  }

  public String key() {
    return key;
  }

  /** The value to write. Callers must not modify it. */
  public byte[] value() {
    return value;
  }

  public long expectedVersion() {
    return expectedVersion;
  }

  /** The time to live of a {@code PUT_TTL} in milliseconds; 0 for every other op. */
  public long ttlMs() {
    return op == Op.PUT_TTL ? extra : 0;
  }

  /** The most keys an {@code EXPIRE} removes; 0 for every other op. */
  public int maxExpired() {
    return op == Op.EXPIRE ? (int) extra : 0;
  }

  /** The feature version a {@code FEATURE} raises the cluster to; 0 for every other op. */
  public int featureVersion() {
    return op == Op.FEATURE ? (int) extra : 0;
  }

  /** The clauses of a {@code TXN}; empty for every other op. */
  public List<Compare> compares() {
    return compares;
  }

  /** The writes of a {@code TXN}; empty for every other op. */
  public List<Mutation> mutations() {
    return mutations;
  }

  public byte[] encode() {
    ByteWriter w = new ByteWriter(32 + key.length() + value.length);
    w.writeByte(op.code).writeLong(timestamp);
    if (op == Op.TXN) {
      encodeTxn(w);
    } else if (op == Op.EXPIRE || op == Op.FEATURE) {
      w.writeInt((int) extra);
    } else if (op != Op.REGISTER) {
      w.writeLong(clientId).writeLong(seq).writeString(key).writeLong(expectedVersion);
      if (op == Op.PUT_TTL) {
        w.writeLong(extra);
      }
      if (op == Op.PUT || op == Op.PUT_TTL) {
        w.writeBytes(value);
      }
    }
    if (clientId > 0 && acked != seq - 1) {
      w.writeLong(acked);
    }
    return w.toByteArray();
  }

  private void encodeTxn(ByteWriter w) {
    w.writeLong(clientId).writeLong(seq).writeInt(compares.size());
    for (Compare c : compares) {
      w.writeString(c.key()).writeByte(c.target().code).writeByte(c.relation().code);
      if (c.target() == Target.VERSION) {
        w.writeLong(c.version());
      } else {
        w.writeBytes(c.value());
      }
    }
    w.writeInt(mutations.size());
    for (Mutation m : mutations) {
      if (m.delete()) {
        w.writeByte(M_DELETE).writeString(m.key());
      } else if (m.ttlMs() > 0) {
        w.writeByte(M_PUT_TTL).writeString(m.key()).writeLong(m.ttlMs()).writeBytes(m.value());
      } else {
        w.writeByte(M_PUT).writeString(m.key()).writeBytes(m.value());
      }
    }
  }

  private static Command decodeTxn(long ts, ByteReader r) {
    long client = r.readLong();
    long seq = r.readLong();
    int nc = r.readCount(MAX_TXN_ITEMS);
    List<Compare> compares = new ArrayList<>(nc);
    for (int i = 0; i < nc; i++) {
      String key = r.readString(MAX_KEY_BYTES);
      Target target = Target.fromCode(r.readByte());
      Relation relation = Relation.fromCode(r.readByte());
      compares.add(
          target == Target.VERSION
              ? Compare.version(key, relation, r.readLong())
              : Compare.value(key, relation, r.readBytes(MAX_VALUE_BYTES)));
    }
    int nm = r.readCount(MAX_TXN_ITEMS);
    List<Mutation> mutations = new ArrayList<>(nm);
    for (int i = 0; i < nm; i++) {
      int kind = r.readByte();
      String key = r.readString(MAX_KEY_BYTES);
      mutations.add(
          switch (kind) {
            case M_PUT -> Mutation.put(key, r.readBytes(MAX_VALUE_BYTES));
            case M_PUT_TTL -> {
              long ttl = r.readLong();
              yield Mutation.putWithTtl(key, r.readBytes(MAX_VALUE_BYTES), ttl);
            }
            case M_DELETE -> Mutation.delete(key);
            default -> throw new CodecException("unknown mutation " + kind);
          });
    }
    return txn(ts, client, seq, compares, mutations);
  }

  public static Command decode(byte[] bytes) {
    ByteReader r = new ByteReader(bytes);
    Op op = Op.fromCode(r.readByte());
    long ts = r.readLong();
    Command c;
    try {
      if (op == Op.REGISTER) {
        c = register(ts);
      } else if (op == Op.TXN) {
        c = decodeTxn(ts, r);
      } else if (op == Op.EXPIRE) {
        c = expire(ts, r.readInt());
      } else if (op == Op.FEATURE) {
        c = feature(ts, r.readInt());
      } else {
        long client = r.readLong();
        long seq = r.readLong();
        String key = r.readString(MAX_KEY_BYTES);
        long expected = r.readLong();
        c =
            switch (op) {
              case PUT -> put(ts, client, seq, key, r.readBytes(MAX_VALUE_BYTES), expected);
              case PUT_TTL -> {
                long ttl = r.readLong();
                yield putWithTtl(ts, client, seq, key, r.readBytes(MAX_VALUE_BYTES), expected, ttl);
              }
              default -> delete(ts, client, seq, key, expected);
            };
      }
      if (r.remaining() > 0 && c.clientId() > 0) {
        long acked = r.readLong();
        if (acked == c.seq() - 1) {
          throw new CodecException("acked written though it is the default");
        }
        c = c.withAcked(acked);
      }
    } catch (IllegalArgumentException e) {
      throw new CodecException(e.getMessage());
    }
    r.expectEnd();
    return c;
  }
}
