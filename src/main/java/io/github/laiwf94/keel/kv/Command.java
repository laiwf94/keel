package io.github.laiwf94.keel.kv;

import io.github.laiwf94.keel.codec.ByteReader;
import io.github.laiwf94.keel.codec.ByteWriter;
import io.github.laiwf94.keel.codec.CodecException;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

/**
 * A write to the key-value store, as stored in the log. Every command carries the proposing
 * leader's wall-clock time so that all replicas expire client sessions and keys at the same log
 * position.
 *
 * <p>A put with a time to live is its own op, {@code PUT_TTL}, so the encoding of a plain {@code
 * PUT} is unchanged and logs written before TTLs still decode. {@code EXPIRE} carries no key: the
 * leader proposes it to move the replicated clock forward and remove up to {@link #maxExpired()}
 * expired keys.
 */
public final class Command {
  public enum Op {
    REGISTER(1),
    PUT(2),
    DELETE(3),
    PUT_TTL(4),
    EXPIRE(5);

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

  private final Op op;
  private final long timestamp;
  private final long clientId;
  private final long seq;
  private final String key;
  private final byte[] value;
  private final long expectedVersion;
  // For PUT_TTL the time to live in milliseconds; for EXPIRE the most keys to remove; else 0.
  private final long extra;

  private Command(
      Op op,
      long timestamp,
      long clientId,
      long seq,
      String key,
      byte[] value,
      long expectedVersion,
      long extra) {
    if (timestamp < 0 || clientId < 0 || seq < 0 || expectedVersion < ANY_VERSION) {
      throw new IllegalArgumentException("negative field");
    }
    if (clientId > 0 && seq == 0) {
      throw new IllegalArgumentException("a session request needs a sequence number");
    }
    if (op == Op.PUT_TTL && (extra < 1 || extra > MAX_TTL_MS)) {
      throw new IllegalArgumentException("ttl must be 1 to " + MAX_TTL_MS + " ms");
    }
    if (op == Op.EXPIRE && (extra < 1 || extra > MAX_EXPIRED_PER_COMMAND)) {
      throw new IllegalArgumentException(
          "an expiry sweep removes 1 to " + MAX_EXPIRED_PER_COMMAND + " keys");
    }
    if (op != Op.REGISTER && op != Op.EXPIRE) {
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

  public byte[] encode() {
    ByteWriter w = new ByteWriter(32 + key.length() + value.length);
    w.writeByte(op.code).writeLong(timestamp);
    if (op == Op.EXPIRE) {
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
    return w.toByteArray();
  }

  public static Command decode(byte[] bytes) {
    ByteReader r = new ByteReader(bytes);
    Op op = Op.fromCode(r.readByte());
    long ts = r.readLong();
    Command c;
    try {
      if (op == Op.REGISTER) {
        c = register(ts);
      } else if (op == Op.EXPIRE) {
        c = expire(ts, r.readInt());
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
    } catch (IllegalArgumentException e) {
      throw new CodecException(e.getMessage());
    }
    r.expectEnd();
    return c;
  }
}
