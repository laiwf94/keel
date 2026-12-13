package io.github.laiwf94.keel.client;

import io.github.laiwf94.keel.obs.Json;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * A transaction for {@link KeelClient#txn}: conditions on keys' versions or values, and the puts
 * and deletes to apply, all at one log index, if every condition holds.
 *
 * <pre>{@code
 * TxnResult r = client.txn(Txn.create()
 *     .ifVersion("app/port", 2)
 *     .put("app/port", bytes("8081"))
 *     .put("app/build", bytes("12"), Duration.ofMinutes(1))
 *     .delete("app/color"));
 * }</pre>
 *
 * <p>The server checks the limits: at most 128 conditions and 128 writes, keys of at most 1 KiB and
 * 2 MiB of values in all, and no key written twice.
 */
public final class Txn {
  /** How a condition compares the key's version or value with the operand. */
  public enum Relation {
    EQUAL("equal"),
    NOT_EQUAL("not_equal"),
    LESS("less"),
    GREATER("greater");

    private final String wire;

    Relation(String wire) {
      this.wire = wire;
    }
  }

  private final List<Map<String, Object>> compares = new ArrayList<>();
  private final List<Map<String, Object>> puts = new ArrayList<>();
  private final List<Map<String, Object>> deletes = new ArrayList<>();

  private Txn() {}

  public static Txn create() {
    return new Txn();
  }

  /** The key's version equals {@code version}; 0 means the key is absent. */
  public Txn ifVersion(String key, long version) {
    return ifVersion(key, Relation.EQUAL, version);
  }

  /** The key's version, 0 if it is absent, compares with {@code version} by {@code relation}. */
  public Txn ifVersion(String key, Relation relation, long version) {
    if (version < 0) {
      throw new IllegalArgumentException("version must not be negative");
    }
    Map<String, Object> m = clause(key, relation);
    m.put("version", version);
    compares.add(m);
    return this;
  }

  /** The key's value equals {@code value}. */
  public Txn ifValue(String key, byte[] value) {
    return ifValue(key, Relation.EQUAL, value);
  }

  /**
   * The key's value compares with {@code value} by {@code relation}, byte by byte as unsigned. An
   * absent key fails every value comparison.
   */
  public Txn ifValue(String key, Relation relation, byte[] value) {
    Map<String, Object> m = clause(key, relation);
    m.put("value", Base64.getEncoder().encodeToString(value));
    compares.add(m);
    return this;
  }

  private static Map<String, Object> clause(String key, Relation relation) {
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("key", key(key));
    if (relation != Relation.EQUAL) {
      m.put("relation", relation.wire);
    }
    return m;
  }

  public Txn put(String key, byte[] value) {
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("key", key(key));
    m.put("value", Base64.getEncoder().encodeToString(value));
    puts.add(m);
    return this;
  }

  /** A put whose key expires {@code ttl} after the transaction applies. */
  public Txn put(String key, byte[] value, Duration ttl) {
    put(key, value);
    puts.get(puts.size() - 1).put("ttl_ms", ttlMillis(ttl));
    return this;
  }

  public Txn delete(String key) {
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("key", key(key));
    deletes.add(m);
    return this;
  }

  private static String key(String key) {
    if (key.isEmpty()) {
      throw new IllegalArgumentException("key must not be empty");
    }
    return key;
  }

  /** A TTL in whole milliseconds, at least one. */
  static long ttlMillis(Duration ttl) {
    if (ttl.isNegative() || ttl.compareTo(Duration.ofMillis(1)) < 0) {
      throw new IllegalArgumentException("ttl must be at least 1 ms");
    }
    try {
      return ttl.toMillis();
    } catch (ArithmeticException e) {
      throw new IllegalArgumentException("ttl too long", e);
    }
  }

  /** The body of {@code POST /v1/txn}. */
  byte[] json() {
    Map<String, Object> body = new LinkedHashMap<>();
    body.put("compares", compares);
    body.put("puts", puts);
    body.put("deletes", deletes);
    StringBuilder sb = new StringBuilder();
    Json.value(sb, body);
    return sb.toString().getBytes(StandardCharsets.UTF_8);
  }
}
