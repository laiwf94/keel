package io.github.laiwf94.keel.client;

import java.util.Optional;

/**
 * A range of keys to read with {@link KeelClient#scan}: the keys that begin with {@code prefix} and
 * sort from {@code start} inclusive to {@code end} exclusive, by their UTF-8 bytes. Either bound
 * may be left out, so {@code Scan.prefix("app/")} reads every key under {@code app/}.
 *
 * @param limit entries per page, 1 to 10,000; a page also ends after about 4 MiB of data
 * @param keysOnly leave the values out
 * @param consistency {@code linearizable}, {@code lease} or {@code stale}, as for a single read
 */
public record Scan(
    String prefix,
    String start,
    Optional<String> end,
    int limit,
    boolean keysOnly,
    String consistency) {
  /** Entries per page unless set. */
  public static final int DEFAULT_LIMIT = 1000;

  /** The most entries the server returns in a page. */
  public static final int MAX_LIMIT = 10_000;

  public Scan {
    if (limit < 1 || limit > MAX_LIMIT) {
      throw new IllegalArgumentException("limit must be 1 to " + MAX_LIMIT);
    }
    if (end.isPresent() && end.get().isEmpty()) {
      throw new IllegalArgumentException("end must not be empty; leave it out instead");
    }
  }

  /** The keys that begin with {@code prefix}; the empty prefix is every key. */
  public static Scan prefix(String prefix) {
    return new Scan(prefix, "", Optional.empty(), DEFAULT_LIMIT, false, "linearizable");
  }

  /** The keys from {@code start} inclusive to {@code end} exclusive. */
  public static Scan range(String start, String end) {
    return new Scan("", start, Optional.of(end), DEFAULT_LIMIT, false, "linearizable");
  }

  /** Every key from {@code start} on. */
  public static Scan from(String start) {
    return new Scan("", start, Optional.empty(), DEFAULT_LIMIT, false, "linearizable");
  }

  public Scan withLimit(int limit) {
    return new Scan(prefix, start, end, limit, keysOnly, consistency);
  }

  public Scan withKeysOnly(boolean keysOnly) {
    return new Scan(prefix, start, end, limit, keysOnly, consistency);
  }

  public Scan withConsistency(String consistency) {
    return new Scan(prefix, start, end, limit, keysOnly, consistency);
  }
}
