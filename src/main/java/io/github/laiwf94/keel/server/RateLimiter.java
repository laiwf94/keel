package io.github.laiwf94.keel.server;

import java.net.Inet4Address;
import java.net.InetAddress;
import java.util.HexFormat;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * Request rate limits for the client API, per client address and per bearer token, with the generic
 * cell rate algorithm (GCRA).
 *
 * <p>GCRA is a token bucket kept as one number per key: the theoretical arrival time ({@code tat}),
 * when the key's bucket would be full again. A rate of {@code r} requests a second and a burst of
 * {@code b} give an emission interval {@code T = 1/r} and a tolerance of {@code b * T}. A request
 * at time {@code now} is admitted when {@code max(tat, now) + T - now <= b * T}, and then moves
 * {@code tat} to {@code max(tat, now) + T}; otherwise it is refused and may try again once {@code
 * max(tat, now) + T - b * T} has passed, which is the {@code Retry-After} the API sends with 429. A
 * key whose {@code tat} is in the past has its full burst, exactly as if it had never been seen, so
 * it can be dropped from the table without changing any answer.
 *
 * <p>A request must pass both its client's and its token's limit. A request that its client admits
 * and its token refuses gives the client its slot back, so a client is never charged for a request
 * it was not served.
 *
 * <p>Memory is bounded. Keys whose bucket is full again are swept out at most once a second, by
 * whichever request first notices the second has passed. A table that holds {@code maxKeys} live
 * keys sends any new key to one shared overflow bucket of the same rate, so a flood of addresses
 * can slow down other new clients but cannot grow the table or get past the limit. IPv6 clients are
 * keyed by their /64 prefix, since one host usually holds a whole /64.
 */
public final class RateLimiter {
  /** Which limit refused a request. */
  public enum Scope {
    CLIENT,
    TOKEN;

    /** The value of the {@code scope} label on the metrics. */
    public String label() {
      return this == CLIENT ? "client" : "token";
    }
  }

  /**
   * A limit of {@code perSecond} requests a second on average with bursts of up to {@code burst}.
   */
  public record Rate(double perSecond, long burst) {
    /** Above this the emission interval would round to under a nanosecond. */
    static final double MAX_PER_SECOND = 1e9;

    public Rate {
      if (!(perSecond > 0 && perSecond <= MAX_PER_SECOND)) {
        throw new IllegalArgumentException(
            "a rate must be above 0 and at most 1e9 requests a second, not " + perSecond);
      }
      if (burst < 1 || burst > 1_000_000_000L) {
        throw new IllegalArgumentException("a burst must be 1 to 1e9 requests, not " + burst);
      }
    }

    /** A burst of one second's worth of requests, at least one. */
    public static Rate perSecond(double perSecond) {
      return new Rate(perSecond, Math.max(1, (long) Math.ceil(perSecond)));
    }

    long intervalNanos() {
      return Math.max(1, Math.round(1e9 / perSecond));
    }
  }

  /** The limits a node enforces; an empty one is not enforced. */
  public record Limits(Optional<Rate> perClient, Optional<Rate> perToken) {
    public static final Limits NONE = new Limits(Optional.empty(), Optional.empty());

    public boolean any() {
      return perClient.isPresent() || perToken.isPresent();
    }
  }

  /**
   * The answer to one request: admitted when {@link #admitted()}, otherwise refused by {@code
   * scope}'s limit with a wait of {@code retryAfterNanos} before the same request would pass.
   */
  public record Decision(Scope scope, long retryAfterNanos) {
    static final Decision ADMIT = new Decision(null, 0);

    public boolean admitted() {
      return scope == null;
    }

    /** The wait in whole seconds, rounded up and at least one, for {@code Retry-After}. */
    public long retryAfterSeconds() {
      return Math.max(1, (retryAfterNanos + 999_999_999L) / 1_000_000_000L);
    }

    /** The wait in whole milliseconds, rounded up and at least one. */
    public long retryAfterMillis() {
      return Math.max(1, (retryAfterNanos + 999_999L) / 1_000_000L);
    }
  }

  /** Live keys each table holds before new keys share the overflow bucket. */
  public static final int DEFAULT_MAX_KEYS = 65_536;

  static final long SWEEP_INTERVAL_NANOS = 1_000_000_000L;

  /** The key new clients or tokens share once their table is full. */
  static final String OVERFLOW = "*";

  /** One key's state. Read and written only inside the table's atomic compute calls. */
  private static final class Cell {
    long tat;

    Cell(long tat) {
      this.tat = tat;
    }
  }

  /** One scope's limit and keys. */
  private final class Table {
    final long interval;
    final long tolerance;
    final Map<String, Cell> cells = new ConcurrentHashMap<>();

    Table(Rate rate) {
      this.interval = rate.intervalNanos();
      this.tolerance = Math.multiplyExact(interval, rate.burst());
    }

    /** {@code key}, or the overflow key when {@code key} is new and the table is full. */
    String resolve(String key) {
      if (cells.size() >= maxKeys && !cells.containsKey(key)) {
        overflowed.incrementAndGet();
        return OVERFLOW;
      }
      return key;
    }

    /**
     * Admits and charges one request to {@code key}, from {@link #resolve}, or returns how long
     * until it would be admitted.
     */
    long acquire(String key, long now) {
      long[] wait = new long[1];
      cells.compute(
          key,
          (unused, c) -> {
            long start = c == null || c.tat - now < 0 ? now : c.tat;
            long next = start + interval;
            long over = next - now - tolerance;
            if (over > 0) {
              wait[0] = over;
              return c;
            }
            if (c == null) {
              return new Cell(next);
            }
            c.tat = next;
            return c;
          });
      return wait[0];
    }

    /** Gives back the slot {@link #acquire} charged {@code key}. */
    void refund(String key) {
      cells.computeIfPresent(
          key,
          (unused, c) -> {
            c.tat -= interval;
            return c;
          });
    }

    void sweep(long now) {
      for (String k : cells.keySet()) {
        cells.computeIfPresent(k, (unused, c) -> c.tat - now <= 0 ? null : c);
      }
    }
  }

  private final Table clients;
  private final Table tokens;
  private final LongSupplier nanoClock;
  private final int maxKeys;
  private final AtomicLong lastSweep;
  private final AtomicLong overflowed = new AtomicLong();

  /** Limits on the system's monotonic clock with {@link #DEFAULT_MAX_KEYS} keys per scope. */
  public RateLimiter(Limits limits) {
    this(limits, System::nanoTime, DEFAULT_MAX_KEYS);
  }

  RateLimiter(Limits limits, LongSupplier nanoClock, int maxKeys) {
    if (maxKeys < 1) {
      throw new IllegalArgumentException("maxKeys must be positive");
    }
    this.clients = limits.perClient().map(Table::new).orElse(null);
    this.tokens = limits.perToken().map(Table::new).orElse(null);
    this.nanoClock = nanoClock;
    this.maxKeys = maxKeys;
    this.lastSweep = new AtomicLong(nanoClock.getAsLong());
  }

  /** Whether any limit is enforced; when not, {@link #acquire} admits everything at no cost. */
  public boolean enabled() {
    return clients != null || tokens != null;
  }

  /**
   * Admits and charges one request from {@code client} with {@code token}, or says which limit
   * refused it and for how long. A refused request is not charged to either limit.
   *
   * @param token a key for the bearer token the request authenticated with, never the token itself;
   *     empty when it has none or the token limit should not apply
   */
  public Decision acquire(InetAddress client, Optional<String> token) {
    if (!enabled()) {
      return Decision.ADMIT;
    }
    long now = nanoClock.getAsLong();
    long last = lastSweep.get();
    if (now - last >= SWEEP_INTERVAL_NANOS && lastSweep.compareAndSet(last, now)) {
      sweep(now);
    }
    String clientKey = null;
    if (clients != null) {
      clientKey = clients.resolve(clientKey(client));
      long wait = clients.acquire(clientKey, now);
      if (wait > 0) {
        return new Decision(Scope.CLIENT, wait);
      }
    }
    if (tokens != null && token.isPresent()) {
      long wait = tokens.acquire(tokens.resolve(token.get()), now);
      if (wait > 0) {
        if (clientKey != null) {
          clients.refund(clientKey);
        }
        return new Decision(Scope.TOKEN, wait);
      }
    }
    return Decision.ADMIT;
  }

  /** Drops every key whose bucket is full again. */
  void sweep(long now) {
    if (clients != null) {
      clients.sweep(now);
    }
    if (tokens != null) {
      tokens.sweep(now);
    }
  }

  /** Keys held for {@code scope}, the overflow bucket included. */
  public int keys(Scope scope) {
    Table t = scope == Scope.CLIENT ? clients : tokens;
    return t == null ? 0 : t.cells.size();
  }

  /** Requests from new keys that went to the shared overflow bucket because a table was full. */
  public long overflowed() {
    return overflowed.get();
  }

  /**
   * The key for a client address: the address itself for IPv4, and the first 64 bits for IPv6,
   * which one host or one customer usually holds whole.
   */
  static String clientKey(InetAddress a) {
    // The JDK turns IPv4-mapped IPv6 addresses into Inet4Address, so those are keyed as IPv4.
    if (a instanceof Inet4Address) {
      return a.getHostAddress();
    }
    return HexFormat.of().formatHex(a.getAddress(), 0, 8) + "::/64";
  }
}
