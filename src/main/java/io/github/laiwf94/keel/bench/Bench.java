package io.github.laiwf94.keel.bench;

import io.github.laiwf94.keel.client.KeelClient;
import io.github.laiwf94.keel.client.KeelException;
import io.github.laiwf94.keel.obs.Json;
import java.io.PrintStream;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntFunction;

/**
 * Closed-loop load: a fixed number of clients, each sending its next request as soon as the last
 * one answers. A warmup period is run and discarded, then throughput and latency are measured over
 * a fixed window.
 */
public final class Bench {
  /** What each client does in a loop. */
  public enum Workload {
    WRITE,
    READ_LINEARIZABLE,
    READ_LEASE;

    String consistency() {
      return this == READ_LEASE ? "lease" : "linearizable";
    }
  }

  /** One measured run. */
  public record Result(
      Workload workload, int clients, long ops, long errors, Duration window, LatencyHistogram h) {
    public double opsPerSecond() {
      return ops / (window.toNanos() / 1e9);
    }
  }

  private Bench() {}

  /**
   * The settings with the endpoints rotated so that the client starts at endpoint {@code worker}
   * modulo their number. Giving worker {@code i} these spreads the workers evenly over every node,
   * so each node serves the reads of its own share; writes and lease reads sent to a follower are
   * still redirected to the leader.
   */
  public static KeelClient.Options spread(KeelClient.Options opts, int worker) {
    List<URI> eps = opts.endpoints();
    int first = Math.floorMod(worker, eps.size());
    List<URI> rotated = new ArrayList<>(eps.subList(first, eps.size()));
    rotated.addAll(eps.subList(0, first));
    return new KeelClient.Options(
        rotated, opts.token(), opts.requestTimeout(), opts.retryFor(), opts.tls());
  }

  /**
   * Runs one workload. {@code clients} makes a new client for each worker from its number, 0 to
   * {@code workers - 1}; the preload uses worker 0's. Each worker writes or reads keys {@code
   * bench-0 .. bench-(keys-1)} with values of {@code valueSize} bytes.
   */
  public static Result run(
      IntFunction<KeelClient> clients,
      Workload workload,
      int workers,
      int keys,
      int valueSize,
      Duration warmup,
      Duration measure)
      throws InterruptedException {
    byte[] value = new byte[valueSize];
    ThreadLocalRandom.current().nextBytes(value);
    if (workload != Workload.WRITE) {
      preload(clients, keys, value);
    }
    long start = System.nanoTime();
    long measureFrom = start + warmup.toNanos();
    long end = measureFrom + measure.toNanos();
    AtomicLong errors = new AtomicLong();
    List<LatencyHistogram> perThread = new ArrayList<>();
    List<Thread> threads = new ArrayList<>();
    for (int w = 0; w < workers; w++) {
      LatencyHistogram h = new LatencyHistogram();
      perThread.add(h);
      KeelClient k = clients.apply(w);
      threads.add(
          Thread.ofVirtual()
              .start(
                  () -> {
                    try (k) {
                      if (workload == Workload.WRITE) {
                        k.openSession();
                      }
                      ThreadLocalRandom r = ThreadLocalRandom.current();
                      while (true) {
                        long t0 = System.nanoTime();
                        if (t0 >= end) {
                          return;
                        }
                        String key = "bench-" + r.nextInt(keys);
                        try {
                          if (workload == Workload.WRITE) {
                            k.put(key, value);
                          } else {
                            k.get(key, workload.consistency());
                          }
                          long t1 = System.nanoTime();
                          if (t0 >= measureFrom && t1 <= end) {
                            h.record((t1 - t0) / 1_000);
                          }
                        } catch (KeelException e) {
                          if (t0 >= measureFrom) {
                            errors.incrementAndGet();
                          }
                        }
                      }
                    } catch (KeelException | InterruptedException e) {
                      errors.incrementAndGet();
                    }
                  }));
    }
    for (Thread t : threads) {
      t.join();
    }
    LatencyHistogram all = new LatencyHistogram();
    perThread.forEach(all::merge);
    return new Result(workload, workers, all.count(), errors.get(), measure, all);
  }

  private static void preload(IntFunction<KeelClient> clients, int keys, byte[] value)
      throws InterruptedException {
    try (KeelClient k = clients.apply(0)) {
      for (int i = 0; i < keys; i++) {
        try {
          k.put("bench-" + i, value);
        } catch (KeelException e) {
          throw new IllegalStateException("could not preload keys: " + e.getMessage(), e);
        }
      }
    }
  }

  public static String header() {
    return String.format(
        Locale.ROOT,
        "%-18s %7s %10s %9s %9s %9s %9s %7s",
        "workload",
        "clients",
        "ops/s",
        "p50 ms",
        "p99 ms",
        "p999 ms",
        "max ms",
        "errors");
  }

  public static String row(Result r) {
    return String.format(
        Locale.ROOT,
        "%-18s %7d %10.0f %9.2f %9.2f %9.2f %9.2f %7d",
        r.workload().name().toLowerCase(Locale.ROOT).replace('_', '-'),
        r.clients(),
        r.opsPerSecond(),
        r.h().percentile(50) / 1000.0,
        r.h().percentile(99) / 1000.0,
        r.h().percentile(99.9) / 1000.0,
        r.h().max() / 1000.0,
        r.errors());
  }

  /**
   * The results as a JSON array, one object per run, for scripts that collect and compare runs.
   * Every number is an integer: latencies are in microseconds, and the window in milliseconds.
   */
  public static String json(List<Result> results) {
    List<Object> runs = new ArrayList<>();
    for (Result r : results) {
      LinkedHashMap<String, Object> m = new LinkedHashMap<>();
      m.put("workload", r.workload().name().toLowerCase(Locale.ROOT).replace('_', '-'));
      m.put("clients", r.clients());
      m.put("ops", r.ops());
      m.put("errors", r.errors());
      m.put("window_ms", r.window().toMillis());
      m.put("ops_per_s", Math.round(r.opsPerSecond()));
      m.put("p50_us", r.h().percentile(50));
      m.put("p99_us", r.h().percentile(99));
      m.put("p999_us", r.h().percentile(99.9));
      m.put("max_us", r.h().max());
      runs.add(m);
    }
    StringBuilder sb = new StringBuilder();
    Json.value(sb, runs);
    return sb.toString();
  }

  public static void print(PrintStream out, List<Result> results) {
    out.println(header());
    results.forEach(r -> out.println(row(r)));
    out.flush();
  }
}
