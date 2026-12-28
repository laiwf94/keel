package io.github.laiwf94.keel.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.client.KeelClient;
import io.github.laiwf94.keel.client.KeelException;
import io.github.laiwf94.keel.storage.DiskWatermark;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The week's promise, end to end on three server processes with the production tick: one noisy
 * client is held to its rate while the other clients keep the p99 they had without it, and a
 * filling disk stops writes without stopping the node.
 *
 * <p>{@link OverloadProcessTest} checks that the nodes' metrics, readiness and logs describe these
 * events. This test checks what clients get: the latency of well-behaved clients, measured from the
 * moment each request was due so that a stall cannot hide by delaying the next send, and what the
 * Java client reports while a node's disk is full.
 */
class NoisyNeighbourEndToEndTest {
  static final long MIB = 1L << 20;
  static final int RATE = 50;
  static final int BURST = 25;
  static final String[] QUIET_ADDRESSES = {"127.0.0.3", "127.0.0.4", "127.0.0.5", "127.0.0.6"};
  static final int QUIET_PER_SECOND = 25;
  static final Duration PHASE = Duration.ofSeconds(5);
  static final int NOISY_THREADS = 16;

  /** The puts the noisy client offers a second: twenty times its allowance. */
  static final int NOISY_PER_SECOND = 1000;

  /**
   * The size of each noisy put. Unlimited, a thousand of these a second are 16 MiB a second on the
   * leader's log and on each follower's link. Larger bodies would mostly measure this one machine
   * sending and receiving them: a refused body is still read off the connection (#101).
   */
  static final int NOISY_VALUE_BYTES = 16 << 10;

  /**
   * How far the quiet clients' p99 may rise with the noisy client on: to twice its value alone, or
   * by this much if that is more. The floor keeps a p99 of a few milliseconds from failing the test
   * on one scheduler hiccup on a shared CI runner. On a 4-core machine the quiet p99 was 4 to 5 ms
   * alone and 8 to 13 ms beside the limited noisy client; with no limit the noisy client got 18
   * times as many writes in and the quiet p99 reached 17 to 18 ms.
   */
  static final long P99_SLACK_MS = 25;

  static final long HIGH_MARGIN = 256 * MIB;
  static final long LOW_MARGIN = 128 * MIB;

  @TempDir Path tmp;

  @Test
  void aNoisyClientIsLimitedWhileOthersKeepTheirP99AndAFullDiskStopsWritesNotTheNode()
      throws Exception {
    long usable = Files.getFileStore(tmp).getUsableSpace();
    long highFree = usable - HIGH_MARGIN;
    long lowFree = usable - LOW_MARGIN;
    try (ProcessCluster c = new ProcessCluster(tmp, 3)) {
      c.extraArgs.addAll(
          List.of(
              // The production tick and snapshot interval: the ProcessCluster defaults snapshot
              // every
              // 200 entries, which would rewrite the noisy client's values over and over.
              "--tick-ms",
              "25",
              "--snapshot-every",
              "10000",
              "--client-rate",
              Integer.toString(RATE),
              "--client-burst",
              Integer.toString(BURST),
              "--disk-high-mark",
              Long.toString(highFree),
              "--disk-low-mark",
              Long.toString(lowFree)));
      c.startAll();
      String leader = c.leader();
      long term = c.status(leader).orElseThrow().term();

      noisyNeighbour(c, leader);
      fullDisk(c, leader, highFree);

      // Neither part cost the leader its term, and no node exited or failed a request internally.
      // The status requests come from 127.0.0.1, whose allowance the checks above may have spent,
      // so a 429 is waited out.
      AtomicReference<ProcessCluster.Status> status = new AtomicReference<>();
      await(
          c,
          () -> {
            status.set(c.status(leader).orElse(null));
            return status.get() != null;
          },
          leader + "'s status");
      assertEquals("leader", status.get().role(), "leadership moved" + c.logs());
      assertEquals(term, status.get().term(), "an election was held" + c.logs());
      for (String id : c.ports.keySet()) {
        assertTrue(c.procs.get(id).isAlive(), id + " exited" + c.logs());
        assertEquals(
            List.of(),
            OverloadProcessTest.logLines(c, id, "http_error"),
            id + " answered a request with an internal error");
      }
    }
  }

  /** Latencies in nanoseconds of every quiet put of one phase, and any that did not succeed. */
  record Phase(List<Long> latencies, List<String> failures) {
    long percentileMs(double p) {
      List<Long> sorted = new ArrayList<>(latencies);
      Collections.sort(sorted);
      int i = (int) Math.ceil(p * sorted.size()) - 1;
      return TimeUnit.NANOSECONDS.toMillis(sorted.get(Math.max(0, i)));
    }
  }

  /**
   * Each quiet client sends {@link #QUIET_PER_SECOND} puts a second on a fixed schedule from its
   * own address for {@link #PHASE}. A put's latency runs from when it was due to when its answer
   * arrived, so a put sent late because the one before it was slow counts the wait too.
   */
  static Phase quietPhase(List<HttpClient> quiet, URI leader, String tag) throws Exception {
    List<Long> latencies = Collections.synchronizedList(new ArrayList<>());
    List<String> failures = Collections.synchronizedList(new ArrayList<>());
    ExecutorService pool = Executors.newFixedThreadPool(quiet.size());
    List<Future<?>> runs = new ArrayList<>();
    long t0 = System.nanoTime();
    long interval = 1_000_000_000L / QUIET_PER_SECOND;
    long count = PHASE.toSeconds() * QUIET_PER_SECOND;
    for (int q = 0; q < quiet.size(); q++) {
      HttpClient http = quiet.get(q);
      // Spread the clients' schedules over the interval rather than sending in step.
      long offset = interval * q / quiet.size();
      int client = q;
      runs.add(
          pool.submit(
              () -> {
                for (int i = 0; i < count; i++) {
                  long due = t0 + offset + i * interval;
                  long wait = due - System.nanoTime();
                  if (wait > 0) {
                    TimeUnit.NANOSECONDS.sleep(wait);
                  }
                  String id = tag + "-" + client + "-" + i;
                  HttpResponse<String> r =
                      OverloadProcessTest.put(http, leader, tag + "/" + client + "/" + i, id);
                  latencies.add(System.nanoTime() - due);
                  if (r.statusCode() != 200) {
                    failures.add(id + ": " + r.statusCode() + " " + r.body());
                  }
                }
                return null;
              }));
    }
    for (Future<?> f : runs) {
      f.get(60, TimeUnit.SECONDS);
    }
    pool.shutdown();
    return new Phase(latencies, failures);
  }

  /**
   * The quiet clients run once alone and once beside a noisy client offering {@link
   * #NOISY_PER_SECOND} puts a second, twenty times its allowance, from {@link #NOISY_THREADS}
   * threads, ignoring every Retry-After. With the noisy client on, every quiet put still succeeds
   * and the quiet p99 stays within {@link #P99_SLACK_MS} or twice its value alone, while the noisy
   * client is held to the rate it was given.
   */
  void noisyNeighbour(ProcessCluster c, String leader) throws Exception {
    URI leaderUrl = c.url(leader);
    List<HttpClient> quiet = new ArrayList<>();
    for (String address : QUIET_ADDRESSES) {
      quiet.add(OverloadProcessTest.clientFrom(address));
    }
    HttpClient noisy = OverloadProcessTest.clientFrom("127.0.0.2");
    try {
      // Warm the connections, the JIT and the log before anything is measured.
      quietPhase(quiet, leaderUrl, "warm");

      Phase alone = quietPhase(quiet, leaderUrl, "alone");
      assertEquals(List.of(), alone.failures(), "quiet puts failed with no noisy client");

      byte[] noisyValue = new byte[NOISY_VALUE_BYTES];
      ThreadLocalRandom.current().nextBytes(noisyValue);
      AtomicBoolean stop = new AtomicBoolean();
      AtomicInteger noisyOk = new AtomicInteger();
      AtomicInteger noisyLimited = new AtomicInteger();
      List<String> noisyOther = Collections.synchronizedList(new ArrayList<>());
      ExecutorService pool = Executors.newFixedThreadPool(NOISY_THREADS);
      List<Future<?>> noisyRuns = new ArrayList<>();
      long t0 = System.nanoTime();
      for (int t = 0; t < NOISY_THREADS; t++) {
        int thread = t;
        noisyRuns.add(
            pool.submit(
                () -> {
                  // Each thread on a fixed schedule of its own. A thread that falls behind skips
                  // the sends it missed rather than catching up, so the offered rate is a ceiling.
                  long interval = 1_000_000_000L * NOISY_THREADS / NOISY_PER_SECOND;
                  long next = t0 + interval * thread / NOISY_THREADS;
                  for (int i = 0; !stop.get(); i++) {
                    long wait = next - System.nanoTime();
                    if (wait > 0) {
                      TimeUnit.NANOSECONDS.sleep(wait);
                    }
                    next = Math.max(next + interval, System.nanoTime());
                    String id = "noisy-" + thread + "-" + i;
                    HttpResponse<String> r =
                        noisy.send(
                            HttpRequest.newBuilder(
                                    leaderUrl.resolve("/v1/kv/noisy/" + thread + "/" + i))
                                .header("X-Request-Id", id)
                                .timeout(Duration.ofSeconds(10))
                                .PUT(HttpRequest.BodyPublishers.ofByteArray(noisyValue))
                                .build(),
                            HttpResponse.BodyHandlers.ofString());
                    switch (r.statusCode()) {
                      case 200 -> noisyOk.incrementAndGet();
                      case 429 -> noisyLimited.incrementAndGet();
                      default -> noisyOther.add(id + ": " + r.statusCode() + " " + r.body());
                    }
                  }
                  return null;
                }));
      }
      Phase withNoise;
      try {
        withNoise = quietPhase(quiet, leaderUrl, "noisy-on");
      } finally {
        stop.set(true);
        for (Future<?> f : noisyRuns) {
          f.get(30, TimeUnit.SECONDS);
        }
        pool.shutdown();
      }
      long elapsed = System.nanoTime() - t0;

      long aloneP50 = alone.percentileMs(0.50);
      long aloneP99 = alone.percentileMs(0.99);
      long noisyP50 = withNoise.percentileMs(0.50);
      long noisyP99 = withNoise.percentileMs(0.99);
      System.out.printf(
          "quiet clients, %d puts a phase: alone p50 %d ms p99 %d ms; beside the noisy client p50"
              + " %d ms p99 %d ms. Noisy client: %d admitted, %d refused with 429 in %d ms%n",
          withNoise.latencies().size(),
          aloneP50,
          aloneP99,
          noisyP50,
          noisyP99,
          noisyOk.get(),
          noisyLimited.get(),
          elapsed / 1_000_000);

      assertEquals(List.of(), withNoise.failures(), "the noisy client cost quiet puts");
      assertEquals(
          QUIET_ADDRESSES.length * PHASE.toSeconds() * QUIET_PER_SECOND,
          withNoise.latencies().size());
      long bound = Math.max(2 * aloneP99, aloneP99 + P99_SLACK_MS);
      assertTrue(
          noisyP99 <= bound,
          "quiet p99 rose from "
              + aloneP99
              + " ms alone to "
              + noisyP99
              + " ms beside the noisy client, over "
              + bound
              + " ms");
      // The noisy client got its rate and no more: GCRA admits the burst, one put per interval
      // since, and one for the interval in progress. Everything else was a 429.
      assertEquals(List.of(), noisyOther, "noisy puts answered with neither 200 nor 429");
      long most = BURST + elapsed * RATE / 1_000_000_000L + 1;
      assertTrue(noisyOk.get() >= BURST, noisyOk + " noisy puts admitted, under the burst");
      assertTrue(noisyOk.get() <= most, noisyOk + " noisy puts admitted, over " + most);
      assertTrue(
          noisyLimited.get() > 10 * noisyOk.get(),
          "the noisy client asked for far more than it got: " + noisyLimited + " refused");
    } finally {
      for (HttpClient h : quiet) {
        h.close();
      }
      noisy.close();
    }
  }

  /** What became of one write the Java client was asked to make. */
  record Outcome(long version, int status, boolean unknown, String error) {
    boolean acknowledged() {
      return status == 200;
    }
  }

  /** The write deleted while the disk is full, to show deletes still go through. */
  static final int DELETED = 1;

  static String key(int i) {
    return "disk/" + i;
  }

  static byte[] value(int i) {
    return ("value " + i).getBytes(StandardCharsets.UTF_8);
  }

  /**
   * A Java client writes steadily while the shared volume fills past the high mark and is freed
   * again. The client gets a definite refusal (507, outcome known) for every write while the disk
   * is full and an acknowledgement for every other; reads and deletes keep working; no node stops.
   * Afterwards every acknowledged write is on every node with its version, no refused write is
   * anywhere, and a follower restarted from its data directory still has all of it.
   */
  void fullDisk(ProcessCluster c, String leader, long highFree) throws Exception {
    Map<Integer, Outcome> outcomes = new ConcurrentHashMap<>();
    AtomicInteger acknowledged = new AtomicInteger();
    AtomicInteger refused = new AtomicInteger();
    AtomicBoolean stop = new AtomicBoolean();
    ExecutorService writerPool = Executors.newSingleThreadExecutor();
    Path filler = tmp.resolve("filler");
    try (KeelClient client = c.client()) {
      Future<?> writer =
          writerPool.submit(
              () -> {
                // About 30 writes a second, under the 127.0.0.1 address's limit.
                for (int i = 0; !stop.get(); i++) {
                  try {
                    long v = client.put(key(i), value(i));
                    outcomes.put(i, new Outcome(v, 200, false, ""));
                    acknowledged.incrementAndGet();
                  } catch (KeelException e) {
                    outcomes.put(i, new Outcome(0, e.status(), e.outcomeUnknown(), e.getMessage()));
                    if (e.status() == 507) {
                      refused.incrementAndGet();
                    }
                  }
                  Thread.sleep(33);
                }
                return null;
              });
      await(c, () -> acknowledged.get() >= 20, "writes before the disk fills");

      fill(filler, Files.getFileStore(tmp).getUsableSpace() - highFree + 64 * MIB);
      await(c, () -> refused.get() >= 20, "the client's writes refused for space");
      int ackedWhenFull = acknowledged.get();

      // The node is up: it serves linearizable reads of earlier writes, takes a delete, and says
      // it is ready, through the same client that is being refused.
      Optional<KeelClient.Versioned> first = client.get(key(0), "linearizable");
      assertTrue(first.isPresent(), "an acknowledged write is not readable");
      assertEquals("value 0", first.get().text());
      assertTrue(client.delete(key(DELETED)) > 0);
      for (String id : c.ports.keySet()) {
        assertTrue(c.procs.get(id).isAlive(), id + " exited with its disk full" + c.logs());
        Map<String, Object> ready = OverloadProcessTest.readyz(c, id);
        assertEquals(true, ready.get("ready"), id + ": " + ready);
        assertEquals(true, ((Map<?, ?>) ready.get("disk")).get("writes_refused"), id);
      }
      await(c, () -> refused.get() >= 40, "more writes refused while the disk stays full");
      assertTrue(
          acknowledged.get() <= ackedWhenFull + 1,
          "writes acknowledged while the disk was full: " + (acknowledged.get() - ackedWhenFull));

      Files.delete(filler);
      int ackedWhenFreed = acknowledged.get();
      await(c, () -> acknowledged.get() >= ackedWhenFreed + 20, "writes taken again");
      stop.set(true);
      writer.get(30, TimeUnit.SECONDS);
    } finally {
      stop.set(true);
      writerPool.shutdownNow();
      Files.deleteIfExists(filler);
    }

    List<String> unexpected = new ArrayList<>();
    for (Map.Entry<Integer, Outcome> e : outcomes.entrySet()) {
      Outcome o = e.getValue();
      boolean refusedForSpace =
          o.status() == 507 && !o.unknown() && o.error().contains(DiskWatermark.REFUSED);
      if (!o.acknowledged() && !refusedForSpace) {
        unexpected.add(e.getKey() + ": " + o);
      }
    }
    assertEquals(List.of(), unexpected, "writes that were neither acknowledged nor refused");
    System.out.printf(
        "full disk: %d writes acknowledged, %d refused with 507, none unknown%n",
        outcomes.values().stream().filter(Outcome::acknowledged).count(),
        outcomes.values().stream().filter(o -> o.status() == 507).count());

    // Restart a follower from its data directory, then check every node.
    String follower = c.ports.keySet().stream().filter(id -> !id.equals(leader)).findFirst().get();
    Process old = c.procs.get(follower);
    old.destroy();
    assertTrue(old.waitFor(30, TimeUnit.SECONDS), follower + " did not stop");
    c.launch(follower);
    for (String id : c.ports.keySet()) {
      checkNode(c, id, outcomes);
    }
  }

  /** Every acknowledged write is on {@code id} at its version, and no other write is. */
  static void checkNode(ProcessCluster c, String id, Map<Integer, Outcome> outcomes)
      throws Exception {
    try (KeelClient node =
        new KeelClient(
            new KeelClient.Options(
                List.of(c.url(id)),
                Optional.empty(),
                Duration.ofSeconds(1),
                Duration.ofSeconds(30)))) {
      for (Map.Entry<Integer, Outcome> e : outcomes.entrySet()) {
        int i = e.getKey();
        Optional<KeelClient.Versioned> got = node.get(key(i), "linearizable");
        if (e.getValue().acknowledged() && i != DELETED) {
          assertTrue(got.isPresent(), id + " lost acknowledged write " + i);
          assertEquals("value " + i, got.get().text(), id + ": " + key(i));
          assertEquals(e.getValue().version(), got.get().version(), id + ": " + key(i));
        } else {
          assertFalse(got.isPresent(), id + " holds " + key(i) + ", which was " + e.getValue());
        }
      }
    }
  }

  static void await(ProcessCluster c, OverloadProcessTest.Check check, String what)
      throws Exception {
    OverloadProcessTest.await(c, check, what);
  }

  static void fill(Path file, long bytes) throws Exception {
    DiskWatermarkApiTest.fill(file, bytes);
  }
}
