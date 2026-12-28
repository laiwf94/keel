package io.github.laiwf94.keel.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.codec.JsonReader;
import io.github.laiwf94.keel.storage.DiskWatermark;
import java.io.IOException;
import java.net.InetAddress;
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
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Overload, a stalled follower and a filling disk on three real server processes, checked from the
 * outside only: what clients get back, what {@code /metrics} and {@code /readyz} say, and what each
 * node wrote to its log.
 *
 * <p>The nodes limit each client address to {@link #RATE} requests a second. A noisy client on
 * 127.0.0.2 sends puts from {@link #NOISY_THREADS} threads as fast as it can while a quiet client
 * on 127.0.0.3 sends {@link #QUIET_PER_SECOND} a second: every quiet put must succeed, the noisy
 * client must be held to its rate, and the nodes' 429 counters must add up to exactly the 429s the
 * noisy client saw. Then one follower is stopped with SIGSTOP and the leader must call it slow and
 * then caught up once it runs again. Then the shared volume is filled past the high disk mark: puts
 * must get 507 on every attempt while deletes and reads still work and no node exits, and puts must
 * be taken again once the space is freed. Each step must leave its trace in the logs.
 */
class OverloadProcessTest {
  static final long MIB = 1L << 20;
  static final int RATE = 40;
  static final int BURST = 20;
  static final int NOISY_THREADS = 8;
  static final int QUIET_PER_SECOND = 10;
  static final Duration OVERLOAD = Duration.ofSeconds(3);
  static final int SLOW_FOLLOWER_MS = 300;
  // As in DiskWatermarkApiTest: the high mark this far under the space left at the start, the low
  // mark half as far, which leaves room for the nodes' own files and other writers on the volume.
  static final long HIGH_MARGIN = 256 * MIB;
  static final long LOW_MARGIN = 128 * MIB;

  @TempDir Path tmp;

  /** A client whose connections come from {@code address}, following redirects to the leader. */
  static HttpClient clientFrom(String address) throws IOException {
    return HttpClient.newBuilder()
        .localAddress(InetAddress.getByName(address))
        .version(HttpClient.Version.HTTP_1_1)
        .followRedirects(HttpClient.Redirect.NORMAL)
        .connectTimeout(Duration.ofSeconds(2))
        .build();
  }

  static HttpResponse<String> put(HttpClient http, URI node, String key, String requestId)
      throws IOException, InterruptedException {
    return http.send(
        HttpRequest.newBuilder(node.resolve("/v1/kv/" + key))
            .header("X-Request-Id", requestId)
            .header("Keel-Trace", "true")
            .timeout(Duration.ofSeconds(10))
            .PUT(HttpRequest.BodyPublishers.ofString("v"))
            .build(),
        HttpResponse.BodyHandlers.ofString());
  }

  static HttpResponse<String> send(HttpClient http, URI node, String method, String path)
      throws IOException, InterruptedException {
    return http.send(
        HttpRequest.newBuilder(node.resolve(path))
            .method(method, HttpRequest.BodyPublishers.noBody())
            .timeout(Duration.ofSeconds(10))
            .build(),
        HttpResponse.BodyHandlers.ofString());
  }

  /** The value of the sample {@code series} in {@code node}'s scrape; 0 if it is not there. */
  static double metric(ProcessCluster c, String node, String series)
      throws IOException, InterruptedException {
    String body = send(c.http, c.url(node), "GET", "/metrics").body();
    for (String line : body.lines().toList()) {
      if (line.startsWith(series + " ")) {
        return Double.parseDouble(line.substring(series.length() + 1).trim());
      }
    }
    return 0;
  }

  static double sum(ProcessCluster c, String series) throws IOException, InterruptedException {
    double total = 0;
    for (String id : c.ports.keySet()) {
      total += metric(c, id, series);
    }
    return total;
  }

  @SuppressWarnings("unchecked")
  static Map<String, Object> readyz(ProcessCluster c, String node)
      throws IOException, InterruptedException {
    HttpResponse<String> r = send(c.http, c.url(node), "GET", "/readyz");
    assertEquals(200, r.statusCode(), r.body());
    return (Map<String, Object>)
        JsonReader.parse(r.body().getBytes(StandardCharsets.UTF_8), 8, 10_000);
  }

  /** Every line of {@code node}'s log, parsed, that has {@code event} and every given field. */
  @SuppressWarnings("unchecked")
  static List<Map<String, Object>> logLines(
      ProcessCluster c, String node, String event, Object... fields) throws IOException {
    List<Map<String, Object>> out = new ArrayList<>();
    for (String line : c.log(node).lines().toList()) {
      if (!line.startsWith("{") || !line.contains("\"event\":\"" + event + "\"")) {
        continue;
      }
      Map<String, Object> m =
          (Map<String, Object>) JsonReader.parse(line.getBytes(StandardCharsets.UTF_8), 4, 1_000);
      boolean match = event.equals(m.get("event"));
      for (int i = 0; match && i < fields.length; i += 2) {
        Object v = m.get((String) fields[i]);
        Object want = fields[i + 1];
        match =
            want instanceof Number n
                ? v instanceof Number w && w.longValue() == n.longValue()
                : want.equals(v);
      }
      if (match) {
        out.add(m);
      }
    }
    return out;
  }

  interface Check {
    boolean holds() throws Exception;
  }

  static void await(ProcessCluster c, Check check, String what) throws Exception {
    long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
    while (!check.holds()) {
      if (System.nanoTime() > deadline) {
        throw new AssertionError("timed out waiting for " + what + c.logs());
      }
      Thread.sleep(20);
    }
  }

  /** Sends {@code signal} (STOP or CONT) to a node's process. */
  static void signal(Process p, String signal) throws IOException, InterruptedException {
    Process kill =
        new ProcessBuilder("kill", "-" + signal, Long.toString(p.pid())).inheritIO().start();
    assertEquals(0, kill.waitFor(), "kill -" + signal);
  }

  /** Writes {@code bytes} of incompressible data to {@code file} and forces it to disk. */
  static void fill(Path file, long bytes) throws IOException {
    DiskWatermarkApiTest.fill(file, bytes);
  }

  @Test
  void overloadAStalledFollowerAndAFullDiskShowInMetricsAndLogs() throws Exception {
    long usable = Files.getFileStore(tmp).getUsableSpace();
    long highFree = usable - HIGH_MARGIN;
    long lowFree = usable - LOW_MARGIN;
    try (ProcessCluster c = new ProcessCluster(tmp, 3)) {
      c.extraArgs.addAll(
          List.of(
              "--client-rate",
              Integer.toString(RATE),
              "--client-burst",
              Integer.toString(BURST),
              "--slow-follower-after",
              SLOW_FOLLOWER_MS + "ms",
              "--disk-high-mark",
              Long.toString(highFree),
              "--disk-low-mark",
              Long.toString(lowFree)));
      c.startAll();
      String leader = c.leader();
      URI leaderUrl = c.url(leader);
      HttpClient noisy = clientFrom("127.0.0.2");
      HttpClient quiet = clientFrom("127.0.0.3");
      try (noisy;
          quiet) {
        assertEquals(200, put(quiet, leaderUrl, "warm", "quiet-warm").statusCode());
        overload(c, leader, noisy, quiet);
        stalledFollower(c, leader, quiet);
        fullDisk(c, leader, quiet, highFree, lowFree);
      }
      for (String id : c.ports.keySet()) {
        assertTrue(c.procs.get(id).isAlive(), id + " exited" + c.logs());
        assertEquals(200, send(c.http, c.url(id), "GET", "/healthz").statusCode());
        assertEquals(
            List.of(),
            logLines(c, id, "http_error"),
            id + " answered a request with an internal error");
      }
    }
  }

  /**
   * The noisy client is held to its rate while every quiet put succeeds, and the nodes count and
   * log exactly the requests they refused.
   */
  void overload(ProcessCluster c, String leader, HttpClient noisy, HttpClient quiet)
      throws Exception {
    URI leaderUrl = c.url(leader);
    double limitedBefore = sum(c, "keel_http_rate_limited_total{scope=\"client\"}");
    double indexBefore = metric(c, leader, "keel_raft_commit_index");
    double commitsBefore = metric(c, leader, "keel_raft_commit_seconds_count");
    AtomicBoolean stop = new AtomicBoolean();
    AtomicInteger noisyOk = new AtomicInteger();
    AtomicInteger noisyLimited = new AtomicInteger();
    AtomicInteger noisyOther = new AtomicInteger();
    List<String> limitedIds = Collections.synchronizedList(new ArrayList<>());
    List<String> badRetryAfter = Collections.synchronizedList(new ArrayList<>());
    List<Long> retryAfterMs = Collections.synchronizedList(new ArrayList<>());
    ExecutorService pool = Executors.newFixedThreadPool(NOISY_THREADS);
    List<Future<?>> noisyRuns = new ArrayList<>();
    long t0 = System.nanoTime();
    for (int t = 0; t < NOISY_THREADS; t++) {
      int thread = t;
      noisyRuns.add(
          pool.submit(
              () -> {
                for (int i = 0; !stop.get(); i++) {
                  String id = "noisy-" + thread + "-" + i;
                  HttpResponse<String> r = put(noisy, leaderUrl, "noisy/" + thread + "/" + i, id);
                  switch (r.statusCode()) {
                    case 200 -> noisyOk.incrementAndGet();
                    case 429 -> {
                      noisyLimited.incrementAndGet();
                      limitedIds.add(id);
                      long ms =
                          Long.parseLong(r.headers().firstValue("Keel-Retry-After-Ms").orElse("0"));
                      retryAfterMs.add(ms);
                      if (ms < 1
                          || ms > 1000
                          || !"1".equals(r.headers().firstValue("Retry-After").orElse(""))) {
                        badRetryAfter.add(id + ": " + r.headers().map());
                      }
                    }
                    default -> noisyOther.incrementAndGet();
                  }
                }
                return null;
              }));
    }
    // The quiet client, paced well under the limit, on this thread.
    int quietSent = 0;
    List<String> quietFailed = new ArrayList<>();
    long interval = 1_000_000_000L / QUIET_PER_SECOND;
    while (System.nanoTime() - t0 < OVERLOAD.toNanos()) {
      HttpResponse<String> r = put(quiet, leaderUrl, "quiet/" + quietSent, "quiet-" + quietSent);
      if (r.statusCode() != 200) {
        quietFailed.add(quietSent + ": " + r.statusCode() + " " + r.body());
      }
      quietSent++;
      long next = t0 + quietSent * interval;
      long wait = next - System.nanoTime();
      if (wait > 0) {
        TimeUnit.NANOSECONDS.sleep(wait);
      }
    }
    stop.set(true);
    for (Future<?> f : noisyRuns) {
      f.get(30, TimeUnit.SECONDS);
    }
    long elapsed = System.nanoTime() - t0;
    pool.shutdown();

    assertEquals(List.of(), quietFailed, "the quiet client was held back by the noisy one");
    assertTrue(quietSent >= QUIET_PER_SECOND * OVERLOAD.toSeconds() - 1, quietSent + " sent");
    assertEquals(0, noisyOther.get(), "noisy puts answered with neither 200 nor 429");
    assertTrue(noisyLimited.get() > 0, "the noisy client was never limited");
    assertEquals(List.of(), badRetryAfter, "a 429 without a wait of 1 ms to 1 s");
    // A full bucket frees a slot every emission interval, so that is the usual wait. One can run
    // a little longer: a request reads the clock before a concurrent one moves the bucket on.
    List<Long> waits = new ArrayList<>(retryAfterMs);
    Collections.sort(waits);
    long median = waits.get(waits.size() / 2);
    assertTrue(median <= 1000 / RATE + 1, "median Retry-After " + median + " ms: " + waits);
    // GCRA admits the burst, one request per interval since, and one for the interval in progress.
    long most = BURST + elapsed * RATE / 1_000_000_000L + 1;
    assertTrue(noisyOk.get() >= BURST, noisyOk + " noisy puts admitted, fewer than the burst");
    assertTrue(
        noisyOk.get() <= most,
        noisyOk + " noisy puts admitted in " + elapsed + " ns, over " + most);

    System.out.printf(
        "overload over %d ms: noisy %d admitted (at most %d allowed), %d refused with 429, median"
            + " Retry-After %d ms; quiet %d of %d admitted%n",
        elapsed / 1_000_000,
        noisyOk.get(),
        most,
        noisyLimited.get(),
        median,
        quietSent - quietFailed.size(),
        quietSent);

    // The nodes counted exactly the refusals the noisy client saw, and logged each by request id.
    assertEquals(
        (double) noisyLimited.get(),
        sum(c, "keel_http_rate_limited_total{scope=\"client\"}") - limitedBefore);
    assertTrue(metric(c, leader, "keel_rate_limit_keys{scope=\"client\"}") >= 2);
    String sample = limitedIds.get(limitedIds.size() / 2);
    boolean logged = false;
    for (String id : c.ports.keySet()) {
      logged |=
          !logLines(c, id, "http", "request_id", sample, "status", 429, "level", "INFO").isEmpty();
    }
    assertTrue(logged, "no http line with status 429 for " + sample + c.logs());

    // Every admitted put was committed as an entry of its own, with commit latency samples for
    // them, and the followers kept within the slow follower threshold, so none was called slow.
    double entries = metric(c, leader, "keel_raft_commit_index") - indexBefore;
    assertTrue(
        entries >= noisyOk.get() + quietSent,
        entries + " entries committed for " + (noisyOk.get() + quietSent) + " puts");
    assertTrue(metric(c, leader, "keel_raft_commit_seconds_count") > commitsBefore);
    assertEquals(List.of(), logLines(c, leader, "slow_follower"), c.log(leader));
    Map<String, Object> ready = readyz(c, leader);
    assertEquals(List.of(), ready.get("slow_followers"), ready.toString());
    assertEquals(2, ((List<?>) ready.get("followers")).size(), ready.toString());

    // A quiet put is followed from HTTP through apply in the leader's log, and each follower's
    // acknowledgement of it is there too.
    String traced = "quiet-" + (quietSent / 2);
    await(
        c,
        () -> logLines(c, leader, "span", "request_id", traced, "stage", "replicate").size() == 2,
        "both followers' acknowledgements of " + traced);
    List<String> stages = new ArrayList<>();
    for (Map<String, Object> m : logLines(c, leader, "span", "request_id", traced)) {
      stages.add((String) m.get("stage"));
    }
    assertTrue(
        stages.containsAll(List.of("propose", "persist", "replicate", "commit", "apply", "done")),
        stages.toString());
    assertEquals(1, logLines(c, leader, "http", "request_id", traced, "status", 200).size());
  }

  /** A follower stopped mid-write is called slow by the leader, then caught up once it runs. */
  void stalledFollower(ProcessCluster c, String leader, HttpClient quiet) throws Exception {
    URI leaderUrl = c.url(leader);
    String follower = c.ports.keySet().stream().filter(id -> !id.equals(leader)).findFirst().get();
    Process p = c.procs.get(follower);
    signal(p, "STOP");
    try {
      AtomicInteger i = new AtomicInteger();
      await(
          c,
          () -> {
            // Keep writing, so the stopped follower falls behind.
            int n = i.getAndIncrement();
            assertEquals(200, put(quiet, leaderUrl, "stalled/" + n, "stalled-" + n).statusCode());
            return readyz(c, leader).get("slow_followers").equals(List.of(follower));
          },
          follower + " reported slow");
      Map<String, Object> ready = readyz(c, leader);
      assertEquals(true, ready.get("ready"), "a leader with one slow follower still commits");
      assertEquals(1.0, metric(c, leader, "keel_replication_slow_followers"));
      assertTrue(
          metric(
                  c,
                  leader,
                  "keel_replication_follower_delay_seconds{follower=\"" + follower + "\"}")
              >= SLOW_FOLLOWER_MS / 1000.0);
      assertTrue(
          metric(c, leader, "keel_replication_follower_lag_entries{follower=\"" + follower + "\"}")
              > 0);
      List<Map<String, Object>> slow = logLines(c, leader, "slow_follower", "follower", follower);
      assertEquals(1, slow.size(), c.log(leader));
      assertEquals("WARN", slow.get(0).get("level"));
    } finally {
      signal(p, "CONT");
    }
    await(
        c,
        () -> metric(c, leader, "keel_replication_slow_followers") == 0.0,
        follower + " caught up");
    assertEquals(List.of(), readyz(c, leader).get("slow_followers"));
    assertEquals(
        1, logLines(c, leader, "follower_caught_up", "follower", follower).size(), c.log(leader));
    // The stopped follower lost no entries: it applies everything the leader committed.
    double commit = metric(c, leader, "keel_raft_commit_index");
    await(
        c,
        () -> metric(c, follower, "keel_raft_applied_index") >= commit,
        follower + " applying up to " + commit);
  }

  /**
   * The shared volume fills past the high mark: every node refuses puts with 507 and says so in
   * /readyz, /metrics and its log, deletes and reads still work, and puts resume once it is freed.
   */
  void fullDisk(ProcessCluster c, String leader, HttpClient quiet, long highFree, long lowFree)
      throws Exception {
    URI leaderUrl = c.url(leader);
    assertEquals(200, put(quiet, leaderUrl, "doomed", "disk-before").statusCode());
    for (String id : c.ports.keySet()) {
      assertEquals(0.0, metric(c, id, "keel_storage_disk_above_high_mark"), id);
      assertEquals((double) highFree, metric(c, id, "keel_storage_disk_high_mark_free_bytes"), id);
      assertEquals((double) lowFree, metric(c, id, "keel_storage_disk_low_mark_free_bytes"), id);
    }
    double refusedBefore = metric(c, leader, "keel_storage_disk_refused_writes_total");
    double errorsBefore = metric(c, leader, "keel_http_errors_total");

    Path filler = tmp.resolve("filler");
    fill(filler, Files.getFileStore(tmp).getUsableSpace() - highFree + 64 * MIB);
    AtomicInteger attempt = new AtomicInteger();
    await(
        c,
        () -> {
          int n = attempt.getAndIncrement();
          return put(quiet, leaderUrl, "full/" + n, "disk-wait-" + n).statusCode() == 507;
        },
        "a put refused for space");
    // Every node shares the volume, so every node is past the mark.
    for (String id : c.ports.keySet()) {
      await(
          c,
          () -> metric(c, id, "keel_storage_disk_above_high_mark") == 1.0,
          id + " past the high mark");
    }

    int refused = 0;
    for (int i = 0; i < 10; i++) {
      HttpResponse<String> r = put(quiet, leaderUrl, "full/again/" + i, "disk-full-" + i);
      assertEquals(507, r.statusCode(), r.body());
      assertTrue(r.body().contains(DiskWatermark.REFUSED), r.body());
      refused++;
    }
    // Deletes and reads are still served, on the leader and on the followers.
    assertEquals(200, send(quiet, leaderUrl, "DELETE", "/v1/kv/doomed").statusCode());
    for (String id : c.ports.keySet()) {
      HttpResponse<String> got =
          send(quiet, c.url(id), "GET", "/v1/kv/warm?consistency=linearizable");
      assertEquals(200, got.statusCode(), id + ": " + got.body());
      assertEquals(
          404,
          send(quiet, c.url(id), "GET", "/v1/kv/doomed?consistency=linearizable").statusCode());
      Map<String, Object> ready = readyz(c, id);
      assertEquals(true, ready.get("ready"), id + " refusing writes still serves reads");
      Map<?, ?> disk = (Map<?, ?>) ready.get("disk");
      assertEquals(true, disk.get("writes_refused"), id + ": " + disk);
      assertTrue(((Number) disk.get("usable_bytes")).longValue() < highFree, disk.toString());
      List<Map<String, Object>> high = logLines(c, id, "disk_high_watermark");
      assertEquals(1, high.size(), c.log(id));
      assertEquals("WARN", high.get(0).get("level"));
      assertEquals("refusing new writes", high.get(0).get("action"));
    }
    // The leader counted each refusal as a refused write and a server error, and logged each one.
    assertTrue(
        metric(c, leader, "keel_storage_disk_refused_writes_total") - refusedBefore >= refused + 1);
    assertTrue(metric(c, leader, "keel_http_errors_total") - errorsBefore >= refused + 1);
    for (int i = 0; i < refused; i++) {
      List<Map<String, Object>> line =
          logLines(c, leader, "http", "request_id", "disk-full-" + i, "status", 507);
      assertEquals(1, line.size(), "disk-full-" + i + c.log(leader));
      assertEquals("WARN", line.get(0).get("level"));
    }

    // Freed, the volume is back under the low mark and puts are taken again on every node.
    Files.delete(filler);
    AtomicInteger again = new AtomicInteger();
    await(
        c,
        () -> {
          int n = again.getAndIncrement();
          return put(quiet, leaderUrl, "freed/" + n, "disk-freed-" + n).statusCode() == 200;
        },
        "puts taken again");
    for (String id : c.ports.keySet()) {
      await(
          c,
          () -> metric(c, id, "keel_storage_disk_above_high_mark") == 0.0,
          id + " under the low mark");
      assertEquals(false, ((Map<?, ?>) readyz(c, id).get("disk")).get("writes_refused"));
      await(
          c,
          () -> logLines(c, id, "disk_low_watermark", "action", "taking writes again").size() == 1,
          id + " logging that it takes writes again");
    }
  }
}
