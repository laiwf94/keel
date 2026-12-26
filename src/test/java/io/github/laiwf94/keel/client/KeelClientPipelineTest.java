package io.github.laiwf94.keel.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.github.laiwf94.keel.server.ClusterAccess;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Many writes of one session in flight at once, and what the client does when a node sheds load.
 */
class KeelClientPipelineTest {
  @TempDir Path tmp;

  static byte[] b(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  // A stand-in for a node that records the session headers of every write and answers on cue.
  HttpServer fake;
  final Map<Long, String> acked = new ConcurrentHashMap<>();
  final AtomicInteger maxSeq = new AtomicInteger();
  final CountDownLatch releaseSlow = new CountDownLatch(1);
  final AtomicInteger overloadedLeft = new AtomicInteger();
  final AtomicInteger attempts = new AtomicInteger();

  @AfterEach
  void stopFake() {
    if (fake != null) {
      fake.stop(0);
    }
  }

  KeelClient fakeClient(Duration retryFor) throws IOException {
    fake = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    fake.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
    fake.createContext("/v1/sessions", ex -> answer(ex, 201, "{\"client_id\":7}", null));
    fake.createContext(
        "/v1/kv/",
        ex -> {
          attempts.incrementAndGet();
          if (overloadedLeft.getAndDecrement() > 0) {
            answer(ex, 503, "{\"error\":\"node is overloaded: 2 writes are waiting\"}", "1");
            return;
          }
          String seqHeader = ex.getRequestHeaders().getFirst("Keel-Seq");
          long seq = seqHeader == null ? 0 : Long.parseLong(seqHeader);
          if (seq != 0 && !"7".equals(ex.getRequestHeaders().getFirst("Keel-Client"))) {
            answer(ex, 400, "{\"error\":\"wrong client\"}", null);
            return;
          }
          String a = ex.getRequestHeaders().getFirst("Keel-Acked");
          acked.put(seq, a == null ? "default" : a);
          maxSeq.accumulateAndGet((int) seq, Math::max);
          if (ex.getRequestURI().getPath().endsWith("/slow")) {
            try {
              releaseSlow.await();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          }
          String field = ex.getRequestMethod().equals("DELETE") ? "deleted_version" : "version";
          answer(ex, 200, "{\"" + field + "\":" + (1000 + seq) + "}", null);
        });
    fake.start();
    URI uri = URI.create("http://127.0.0.1:" + fake.getAddress().getPort());
    return new KeelClient(
        new KeelClient.Options(List.of(uri), Optional.empty(), Duration.ofSeconds(30), retryFor));
  }

  static void answer(HttpExchange ex, int status, String body, String retryAfter)
      throws IOException {
    ex.getRequestBody().readAllBytes();
    byte[] out = body.getBytes(StandardCharsets.UTF_8);
    if (retryAfter != null) {
      ex.getResponseHeaders().set("Retry-After", retryAfter);
    }
    ex.sendResponseHeaders(status, out.length);
    try (OutputStream o = ex.getResponseBody()) {
      o.write(out);
    }
  }

  /**
   * One slow write holds the window at its own number: 63 more go out beside it and are answered,
   * yet the 65th waits until the slow one is answered, since the cluster would otherwise forget the
   * slow one's result. Every write says how far the client has every answer.
   */
  @Test
  void theWindowRunsFromTheOldestWriteInFlight() throws Exception {
    try (KeelClient k = fakeClient(Duration.ofSeconds(30))) {
      assertEquals(7, k.openSession());
      CompletableFuture<Long> slow = k.putAsync("slow", b("v"));
      waitFor(() -> acked.containsKey(1L));
      assertEquals("default", acked.get(1L), "alone in flight, it needs no Keel-Acked");
      List<CompletableFuture<Long>> rest = new ArrayList<>();
      for (int i = 0; i < 100; i++) {
        rest.add(i % 2 == 0 ? k.putAsync("k" + i, b("v")) : k.deleteAsync("k" + i));
      }
      waitFor(() -> acked.size() == 64);
      Thread.sleep(200);
      assertEquals(64, maxSeq.get(), "nothing beyond the window while 1 is in flight");
      assertEquals(1, k.inFlight(), "2 to 64 were answered, and the rest wait for 1 all the same");
      assertFalse(slow.isDone());
      for (long s = 2; s <= 64; s++) {
        assertEquals("0", acked.get(s), "write " + s + " goes out with 1 unanswered");
      }
      releaseSlow.countDown();
      assertEquals(1001, slow.get(10, TimeUnit.SECONDS));
      long total = 0;
      for (CompletableFuture<Long> f : rest) {
        total += f.get(10, TimeUnit.SECONDS) - 1000;
      }
      assertEquals(101 * 102 / 2 - 1, total, "each write got the answer for its own number");
      assertEquals(101, maxSeq.get());
      assertEquals(0, k.inFlight());
      for (long s = 65; s <= 101; s++) {
        long a = acked.get(s).equals("default") ? s - 1 : Long.parseLong(acked.get(s));
        assertTrue(a >= 1 && a < s && s - a <= KeelClient.WINDOW, s + " acked " + a);
      }
      // A new session waits for nothing now and numbers from 1 again.
      k.openSession();
      acked.clear();
      assertEquals(1001, k.put("again", b("v")));
      assertEquals("default", acked.get(1L));
    }
  }

  @Test
  void anOverloadedNodeIsAskedAgainAfterItsRetryAfter() throws Exception {
    try (KeelClient k = fakeClient(Duration.ofSeconds(30))) {
      overloadedLeft.set(2);
      long start = System.nanoTime();
      assertEquals(1000, k.put("k", b("v")), "no session: the write has no number");
      long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
      assertTrue(ms >= 2_000, "waited a second after each 503, took " + ms + " ms");
      assertEquals(3, attempts.get());
      assertEquals(Map.of(503, 2L, 200, 1L), k.responses(), "the client counts what it hid");
      assertEquals(URI.create("http://127.0.0.1:" + fake.getAddress().getPort()), k.current());
    }
  }

  @Test
  void anOverloadedNodeAtTheDeadlineIsReportedAsDefinite() throws Exception {
    try (KeelClient k = fakeClient(Duration.ofMillis(1_500))) {
      overloadedLeft.set(1_000);
      long start = System.nanoTime();
      KeelException e = assertThrows(KeelException.class, () -> k.put("k", b("v")));
      long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
      assertTrue(e.getMessage().contains("overloaded"), e.getMessage());
      assertEquals(503, e.status());
      assertFalse(e.outcomeUnknown(), "a shed write was never proposed");
      assertTrue(ms < 4_000, "the pause stops at the deadline, took " + ms + " ms");
      assertTrue(attempts.get() <= 3, "about one attempt a second: " + attempts.get());
    }
  }

  /** An attempt that gets no response at all is counted under status 0. */
  @Test
  void attemptsWithoutAResponseAreCountedAsZero() throws Exception {
    int closed;
    try (java.net.ServerSocket s =
        new java.net.ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
      closed = s.getLocalPort();
    }
    try (KeelClient k =
        new KeelClient(
            new KeelClient.Options(
                List.of(URI.create("http://127.0.0.1:" + closed)),
                Optional.empty(),
                Duration.ofSeconds(1),
                Duration.ofMillis(300)))) {
      assertTrue(k.responses().isEmpty());
      assertThrows(KeelException.class, () -> k.get("k", "linearizable"));
      Map<Integer, Long> seen = k.responses();
      assertEquals(java.util.Set.of(0), seen.keySet(), seen.toString());
      assertTrue(seen.get(0) >= 2, "it retried until its deadline: " + seen);
    }
  }

  @Test
  void retryAfterIsReadInSeconds() throws Exception {
    assertEquals(0, KeelClient.retryAfterMs(response(Optional.empty())));
    assertEquals(2_000, KeelClient.retryAfterMs(response(Optional.of(" 2 "))));
    assertEquals(0, KeelClient.retryAfterMs(response(Optional.of("-5"))));
    assertEquals(60_000, KeelClient.retryAfterMs(response(Optional.of("86400"))));
    assertEquals(
        0, KeelClient.retryAfterMs(response(Optional.of("Wed, 21 Oct 2026 07:28:00 GMT"))));
  }

  @Test
  void keelRetryAfterMsIsPreferredToRetryAfter() throws Exception {
    fake = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    fake.createContext(
        "/",
        ex -> {
          ex.getResponseHeaders().set("Keel-Retry-After-Ms", ex.getRequestURI().getQuery());
          answer(ex, 429, "{}", "1");
        });
    fake.start();
    try (HttpClient h = HttpClient.newHttpClient()) {
      for (String[] c :
          new String[][] {{"250", "250"}, {"0", "0"}, {"9999999", "60000"}, {"x", "1000"}}) {
        HttpResponse<byte[]> r =
            h.send(
                HttpRequest.newBuilder(
                        URI.create("http://127.0.0.1:" + fake.getAddress().getPort() + "/?" + c[0]))
                    .build(),
                HttpResponse.BodyHandlers.ofByteArray());
        assertEquals(Long.parseLong(c[1]), KeelClient.retryAfterMs(r), c[0]);
      }
    }
  }

  /**
   * A 429 means the node did nothing: the client waits as long as it is asked and sends the request
   * again to the same node, and gives up with the 429 once the wait would outlast its deadline.
   */
  @Test
  void rateLimitedRequestsWaitAsToldOrGiveUp() throws Exception {
    AtomicInteger limitedLeft = new AtomicInteger(3);
    AtomicInteger waitMs = new AtomicInteger(40);
    fake = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    fake.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
    fake.createContext(
        "/v1/kv/",
        ex -> {
          attempts.incrementAndGet();
          if (limitedLeft.getAndDecrement() > 0) {
            ex.getResponseHeaders().set("Keel-Retry-After-Ms", Integer.toString(waitMs.get()));
            answer(ex, 429, "{\"error\":\"rate limit exceeded for this client address\"}", "1");
            return;
          }
          answer(ex, 404, "{\"error\":\"not found\"}", null);
        });
    fake.start();
    URI at = URI.create("http://127.0.0.1:" + fake.getAddress().getPort());
    try (KeelClient k =
        new KeelClient(
            new KeelClient.Options(
                List.of(at), Optional.empty(), Duration.ofSeconds(1), Duration.ofSeconds(5)))) {
      long t0 = System.nanoTime();
      assertTrue(k.get("k", "stale").isEmpty());
      long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
      // Three waits of 40 ms, not the whole second Retry-After rounds up to.
      assertTrue(ms >= 120 && ms < 1000, ms + " ms");
      assertEquals(4, attempts.get());
      assertEquals(3, k.responses().get(429));
    }

    // A wait longer than the deadline ends the call at once with the node's answer.
    limitedLeft.set(Integer.MAX_VALUE);
    waitMs.set(30_000);
    attempts.set(0);
    try (KeelClient k =
        new KeelClient(
            new KeelClient.Options(
                List.of(at), Optional.empty(), Duration.ofSeconds(1), Duration.ofSeconds(5)))) {
      long t0 = System.nanoTime();
      KeelException e = assertThrows(KeelException.class, () -> k.get("k", "stale"));
      assertTrue(System.nanoTime() - t0 < TimeUnit.SECONDS.toNanos(4));
      assertEquals(429, e.status());
      assertFalse(e.outcomeUnknown());
      assertTrue(e.getMessage().contains("rate limit exceeded"), e.getMessage());
      assertEquals(1, attempts.get());
    }
  }

  private HttpResponse<byte[]> response(Optional<String> retryAfter) throws Exception {
    fake = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    fake.createContext("/", ex -> answer(ex, 503, "{}", retryAfter.orElse(null)));
    fake.start();
    try (HttpClient h = HttpClient.newHttpClient()) {
      return h.send(
          HttpRequest.newBuilder(
                  URI.create("http://127.0.0.1:" + fake.getAddress().getPort() + "/"))
              .build(),
          HttpResponse.BodyHandlers.ofByteArray());
    } finally {
      fake.stop(0);
      fake = null;
    }
  }

  @Test
  void aClosedClientRefusesAsyncWrites() throws Exception {
    KeelClient k = fakeClient(Duration.ofSeconds(1));
    k.close();
    CompletionException e =
        assertThrows(CompletionException.class, () -> k.putAsync("k", b("v")).join());
    assertInstanceOf(IllegalStateException.class, e.getCause());
  }

  /**
   * Hundreds of pipelined writes on one session through a leader crash: every one is answered, and
   * each key's version is the one its write reported, so no retry applied a second time.
   */
  @Test
  void pipelinedWritesSurviveALeaderCrashExactlyOnce() throws Exception {
    try (ClusterAccess c = new ClusterAccess(tmp, 3).tokens("tok", null).startAll()) {
      String leader = c.leaderId();
      try (KeelClient k = KeelClientTest.client(c, leader, Duration.ofSeconds(30))) {
        k.openSession();
        List<CompletableFuture<Long>> fs = new ArrayList<>();
        int maxInFlight = 0;
        for (int i = 0; i < 600; i++) {
          fs.add(i % 3 == 0 ? k.putAsync("p" + i, b("v" + i)) : k.putAsync("p" + i, b("w")));
          maxInFlight = Math.max(maxInFlight, k.inFlight());
          if (i == 300) {
            c.stop(leader);
          }
        }
        for (CompletableFuture<Long> f : fs) {
          f.get(60, TimeUnit.SECONDS);
        }
        assertTrue(maxInFlight > 1, "writes overlapped: " + maxInFlight);
        assertTrue(maxInFlight <= KeelClient.WINDOW, "at most a window: " + maxInFlight);
        assertEquals(0, k.inFlight());
        for (int i = 0; i < fs.size(); i++) {
          KeelClient.Versioned v = k.get("p" + i, "linearizable").orElseThrow();
          assertEquals(fs.get(i).get(), v.version(), "p" + i + " applied once");
          assertEquals(i % 3 == 0 ? "v" + i : "w", v.text());
        }
      }
    }
  }

  /** Writers that share a client against a node that sheds most of them still all get through. */
  @Test
  void sharedClientWritesGetThroughAnOverloadedLeader() throws Exception {
    try (ClusterAccess c =
        new ClusterAccess(tmp, 3).tokens("tok", null).maxPendingWrites(4).startAll()) {
      String leader = c.leaderId();
      try (KeelClient k = KeelClientTest.client(c, leader, Duration.ofSeconds(60))) {
        k.openSession();
        List<CompletableFuture<Long>> fs = new ArrayList<>();
        for (int i = 0; i < 128; i++) {
          fs.add(k.putAsync("o" + i, b("v")));
        }
        for (int i = 0; i < fs.size(); i++) {
          long version = fs.get(i).get(90, TimeUnit.SECONDS);
          assertEquals(version, k.get("o" + i, "linearizable").orElseThrow().version());
        }
      }
    }
  }

  static void waitFor(java.util.function.BooleanSupplier cond) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!cond.getAsBoolean()) {
      assertTrue(System.nanoTime() < deadline, "timed out");
      Thread.sleep(5);
    }
  }
}
