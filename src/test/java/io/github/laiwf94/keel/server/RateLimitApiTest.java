package io.github.laiwf94.keel.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.client.KeelClient;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;

/**
 * Per-client and per-token rate limits on a real node. Each test sends from loopback addresses of
 * its own (127.0.0.0/8 is all loopback on Linux), so the node sees separate clients.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class RateLimitApiTest {
  static final RateLimiter.Rate PER_CLIENT = new RateLimiter.Rate(10, 5);
  static final RateLimiter.Rate PER_TOKEN = new RateLimiter.Rate(20, 10);

  @TempDir static Path tmp;
  LocalCluster cluster;
  String node;

  @BeforeAll
  void start() throws Exception {
    cluster = new LocalCluster(tmp, 1);
    cluster.clientToken = Optional.of("client-token");
    cluster.adminToken = Optional.of("admin-token");
    cluster.rateLimits = new RateLimiter.Limits(Optional.of(PER_CLIENT), Optional.of(PER_TOKEN));
    cluster.startAll();
    node = cluster.leaderId();
  }

  @AfterAll
  void stop() {
    cluster.close();
  }

  record Answer(int status, Map<String, String> headers, String body) {}

  /** One request on a new connection from {@code from}, so the node sees that address. */
  Answer send(String from, String method, String path, Optional<String> token) throws IOException {
    try (Socket s = new Socket()) {
      s.bind(new InetSocketAddress(from, 0));
      s.connect(new InetSocketAddress(LocalCluster.LOOPBACK, cluster.ports.get(node)[1]));
      StringBuilder req =
          new StringBuilder(method).append(' ').append(path).append(" HTTP/1.1\r\nHost: x\r\n");
      token.ifPresent(t -> req.append("Authorization: Bearer ").append(t).append("\r\n"));
      req.append("Content-Length: 0\r\nConnection: close\r\n\r\n");
      s.getOutputStream().write(req.toString().getBytes(StandardCharsets.UTF_8));
      InputStream in = s.getInputStream();
      String resp = new String(in.readAllBytes(), StandardCharsets.UTF_8);
      int split = resp.indexOf("\r\n\r\n");
      List<String> lines = resp.substring(0, split).lines().toList();
      Map<String, String> headers = new HashMap<>();
      for (String line : lines.subList(1, lines.size())) {
        int c = line.indexOf(':');
        headers.put(
            line.substring(0, c).trim().toLowerCase(Locale.ROOT), line.substring(c + 1).trim());
      }
      return new Answer(
          Integer.parseInt(lines.get(0).substring(9, 12)), headers, resp.substring(split + 4));
    }
  }

  Answer get(String from, Optional<String> token) throws IOException {
    return send(from, "GET", "/v1/kv/missing?consistency=stale", token);
  }

  long metric(String line) throws IOException {
    String body = send("127.0.0.1", "GET", "/metrics", Optional.empty()).body();
    for (String l : body.lines().toList()) {
      if (l.startsWith(line + " ")) {
        return Long.parseLong(l.substring(line.length() + 1).trim());
      }
    }
    return 0;
  }

  /**
   * Requests a limit of {@code rate} could have admitted in {@code nanos}: its burst, one per
   * interval since, and one for the interval in progress.
   */
  static long mostAdmitted(RateLimiter.Rate rate, long nanos) {
    return rate.burst() + nanos / rate.intervalNanos() + 1;
  }

  @Test
  void aClientOverItsRateGets429WithRetryAfter() throws Exception {
    Optional<String> token = Optional.of("client-token");
    long before = metric("keel_http_rate_limited_total{scope=\"client\"}");
    long t0 = System.nanoTime();
    int ok = 0;
    Answer limited = null;
    for (int i = 0; i < 40 && limited == null; i++) {
      Answer a = get("127.0.0.2", token);
      if (a.status() == 404) {
        ok++;
      } else {
        assertEquals(429, a.status(), a.body());
        limited = a;
      }
    }
    long elapsed = System.nanoTime() - t0;
    assertTrue(limited != null, "40 requests at full speed were never limited");
    assertTrue(ok >= PER_CLIENT.burst(), ok + " admitted, fewer than the burst");
    assertTrue(ok <= mostAdmitted(PER_CLIENT, elapsed), ok + " admitted in " + elapsed + " ns");
    assertEquals(
        "{\"error\":\"rate limit exceeded for this client address\"}", limited.body().trim());
    assertEquals("1", limited.headers().get("retry-after"));
    long ms = Long.parseLong(limited.headers().get("keel-retry-after-ms"));
    assertTrue(ms >= 1 && ms <= 100, ms + " ms");
    assertTrue(limited.headers().containsKey("x-request-id"));

    // Another address is not held back, and health checks and scrapes never are.
    assertEquals(404, get("127.0.0.3", token).status());
    for (int i = 0; i < 20; i++) {
      assertEquals(200, send("127.0.0.2", "GET", "/healthz", Optional.empty()).status());
      assertEquals(200, send("127.0.0.2", "GET", "/readyz", Optional.empty()).status());
      assertEquals(200, send("127.0.0.2", "GET", "/metrics", Optional.empty()).status());
    }
    assertTrue(metric("keel_http_rate_limited_total{scope=\"client\"}") > before);
    assertTrue(metric("keel_rate_limit_keys{scope=\"client\"}") >= 2);

    // Once the wait it was given has passed, the client is served again.
    Thread.sleep(ms);
    assertEquals(404, get("127.0.0.2", token).status());
  }

  @Test
  void aTokenOverItsRateIsLimitedAcrossAddresses() throws Exception {
    // Four addresses with bursts of five each could send twenty at once; the token allows ten.
    Optional<String> token = Optional.of("client-token");
    // Let the token's bucket refill from the other tests.
    Thread.sleep(1000);
    long before = metric("keel_http_rate_limited_total{scope=\"token\"}");
    long t0 = System.nanoTime();
    int ok = 0;
    int byToken = 0;
    for (int round = 0; round < 5; round++) {
      for (int c = 0; c < 4; c++) {
        Answer a = get("127.0.1." + (c + 1), token);
        if (a.status() == 404) {
          ok++;
        } else {
          assertEquals(429, a.status(), a.body());
          if (a.body().contains("this token")) {
            byToken++;
          }
        }
      }
    }
    long elapsed = System.nanoTime() - t0;
    assertTrue(byToken > 0, "the token was never limited; " + ok + " admitted");
    assertTrue(ok <= mostAdmitted(PER_TOKEN, elapsed), ok + " admitted in " + elapsed + " ns");
    assertTrue(metric("keel_http_rate_limited_total{scope=\"token\"}") >= before + byToken);

    // A request without a valid token is not charged to any token, only to its address.
    int unauthorized = 0;
    int limited = 0;
    for (int i = 0; i < 20; i++) {
      int s = get("127.0.2.1", Optional.of("not-a-token")).status();
      if (s == 401) {
        unauthorized++;
      } else {
        assertEquals(429, s);
        limited++;
      }
    }
    assertTrue(unauthorized >= PER_CLIENT.burst() && limited > 0, unauthorized + " / " + limited);
  }

  @Test
  void theJavaClientWaitsAsToldAndGetsEveryWriteThrough() throws Exception {
    try (KeelClient client =
        new KeelClient(
            new KeelClient.Options(
                List.of(URI.create(cluster.url(node))),
                Optional.of("client-token"),
                Duration.ofSeconds(2),
                Duration.ofSeconds(20)))) {
      // The client sends from 127.0.0.1, which no other test uses for keys.
      Thread.sleep(1000);
      long before = metric("keel_http_rate_limited_total{scope=\"client\"}");
      long t0 = System.nanoTime();
      for (int i = 0; i < 25; i++) {
        client.put("paced-" + i, ("v" + i).getBytes(StandardCharsets.UTF_8));
      }
      long elapsed = System.nanoTime() - t0;
      // Five at once, then twenty more at ten a second.
      assertTrue(elapsed >= Duration.ofMillis(1900).toNanos(), elapsed + " ns");
      assertTrue(metric("keel_http_rate_limited_total{scope=\"client\"}") > before);
      assertEquals(
          "v24",
          new String(
              client.get("paced-24", "stale").orElseThrow().value(), StandardCharsets.UTF_8));
    }
  }

  /**
   * A limited request whose body is larger than the JDK server drains on its own (64 KiB) still
   * gets its 429. The node refuses it before reading the body; unless the rest of the body is read
   * and thrown away before the connection closes, the close resets it and the client sees the
   * connection drop instead of the 429 (#101).
   */
  @Test
  void aLimitedPutWithALargeBodyGetsIts429() throws Exception {
    byte[] value = new byte[256 << 10];
    URI base = URI.create("http://127.0.0.1:" + cluster.ports.get(node)[1]);
    try (HttpClient http =
        HttpClient.newBuilder()
            .localAddress(InetAddress.getByName("127.0.0.7"))
            .version(HttpClient.Version.HTTP_1_1)
            .build()) {
      int limited = 0;
      for (int i = 0; i < 40; i++) {
        HttpResponse<String> r =
            http.send(
                HttpRequest.newBuilder(base.resolve("/v1/kv/large-" + i))
                    .header("Authorization", "Bearer client-token")
                    .timeout(Duration.ofSeconds(10))
                    .PUT(HttpRequest.BodyPublishers.ofByteArray(value))
                    .build(),
                HttpResponse.BodyHandlers.ofString());
        if (r.statusCode() == 429) {
          limited++;
          assertTrue(r.body().contains("rate limit exceeded"), r.body());
          assertTrue(r.headers().firstValue("Keel-Retry-After-Ms").isPresent());
        } else {
          assertEquals(200, r.statusCode(), r.body());
        }
      }
      assertTrue(limited >= 20, limited + " of 40 large puts at full speed limited");
    }
  }
}
