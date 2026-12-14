package io.github.laiwf94.keel.server;

import static io.github.laiwf94.keel.server.HttpApiTest.number;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;

/** GET /v1/watch on a three-node cluster with a small watch history and quick progress lines. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class WatchApiTest {
  static final String END = "<end>";
  static final long HISTORY_BYTES = 1 << 20;

  @TempDir static Path tmp;
  LocalCluster cluster;
  String leader;
  String follower;
  final HttpClient http = HttpClient.newHttpClient();
  // The session the writes go through, so that a write retried across a leader change applies
  // once.
  long client;
  long seq;

  @BeforeAll
  void start() throws Exception {
    cluster = new LocalCluster(tmp, 3);
    cluster.clientToken = java.util.Optional.of("client-token");
    cluster.watches = new KeelServer.Watches(Duration.ofMillis(200), 200, HISTORY_BYTES);
    cluster.startAll();
    leader = cluster.leaderId();
    follower = cluster.ports.keySet().stream().filter(k -> !k.equals(leader)).findFirst().get();
    HttpResponse<String> s = write("POST", "/v1/sessions", null, false);
    assertEquals(201, s.statusCode(), s.body());
    client = number(s.body(), "client_id");
  }

  /**
   * Sends a write to whichever node leads now, as a client would: on a redirect, a 503 or a dropped
   * connection it asks again, with the same sequence number when {@code session} is set, until it
   * gets another answer. On a slow machine the cluster can change leader while a test writes; the
   * watch tests are not about that.
   */
  HttpResponse<String> write(String method, String path, String body, boolean session)
      throws Exception {
    long n = session ? ++seq : 0;
    long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
    while (true) {
      HttpRequest.Builder b =
          req(cluster.leaderId(), path)
              .method(
                  method,
                  body == null
                      ? HttpRequest.BodyPublishers.noBody()
                      : HttpRequest.BodyPublishers.ofString(body));
      if (session) {
        b.header("Keel-Client", Long.toString(client)).header("Keel-Seq", Long.toString(n));
      }
      try {
        HttpResponse<String> r = send(b.build());
        if ((r.statusCode() != 503 && r.statusCode() != 307) || System.nanoTime() > deadline) {
          return r;
        }
      } catch (IOException e) {
        if (System.nanoTime() > deadline) {
          throw e;
        }
      }
      Thread.sleep(50);
    }
  }

  @AfterAll
  void stop() {
    cluster.close();
    http.close();
  }

  HttpRequest.Builder req(String node, String path) {
    return HttpRequest.newBuilder(URI.create(cluster.url(node) + path))
        .header("Authorization", "Bearer client-token");
  }

  HttpResponse<String> send(HttpRequest r) throws IOException, InterruptedException {
    return http.send(r, HttpResponse.BodyHandlers.ofString());
  }

  long put(String key, String value) throws Exception {
    HttpResponse<String> r = write("PUT", "/v1/kv/" + key, value, true);
    assertEquals(200, r.statusCode(), r.body());
    return number(r.body(), "version");
  }

  /** Deletes a key and returns the version it had. */
  long delete(String key) throws Exception {
    HttpResponse<String> r = write("DELETE", "/v1/kv/" + key, null, true);
    assertEquals(200, r.statusCode(), r.body());
    return number(r.body(), "deleted_version");
  }

  long txn(String body) throws Exception {
    HttpResponse<String> r = write("POST", "/v1/txn", body, true);
    assertEquals(200, r.statusCode(), r.body());
    return number(r.body(), "version");
  }

  static String b64(String s) {
    return Base64.getEncoder().encodeToString(s.getBytes(StandardCharsets.UTF_8));
  }

  /** A watch stream read line by line on its own thread. */
  final class Watch implements AutoCloseable {
    final HttpResponse<Stream<String>> response;
    final BlockingQueue<String> lines = new LinkedBlockingQueue<>();
    final Thread reader;

    Watch(String node, String query) throws Exception {
      response =
          http.send(
              req(node, "/v1/watch?" + query).GET().build(), HttpResponse.BodyHandlers.ofLines());
      reader =
          Thread.ofVirtual()
              .start(
                  () -> {
                    try {
                      Iterator<String> it = response.body().iterator();
                      while (it.hasNext()) {
                        lines.add(it.next());
                      }
                    } catch (RuntimeException e) {
                      // Closed by the test or the server.
                    }
                    lines.add(END);
                  });
    }

    /** The next line, waiting up to ten seconds. */
    String next() throws InterruptedException {
      String line = lines.poll(10, TimeUnit.SECONDS);
      assertNotNull(line, "no line within ten seconds");
      return line;
    }

    /** The next line with events, skipping progress lines. */
    String nextEvents() throws InterruptedException {
      while (true) {
        String line = next();
        if (!line.endsWith("\"events\":[]}")) {
          return line;
        }
      }
    }

    long appliedIndex() {
      return Long.parseLong(response.headers().firstValue("Keel-Applied-Index").orElseThrow());
    }

    @Override
    public void close() {
      response.body().close();
    }
  }

  static String putEvent(String key, String value) {
    return "{\"type\":\"put\",\"key\":\"" + key + "\",\"value\":\"" + b64(value) + "\"}";
  }

  static String deleteEvent(String key) {
    return "{\"type\":\"delete\",\"key\":\"" + key + "\"}";
  }

  static String line(long version, String... events) {
    return "{\"version\":" + version + ",\"events\":[" + String.join(",", events) + "]}";
  }

  @Test
  void aFollowerStreamsPutsDeletesAndTransactionsUnderAPrefix() throws Exception {
    try (Watch w = new Watch(follower, "prefix=cfg%2F")) {
      assertEquals(200, w.response.statusCode());
      assertEquals(
          "application/x-ndjson", w.response.headers().firstValue("Content-Type").orElseThrow());
      long start = w.appliedIndex();
      long v1 = put("cfg%2Fa", "1");
      assertTrue(v1 > start);
      put("other", "x");
      assertEquals(v1, delete("cfg%2Fa"));
      long v3 =
          txn(
              "{\"puts\":[{\"key\":\"cfg/b\",\"value\":\""
                  + b64("2")
                  + "\"},{\"key\":\"elsewhere\",\"value\":\"\"}],"
                  + "\"deletes\":[{\"key\":\"cfg/missing\"}]}");
      assertEquals(line(v1, putEvent("cfg/a", "1")), w.nextEvents());
      // A delete answers with the version it removed; its event carries the delete's own index.
      String deleted = w.nextEvents();
      long v2 = number(deleted, "version");
      assertTrue(v2 > v1 && v2 < v3, deleted);
      assertEquals(line(v2, deleteEvent("cfg/a")), deleted);
      // Only the transaction's changes under the prefix, in one line.
      assertEquals(line(v3, putEvent("cfg/b", "2")), w.nextEvents());
    }
  }

  @Test
  void aStreamResumesFromAnyVersionItStillHolds() throws Exception {
    long v1 = put("res%2Fa", "1");
    long v2 = put("res%2Fb", "2");
    long v3 = put("res%2Fa", "3");
    try (Watch w = new Watch(leader, "prefix=res%2F&from=" + v1)) {
      assertEquals(line(v1, putEvent("res/a", "1")), w.nextEvents());
      assertEquals(line(v2, putEvent("res/b", "2")), w.nextEvents());
      assertEquals(line(v3, putEvent("res/a", "3")), w.nextEvents());
    }
    // Cut off after v2: resume one past it.
    try (Watch w = new Watch(follower, "prefix=res%2F&from=" + (v2 + 1))) {
      assertEquals(line(v3, putEvent("res/a", "3")), w.nextEvents());
      long v4 = put("res%2Fc", "4");
      assertEquals(line(v4, putEvent("res/c", "4")), w.nextEvents());
    }
    try (Watch w = new Watch(leader, "key=res%2Fa&from=" + v1)) {
      assertEquals(line(v1, putEvent("res/a", "1")), w.nextEvents());
      assertEquals(line(v3, putEvent("res/a", "3")), w.nextEvents());
    }
  }

  @Test
  void keysAreDecodedAndMatchedExactly() throws Exception {
    try (Watch w = new Watch(leader, "key=sp%20ace%2B%C3%A9")) {
      put("sp%20ace%2B%C3%A9x", "longer");
      long v = put("sp%20ace%2B%C3%A9", "v");
      assertEquals(line(v, putEvent("sp ace+é", "v")), w.nextEvents());
    }
  }

  @Test
  void anIdleStreamSaysHowFarItHasLooked() throws Exception {
    long before = put("idle-other", "x");
    try (Watch w = new Watch(leader, "key=idle-nothing")) {
      long start = w.appliedIndex();
      assertTrue(start >= before);
      assertEquals(line(start), w.next());
      long v = put("idle-other", "y");
      // Within a few progress lines the version reaches the write it did not report.
      long seen = start;
      for (int i = 0; i < 20 && seen < v; i++) {
        String l = w.next();
        assertTrue(l.endsWith("\"events\":[]}"), l);
        seen = number(l, "version");
      }
      assertTrue(seen >= v, "progress reached " + seen + ", wrote " + v);
    }
  }

  @Test
  void refusesBadRequests() throws Exception {
    String[] bad = {
      "",
      "key=a&prefix=b",
      "nope=1&key=a",
      "key=",
      "key=a&from=0",
      "key=a&from=-1",
      "key=a&from=01",
      "key=a&from=x",
      "key=a&from=99999999999999999999",
      "key=%FF",
      "prefix=%C3",
    };
    for (String q : bad) {
      HttpResponse<String> r = send(req(leader, "/v1/watch?" + q).GET().build());
      assertEquals(400, r.statusCode(), q + ": " + r.body());
    }
    assertEquals(
        405,
        send(req(leader, "/v1/watch?key=a").POST(HttpRequest.BodyPublishers.noBody()).build())
            .statusCode());
    assertEquals(
        401,
        send(HttpRequest.newBuilder(URI.create(cluster.url(leader) + "/v1/watch?key=a")).build())
            .statusCode());
  }

  @Test
  void aVersionNoLongerHeldIsRefusedAndAStreamThatFallsBehindEnds() throws Exception {
    long first = put("old%2Fa", "1");
    // More changes than the history holds.
    for (int i = 0; i < 25; i++) {
      StringBuilder puts = new StringBuilder();
      for (int k = 0; k < 10; k++) {
        puts.append(k == 0 ? "" : ",")
            .append("{\"key\":\"old/")
            .append(k)
            .append("\",\"value\":\"\"}");
      }
      txn("{\"puts\":[" + puts + "]}");
    }
    HttpResponse<String> gone =
        send(req(follower, "/v1/watch?prefix=old%2F&from=" + first).GET().build());
    assertEquals(410, gone.statusCode(), gone.body());
    long oldest = number(gone.body(), "oldest_version");
    assertTrue(oldest > first);
    assertTrue(gone.body().contains("\"error\":\"compacted\""), gone.body());

    // A client that stops reading: its stream blocks, the history moves past it, and the stream
    // ends with a compacted line once the client reads again.
    String value = "v".repeat(256 << 10);
    long from = put("slow%2Fstart", "x");
    try (Socket s = new Socket()) {
      s.setReceiveBufferSize(4096);
      s.connect(
          new java.net.InetSocketAddress(LocalCluster.LOOPBACK, cluster.ports.get(leader)[1]));
      s.setSoTimeout(30_000);
      String request =
          "GET /v1/watch?prefix=slow%2F&from="
              + from
              + " HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer client-token\r\n"
              + "Connection: close\r\n\r\n";
      s.getOutputStream().write(request.getBytes(StandardCharsets.UTF_8));
      for (int i = 0; i < 80; i++) {
        put("slow%2F" + i, value);
      }
      InputStream in = s.getInputStream();
      ByteArrayOutputStream got = new ByteArrayOutputStream();
      in.transferTo(got);
      String all = got.toString(StandardCharsets.UTF_8);
      assertTrue(all.startsWith("HTTP/1.1 200"), all.substring(0, Math.min(200, all.length())));
      assertTrue(all.contains("\"version\":" + from + ","), "the first line was sent");
      assertTrue(
          all.contains("{\"error\":\"compacted\",\"oldest_version\":"),
          all.substring(Math.max(0, all.length() - 300)));
      assertTrue(all.endsWith("0\r\n\r\n"), "the stream ends cleanly");
    }
    String metrics = send(req(leader, "/metrics").GET().build()).body();
    assertTrue(metrics.contains("keel_watch_compacted_total "), metrics);
    assertTrue(metrics.contains("keel_watch_history_bytes "), metrics);
    assertTrue(metrics.contains("keel_watch_history_changes "), metrics);
  }

  @Test
  void aRestartedNodeServesFromItsSnapshotOnAndClosingEndsStreams() throws Exception {
    // Enough entries for a snapshot (LocalCluster takes one every 50).
    for (int i = 0; i < 60; i++) {
      put("snap%2F" + (i % 5), "v" + i);
    }
    try (Watch w = new Watch(follower, "prefix=snap%2F")) {
      cluster.shutdown(follower);
      // The server ends the stream when it stops.
      String l;
      do {
        l = w.next();
      } while (!l.equals(END));
    }
    cluster.start(follower);
    long snapshot = 0;
    for (int i = 0; i < 200 && snapshot == 0; i++) {
      String status = send(req(follower, "/v1/status").GET().build()).body();
      snapshot = number(status, "snapshot_index");
      Thread.sleep(20);
    }
    assertTrue(snapshot > 0);
    HttpResponse<String> gone =
        send(req(follower, "/v1/watch?prefix=snap%2F&from=" + snapshot).GET().build());
    assertEquals(410, gone.statusCode(), gone.body());
    assertEquals(snapshot + 1, number(gone.body(), "oldest_version"));
    long v = put("snap%2Fafter", "z");
    try (Watch w = new Watch(follower, "prefix=snap%2F&from=" + (snapshot + 1))) {
      String l;
      do {
        l = w.nextEvents();
      } while (number(l, "version") < v);
      assertEquals(line(v, putEvent("snap/after", "z")), l);
    }
  }

  @Test
  void streamsAreCountedWhileOpen() throws Exception {
    List<Watch> open = new ArrayList<>();
    try {
      for (int i = 0; i < 3; i++) {
        open.add(new Watch(leader, "key=count"));
      }
      String metrics = send(req(leader, "/metrics").GET().build()).body();
      java.util.regex.Matcher m =
          java.util.regex.Pattern.compile("keel_watch_streams (\\d+)").matcher(metrics);
      assertTrue(m.find(), metrics);
      assertTrue(Double.parseDouble(m.group(1)) >= 3, m.group());
    } finally {
      open.forEach(Watch::close);
    }
  }
}
