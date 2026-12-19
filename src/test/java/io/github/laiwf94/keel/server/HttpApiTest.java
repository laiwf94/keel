package io.github.laiwf94.keel.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.kv.KvMachine;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class HttpApiTest {
  @TempDir static Path tmp;
  LocalCluster cluster;
  String leader;
  String follower;
  final HttpClient http = HttpClient.newHttpClient();

  @BeforeAll
  void start() throws Exception {
    cluster = new LocalCluster(tmp, 3);
    cluster.clientToken = java.util.Optional.of("client-token");
    cluster.adminToken = java.util.Optional.of("admin-token");
    cluster.startAll();
    leader = cluster.leaderId();
    follower = cluster.ports.keySet().stream().filter(k -> !k.equals(leader)).findFirst().get();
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

  HttpResponse<String> put(String key, String value, String... headers) throws Exception {
    HttpRequest.Builder b =
        req(leader, "/v1/kv/" + key).PUT(HttpRequest.BodyPublishers.ofString(value));
    for (int i = 0; i < headers.length; i += 2) {
      b.header(headers[i], headers[i + 1]);
    }
    return send(b.build());
  }

  HttpResponse<String> get(String node, String key) throws Exception {
    return send(req(node, "/v1/kv/" + key).GET().build());
  }

  /**
   * The JDK server writes a response's headers and body separately. With Nagle's algorithm on, the
   * body waits for the client's delayed ACK, about 40 ms on Linux, so every request took over 40
   * ms. Keep-alive requests on one connection must take a fraction of that.
   */
  @Test
  void responsesAreNotHeldBackByNagle() throws Exception {
    assertEquals("true", System.getProperty(HttpApi.NO_DELAY_PROPERTY));
    assertEquals(200, put("nagle", "x".repeat(100)).statusCode());
    long[] ms = new long[41];
    for (int i = 0; i < ms.length; i++) {
      long t0 = System.nanoTime();
      HttpResponse<String> r = send(req(leader, "/v1/kv/nagle?consistency=stale").GET().build());
      ms[i] = (System.nanoTime() - t0) / 1_000_000;
      assertEquals(200, r.statusCode());
    }
    java.util.Arrays.sort(ms);
    assertTrue(ms[ms.length / 2] < 20, "median " + ms[ms.length / 2] + " ms");
  }

  /** Sends a request line the HTTP client would refuse to build; returns the status code. */
  int raw(String requestLine) throws IOException {
    try (java.net.Socket sock =
        new java.net.Socket(LocalCluster.LOOPBACK, cluster.ports.get(leader)[1])) {
      String req =
          requestLine
              + "\r\nHost: x\r\nAuthorization: Bearer client-token\r\nConnection: close\r\n\r\n";
      sock.getOutputStream().write(req.getBytes(StandardCharsets.UTF_8));
      String resp = new String(sock.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
      return Integer.parseInt(resp.substring(9, 12));
    }
  }

  static long number(String json, String field) {
    Matcher m = Pattern.compile("\"" + field + "\":(\\d+)").matcher(json);
    assertTrue(m.find(), field + " in " + json);
    return Long.parseLong(m.group(1));
  }

  @Test
  void putGetDeleteWithVersions() throws Exception {
    HttpResponse<String> p = put("fruit", "apple");
    assertEquals(200, p.statusCode(), p.body());
    long v1 = number(p.body(), "version");
    assertEquals("\"" + v1 + "\"", p.headers().firstValue("ETag").orElseThrow());

    HttpResponse<String> g = get(leader, "fruit");
    assertEquals(200, g.statusCode());
    assertEquals("apple", g.body());
    assertEquals(Long.toString(v1), g.headers().firstValue("Keel-Version").orElseThrow());

    HttpResponse<String> conflict = put("fruit", "pear", "If-Match", "\"" + (v1 + 100) + "\"");
    assertEquals(412, conflict.statusCode());
    assertEquals(v1, number(conflict.body(), "current_version"));
    HttpResponse<String> cas = put("fruit", "pear", "If-Match", "\"" + v1 + "\"");
    assertEquals(200, cas.statusCode());
    assertEquals(412, put("fruit", "x", "If-None-Match", "*").statusCode());
    assertEquals(200, put("veg", "leek", "If-None-Match", "*").statusCode());

    HttpResponse<String> del =
        send(req(leader, "/v1/kv/fruit").DELETE().header("If-Match", "1").build());
    assertEquals(412, del.statusCode());
    del = send(req(leader, "/v1/kv/fruit").DELETE().build());
    assertEquals(200, del.statusCode());
    assertEquals(number(cas.body(), "version"), number(del.body(), "deleted_version"));
    assertEquals(404, get(leader, "fruit").statusCode());
    HttpResponse<Void> head =
        http.send(
            req(leader, "/v1/kv/veg").method("HEAD", HttpRequest.BodyPublishers.noBody()).build(),
            HttpResponse.BodyHandlers.discarding());
    assertEquals(200, head.statusCode());
  }

  /** The key's size and TTL count in the node's state machine, read on its event loop. */
  long[] held(String node, String key) throws Exception {
    KeelServer s = cluster.servers.get(node);
    KvMachine kv = (KvMachine) s.loop().machine();
    ReadResult<long[]> r =
        s.loop()
            .read(
                Consistency.STALE,
                () -> new long[] {kv.size(), kv.expiringCount(), kv.get(key).isPresent() ? 1 : 0})
            .get(5, java.util.concurrent.TimeUnit.SECONDS);
    if (r instanceof ReadResult.Value<long[]> v) {
      return v.value();
    }
    throw new AssertionError("read failed: " + r);
  }

  @Test
  void aKeyWithATtlExpiresOnEveryNodeThroughTheLog() throws Exception {
    HttpResponse<String> p = put("lease-holder?ttl_ms=300", "me");
    assertEquals(200, p.statusCode(), p.body());
    assertEquals(200, put("lease-plain", "stays").statusCode());
    assertEquals("me", get(leader, "lease-holder").body());
    // The leader's sweeper proposes an EXPIRE once the deadline passes; every node applies it and
    // frees the key, so it disappears from reads everywhere and from memory on every replica.
    long deadline = System.nanoTime() + java.time.Duration.ofSeconds(10).toNanos();
    for (String node : cluster.servers.keySet()) {
      while (held(node, "lease-holder")[1] != 0) {
        assertTrue(System.nanoTime() < deadline, "not swept on " + node);
        Thread.sleep(10);
      }
      assertEquals(0, held(node, "lease-holder")[2]);
      assertEquals(1, held(node, "lease-plain")[2]);
    }
    assertEquals(404, get(leader, "lease-holder").statusCode());
    assertEquals("stays", get(leader, "lease-plain").body());
    // A plain put over a key with a TTL clears it.
    assertEquals(200, put("lease-cleared?ttl_ms=200", "a").statusCode());
    assertEquals(200, put("lease-cleared", "b").statusCode());
    Thread.sleep(400);
    assertEquals("b", get(leader, "lease-cleared").body());
  }

  @Test
  void badTtlsAreRefused() throws Exception {
    for (String q :
        new String[] {
          "ttl_ms=0",
          "ttl_ms=-5",
          "ttl_ms=abc",
          "ttl_ms=",
          "ttl_ms=010",
          "ttl_ms=%2B10",
          "ttl_ms=" + (io.github.laiwf94.keel.kv.Command.MAX_TTL_MS + 1),
          "ttl_ms=99999999999999999999",
          "ttl=10",
          "ttl_ms=10&x=1"
        }) {
      HttpResponse<String> r = put("bad-ttl?" + q, "v");
      assertEquals(400, r.statusCode(), q + ": " + r.body());
    }
    assertEquals(404, get(leader, "bad-ttl").statusCode());
  }

  @Test
  void everyConsistencyLevelReadsTheWrite() throws Exception {
    put("c", "1");
    for (String c : new String[] {"linearizable", "lease", "stale"}) {
      HttpResponse<String> g = send(req(leader, "/v1/kv/c?consistency=" + c).GET().build());
      assertEquals(200, g.statusCode(), c);
      assertEquals("1", g.body());
    }
    assertEquals(
        400, send(req(leader, "/v1/kv/c?consistency=eventual").GET().build()).statusCode());
    // A linearizable read on a follower sees the write the leader acknowledged.
    HttpResponse<String> onFollower = send(req(follower, "/v1/kv/c").GET().build());
    assertEquals(200, onFollower.statusCode(), onFollower.body());
    assertEquals("1", onFollower.body());
    // A stale read on a follower answers locally instead of redirecting.
    HttpResponse<String> stale = send(req(follower, "/v1/kv/c?consistency=stale").GET().build());
    assertTrue(stale.statusCode() == 200 || stale.statusCode() == 404);
  }

  @Test
  void followersRedirectToTheLeader() throws Exception {
    HttpResponse<String> g = send(req(follower, "/v1/kv/x?consistency=lease").GET().build());
    assertEquals(307, g.statusCode());
    assertEquals(
        cluster.url(leader) + "/v1/kv/x?consistency=lease",
        g.headers().firstValue("Location").orElseThrow());
    assertEquals(leader, g.headers().firstValue("Keel-Leader").orElseThrow());
    HttpResponse<String> p =
        send(req(follower, "/v1/kv/x").PUT(HttpRequest.BodyPublishers.ofString("v")).build());
    assertEquals(307, p.statusCode());
    HttpResponse<String> s =
        send(req(follower, "/v1/sessions").POST(HttpRequest.BodyPublishers.noBody()).build());
    assertEquals(307, s.statusCode());
  }

  @Test
  void sessionRetriesApplyOnce() throws Exception {
    HttpResponse<String> s =
        send(req(leader, "/v1/sessions").POST(HttpRequest.BodyPublishers.noBody()).build());
    assertEquals(201, s.statusCode());
    String client = Long.toString(number(s.body(), "client_id"));
    HttpResponse<String> first = put("counter", "1", "Keel-Client", client, "Keel-Seq", "1");
    put("counter", "other");
    HttpResponse<String> retry = put("counter", "1", "Keel-Client", client, "Keel-Seq", "1");
    assertEquals(200, retry.statusCode());
    assertEquals(number(first.body(), "version"), number(retry.body(), "version"));
    assertEquals("other", get(leader, "counter").body(), "the retry must not apply again");
    assertEquals(200, put("counter", "2", "Keel-Client", client, "Keel-Seq", "2").statusCode());
    assertEquals(409, put("counter", "1", "Keel-Client", client, "Keel-Seq", "1").statusCode());
    assertEquals(410, put("counter", "1", "Keel-Client", "999999", "Keel-Seq", "1").statusCode());
    assertEquals(400, put("counter", "1", "Keel-Client", client).statusCode());
    assertEquals(400, put("counter", "1", "Keel-Client", "x", "Keel-Seq", "1").statusCode());
    assertEquals(400, put("counter", "1", "Keel-Client", "0", "Keel-Seq", "1").statusCode());
  }

  /**
   * With Keel-Acked a session has several writes in flight: they apply in the order they arrive,
   * each retry gets its own first result, and only what the client acknowledged becomes stale.
   */
  @Test
  void aSessionWindowKeepsTheResultOfEveryWriteInFlight() throws Exception {
    HttpResponse<String> s =
        send(req(leader, "/v1/sessions").POST(HttpRequest.BodyPublishers.noBody()).build());
    String client = Long.toString(number(s.body(), "client_id"));
    HttpResponse<String> two =
        put("w2", "b", "Keel-Client", client, "Keel-Seq", "2", "Keel-Acked", "0");
    HttpResponse<String> one =
        put("w1", "a", "Keel-Client", client, "Keel-Seq", "1", "Keel-Acked", "0");
    assertEquals(200, two.statusCode(), two.body());
    assertEquals(200, one.statusCode(), "the earlier number still applies: " + one.body());
    assertTrue(number(one.body(), "version") > number(two.body(), "version"));
    put("w1", "other");
    put("w2", "other");
    List<HttpResponse<String>> firsts = List.of(one, two);
    for (int i = 0; i < firsts.size(); i++) {
      HttpResponse<String> first = firsts.get(i);
      String seq = Integer.toString(i + 1);
      HttpResponse<String> retry =
          put("w" + seq, "x", "Keel-Client", client, "Keel-Seq", seq, "Keel-Acked", "0");
      assertEquals(200, retry.statusCode());
      assertEquals(number(first.body(), "version"), number(retry.body(), "version"));
    }
    assertEquals("other", get(leader, "w1").body(), "no retry applied again");
    HttpResponse<String> del =
        send(
            req(leader, "/v1/kv/w1")
                .DELETE()
                .header("Keel-Client", client)
                .header("Keel-Seq", "4")
                .header("Keel-Acked", "2")
                .build());
    assertEquals(200, del.statusCode(), del.body());
    HttpResponse<String> t =
        txn(
            leader,
            "{\"puts\":[{\"key\":\"w3\",\"value\":\"YQ==\"}]}",
            "Keel-Client",
            client,
            "Keel-Seq",
            "3",
            "Keel-Acked",
            "2");
    assertEquals(200, t.statusCode(), "3 is still in the window above the floor of 2");
    assertEquals(
        409,
        put("w2", "x", "Keel-Client", client, "Keel-Seq", "2", "Keel-Acked", "0").statusCode(),
        "an acknowledged number is stale");
    for (String[] bad :
        new String[][] {
          {"Keel-Client", client, "Keel-Seq", "5", "Keel-Acked", "5"},
          {"Keel-Client", client, "Keel-Seq", "5", "Keel-Acked", "-1"},
          {"Keel-Client", client, "Keel-Seq", "5", "Keel-Acked", "x"},
          {"Keel-Acked", "0"},
        }) {
      assertEquals(400, put("w9", "x", bad).statusCode(), String.join(" ", bad));
    }
    assertEquals(404, get(leader, "w9").statusCode());
  }

  @Test
  void malformedInputIsRefusedBeforeAnythingIsProposed() throws Exception {
    long before = cluster.servers.get(leader).loop().status().lastIndex();
    assertEquals(400, raw("GET /v1/kv/%ZZ HTTP/1.1"));
    assertEquals(400, raw("GET /v1/kv/%4 HTTP/1.1"));
    assertEquals(400, raw("GET /v1/kv/caf\u00e9 HTTP/1.1"));
    assertEquals(400, get(leader, "a%0Ab").statusCode());
    assertEquals(400, get(leader, "%C3%28").statusCode());
    assertEquals(400, get(leader, "k".repeat(1025)).statusCode());
    assertEquals(400, get(leader, "k".repeat(3100)).statusCode());
    assertEquals(400, put("k", "v", "If-Match", "abc").statusCode());
    assertEquals(400, put("k", "v", "If-Match", "1", "If-None-Match", "*").statusCode());
    assertEquals(400, put("k", "v", "If-None-Match", "\"3\"").statusCode());
    assertEquals(
        400,
        send(req(leader, "/v1/kv/k").DELETE().header("If-None-Match", "*").build()).statusCode());
    // Too large by its declared length: refused without reading the body.
    HttpResponse<String> big =
        send(
            req(leader, "/v1/kv/big")
                .PUT(HttpRequest.BodyPublishers.ofByteArray(new byte[(1 << 20) + 1]))
                .build());
    assertEquals(413, big.statusCode());
    // No Content-Length at all (chunked).
    HttpResponse<String> chunked =
        send(
            req(leader, "/v1/kv/k")
                .PUT(
                    HttpRequest.BodyPublishers.ofInputStream(
                        () -> new ByteArrayInputStream(new byte[] {1})))
                .build());
    assertEquals(411, chunked.statusCode());
    assertEquals(before, cluster.servers.get(leader).loop().status().lastIndex());
    // Keys with slashes, spaces and non-ASCII characters round-trip when percent-encoded.
    assertEquals(200, put("a%2Fb%20c%E2%82%AC", "ok").statusCode());
    assertEquals("ok", get(leader, "a%2Fb%20c%E2%82%AC").body());
  }

  @Test
  void tokensAreRequired() throws Exception {
    HttpRequest noToken =
        HttpRequest.newBuilder(URI.create(cluster.url(leader) + "/v1/kv/k")).build();
    assertEquals(401, send(noToken).statusCode());
    HttpRequest wrong =
        HttpRequest.newBuilder(URI.create(cluster.url(leader) + "/v1/status"))
            .header("Authorization", "Bearer nope")
            .build();
    assertEquals(401, send(wrong).statusCode());
    HttpRequest basic =
        HttpRequest.newBuilder(URI.create(cluster.url(leader) + "/v1/status"))
            .header("Authorization", "Basic abc")
            .build();
    assertEquals(401, send(basic).statusCode());
    // The client token does not grant membership changes.
    HttpResponse<String> add =
        send(
            req(leader, "/v1/members?id=n9&peer=127.0.0.1:1&client=127.0.0.1:2")
                .POST(HttpRequest.BodyPublishers.noBody())
                .build());
    assertEquals(401, add.statusCode());
  }

  HttpResponse<String> transfer(String node, String query, String token) throws Exception {
    return send(
        HttpRequest.newBuilder(URI.create(cluster.url(node) + "/v1/leader" + query))
            .header("Authorization", "Bearer " + token)
            .POST(HttpRequest.BodyPublishers.noBody())
            .build());
  }

  @Test
  void leaderTransferEndpointChecksItsInputWithoutMovingLeadership() throws Exception {
    long term = cluster.servers.get(leader).loop().status().term();
    assertEquals(401, transfer(leader, "", "client-token").statusCode());
    assertEquals(401, transfer(leader, "", "nope").statusCode());
    assertEquals(
        405,
        send(req(leader, "/v1/leader").header("Authorization", "Bearer admin-token").GET().build())
            .statusCode());
    HttpResponse<String> bad = transfer(leader, "?to=n%2F1", "admin-token");
    assertEquals(400, bad.statusCode(), bad.body());
    HttpResponse<String> stranger = transfer(leader, "?to=n42", "admin-token");
    assertEquals(409, stranger.statusCode(), stranger.body());
    assertTrue(stranger.body().contains("not a voter"), stranger.body());
    // Asking the leader to hand over to itself changes nothing.
    HttpResponse<String> self = transfer(leader, "?to=" + leader, "admin-token");
    assertEquals(200, self.statusCode(), self.body());
    assertTrue(self.body().contains("\"leader\":\"" + leader + "\""), self.body());
    // A follower points at the leader, keeping the query.
    HttpResponse<String> moved = transfer(follower, "?to=" + follower, "admin-token");
    assertEquals(307, moved.statusCode(), moved.body());
    assertEquals(
        cluster.url(leader) + "/v1/leader?to=" + follower,
        moved.headers().firstValue("Location").orElseThrow());
    assertEquals(leader, cluster.leaderId());
    assertEquals(term, cluster.servers.get(leader).loop().status().term());
  }

  @Test
  void membershipEndpoints() throws Exception {
    HttpResponse<String> list = send(req(leader, "/v1/members").GET().build());
    assertEquals(200, list.statusCode());
    assertTrue(list.body().contains("\"voter\":true"));
    HttpRequest.Builder admin =
        HttpRequest.newBuilder(
                URI.create(
                    cluster.url(leader) + "/v1/members?id=n9&peer=127.0.0.1:1&client=127.0.0.1:2"))
            .header("Authorization", "Bearer admin-token");
    HttpResponse<String> add = send(admin.POST(HttpRequest.BodyPublishers.noBody()).build());
    assertEquals(200, add.statusCode(), add.body());
    assertTrue(add.body().contains("\"n9\""));
    HttpResponse<String> again = send(admin.POST(HttpRequest.BodyPublishers.noBody()).build());
    assertEquals(409, again.statusCode(), again.body());
    HttpResponse<String> bad =
        send(
            HttpRequest.newBuilder(URI.create(cluster.url(leader) + "/v1/members?id=bad%20id"))
                .header("Authorization", "Bearer admin-token")
                .POST(HttpRequest.BodyPublishers.noBody())
                .build());
    assertEquals(400, bad.statusCode());
    HttpRequest.Builder remove =
        HttpRequest.newBuilder(URI.create(cluster.url(leader) + "/v1/members/n9"))
            .header("Authorization", "Bearer admin-token");
    HttpResponse<String> removed = send(remove.DELETE().build());
    assertEquals(200, removed.statusCode(), removed.body());
    assertTrue(!removed.body().contains("\"n9\""));
    HttpResponse<String> badId =
        send(
            HttpRequest.newBuilder(URI.create(cluster.url(leader) + "/v1/members/bad%20id"))
                .header("Authorization", "Bearer admin-token")
                .DELETE()
                .build());
    assertEquals(400, badId.statusCode());
    HttpResponse<String> onFollower =
        send(
            HttpRequest.newBuilder(URI.create(cluster.url(follower) + "/v1/members/n9"))
                .header("Authorization", "Bearer admin-token")
                .DELETE()
                .build());
    assertEquals(307, onFollower.statusCode());
  }

  @Test
  void operationalEndpoints() throws Exception {
    HttpResponse<String> status = send(req(leader, "/v1/status").GET().build());
    assertEquals(200, status.statusCode());
    assertTrue(status.body().contains("\"role\":\"leader\""), status.body());
    HttpResponse<String> metrics =
        send(HttpRequest.newBuilder(URI.create(cluster.url(leader) + "/metrics")).build());
    assertEquals(200, metrics.statusCode());
    assertTrue(metrics.body().contains("keel_raft_leader 1"));
    assertTrue(metrics.body().contains("keel_peer_sent_total"));
    HttpResponse<String> health =
        send(HttpRequest.newBuilder(URI.create(cluster.url(follower) + "/healthz")).build());
    assertEquals("ok\n", health.body());
    assertEquals(404, send(req(leader, "/nope").GET().build()).statusCode());
    assertEquals(
        405,
        send(req(leader, "/v1/kv/k").POST(HttpRequest.BodyPublishers.noBody()).build())
            .statusCode());
    assertEquals(405, send(req(leader, "/v1/status").DELETE().build()).statusCode());
    assertEquals(405, send(req(leader, "/v1/members/x").GET().build()).statusCode());
    HttpResponse<String> withId =
        send(req(leader, "/v1/status").header("X-Request-Id", "abc-123").build());
    assertEquals("abc-123", withId.headers().firstValue("X-Request-Id").orElseThrow());
    HttpResponse<String> badId =
        send(req(leader, "/v1/status").header("X-Request-Id", "bad id!").build());
    assertTrue(badId.headers().firstValue("X-Request-Id").orElseThrow().length() >= 32);
  }

  @Test
  void addressParsing() {
    assertEquals(7000, KeelServer.address("[::1]:7000").getPort());
    assertEquals("localhost", KeelServer.address("localhost:1").getHostString());
    assertThrows(IllegalArgumentException.class, () -> KeelServer.address("nohost"));
    assertThrows(IllegalArgumentException.class, () -> KeelServer.address("h:"));
    assertThrows(IllegalArgumentException.class, () -> KeelServer.address("h:x"));
    assertTrue(StandardCharsets.UTF_8.name().length() > 0);
  }

  HttpResponse<String> scan(String node, String query) throws Exception {
    return send(req(node, "/v1/kv?" + query).GET().build());
  }

  static java.util.List<String> scannedKeys(String json) {
    java.util.List<String> keys = new java.util.ArrayList<>();
    Matcher m = Pattern.compile("\\{\"key\":\"([^\"]*)\"").matcher(json);
    while (m.find()) {
      keys.add(m.group(1));
    }
    return keys;
  }

  static String token(String json) {
    Matcher m = Pattern.compile("\"next_page_token\":\"([^\"]+)\"").matcher(json);
    return m.find() ? m.group(1) : null;
  }

  @Test
  void prefixScansPageThroughKeysInOrder() throws Exception {
    java.util.List<String> written = new java.util.ArrayList<>();
    for (int i = 24; i >= 0; i--) {
      String k = String.format("scan/p/%02d", i);
      assertEquals(200, put(k.replace("/", "%2F"), "v" + i).statusCode());
      written.add(0, k);
    }
    put("scan%2Fp", "outside");
    put("scan%2Fq", "outside");

    HttpResponse<String> all = scan(leader, "prefix=scan%2Fp%2F");
    assertEquals(200, all.statusCode(), all.body());
    assertEquals(written, scannedKeys(all.body()));
    assertTrue(all.body().contains("\"more\":false"), all.body());
    assertTrue(all.body().contains("\"value\":\"djA=\""), all.body()); // base64 of "v0"
    assertEquals(null, token(all.body()));
    long applied = Long.parseLong(all.headers().firstValue("Keel-Applied-Index").orElseThrow());
    assertTrue(applied >= 27);

    // Pages of 10: 10, 10 and 5 keys, each token continuing after the last key.
    java.util.List<String> paged = new java.util.ArrayList<>();
    String token = null;
    int pages = 0;
    do {
      HttpResponse<String> p =
          scan(leader, "prefix=scan/p/&limit=10" + (token == null ? "" : "&page_token=" + token));
      assertEquals(200, p.statusCode(), p.body());
      paged.addAll(scannedKeys(p.body()));
      token = token(p.body());
      pages++;
      assertEquals(token != null, p.body().contains("\"more\":true"), p.body());
    } while (token != null);
    assertEquals(written, paged);
    assertEquals(3, pages);

    // [start, end) and keys only.
    HttpResponse<String> range =
        scan(leader, "start=scan/p/05&end=scan/p/08&keys_only=true&consistency=lease");
    assertEquals(200, range.statusCode(), range.body());
    assertEquals(
        java.util.List.of("scan/p/05", "scan/p/06", "scan/p/07"), scannedKeys(range.body()));
    assertTrue(!range.body().contains("\"value\""), range.body());
    assertTrue(range.body().contains("\"version\":"), range.body());

    // A follower serves stale scans itself, linearizable ones through the leader, and redirects
    // lease scans, keeping the query.
    HttpResponse<String> stale = scan(follower, "prefix=scan/p/&consistency=stale&limit=1");
    assertEquals(200, stale.statusCode(), stale.body());
    HttpResponse<String> linearizable = scan(follower, "prefix=scan/p/&limit=2");
    assertEquals(200, linearizable.statusCode(), linearizable.body());
    assertEquals(java.util.List.of("scan/p/00", "scan/p/01"), scannedKeys(linearizable.body()));
    HttpResponse<String> redirected = scan(follower, "prefix=scan/p/&limit=1&consistency=lease");
    assertEquals(307, redirected.statusCode());
    assertEquals(
        cluster.url(leader) + "/v1/kv?prefix=scan/p/&limit=1&consistency=lease",
        redirected.headers().firstValue("Location").orElseThrow());
  }

  @Test
  void scanParametersAreChecked() throws Exception {
    put("scan%2Bplus", "x");
    // '+' is a plus sign in a prefix, as in a key's path, not a space.
    assertEquals(java.util.List.of("scan+plus"), scannedKeys(scan(leader, "prefix=scan+").body()));
    String[] bad = {
      "perfix=a",
      "limit=0",
      "limit=10001",
      "limit=x",
      "keys_only=yes",
      "consistency=eventual",
      "prefix=%C3%28",
      "prefix=a%0Ab",
      "end=" + "k".repeat(1025),
      "page_token=***",
      "page_token=",
      "page_token=wyg", // base64 of bytes that are not UTF-8
    };
    for (String q : bad) {
      HttpResponse<String> r = scan(leader, q);
      assertEquals(400, r.statusCode(), q + ": " + r.body());
    }
    assertEquals(400, raw("GET /v1/kv?prefix=caf\u00e9 HTTP/1.1"));
    assertEquals(400, raw("GET /v1/kv?prefix=%ZZ HTTP/1.1"));
    assertEquals(400, raw("GET /v1/kv?start=% HTTP/1.1"));
    assertEquals(
        405, send(req(leader, "/v1/kv").DELETE().build()).statusCode(), "scans are read-only");
    assertEquals(
        401,
        send(HttpRequest.newBuilder(URI.create(cluster.url(leader) + "/v1/kv?prefix=a")).build())
            .statusCode());
    // A malformed escape in a form-decoded parameter is a bad request, not a server error.
    assertEquals(400, raw("GET /v1/kv/k?consistency=%Z HTTP/1.1"));
    // No parameters at all scans every key from the start.
    assertEquals(200, scan(leader, "limit=1").statusCode());
    HttpResponse<String> everything = send(req(leader, "/v1/kv").GET().build());
    assertEquals(200, everything.statusCode());
    assertTrue(everything.body().startsWith("{\"kvs\":["), everything.body());
  }

  HttpResponse<String> txn(String node, String body, String... headers) throws Exception {
    HttpRequest.Builder b = req(node, "/v1/txn").POST(HttpRequest.BodyPublishers.ofString(body));
    for (int i = 0; i < headers.length; i += 2) {
      b.header(headers[i], headers[i + 1]);
    }
    return send(b.build());
  }

  static String b64(String s) {
    return java.util.Base64.getEncoder().encodeToString(s.getBytes(StandardCharsets.UTF_8));
  }

  @Test
  void transactionsApplyAllOrNothing() throws Exception {
    long va = number(put("txn%2Fa", "1").body(), "version");
    put("txn%2Fb", "old");

    // Every clause holds: both puts and the delete apply at one index.
    HttpResponse<String> ok =
        txn(
            leader,
            "{\"compares\":[{\"key\":\"txn/a\",\"version\":"
                + va
                + "},{\"key\":\"txn/b\",\"relation\":\"equal\",\"value\":\""
                + b64("old")
                + "\"},{\"key\":\"txn/none\",\"relation\":\"less\",\"version\":1}],"
                + "\"puts\":[{\"key\":\"txn/a\",\"value\":\""
                + b64("2")
                + "\"},{\"key\":\"txn/c\",\"value\":\""
                + b64("new")
                + "\",\"ttl_ms\":600000}],"
                + "\"deletes\":[{\"key\":\"txn/b\"}]}");
    assertEquals(200, ok.statusCode(), ok.body());
    long index = number(ok.body(), "version");
    assertTrue(index > va);
    HttpResponse<String> a = get(leader, "txn%2Fa");
    assertEquals("2", a.body());
    assertEquals(Long.toString(index), a.headers().firstValue("Keel-Version").orElseThrow());
    HttpResponse<String> c = get(leader, "txn%2Fc");
    assertEquals("new", c.body());
    assertEquals(Long.toString(index), c.headers().firstValue("Keel-Version").orElseThrow());
    assertEquals(404, get(leader, "txn%2Fb").statusCode());
    assertEquals(1, held(leader, "txn/c")[2]);

    // The second clause fails: nothing changes, and the answer names it.
    long before = cluster.servers.get(leader).loop().status().lastIndex();
    HttpResponse<String> failed =
        txn(
            leader,
            "{\"compares\":[{\"key\":\"txn/a\",\"relation\":\"greater\",\"version\":0},"
                + "{\"key\":\"txn/a\",\"relation\":\"not_equal\",\"value\":\""
                + b64("2")
                + "\"}],\"puts\":[{\"key\":\"txn/a\",\"value\":\""
                + b64("3")
                + "\"}],\"deletes\":[{\"key\":\"txn/c\"}]}");
    assertEquals(412, failed.statusCode(), failed.body());
    assertEquals(
        "{\"error\":\"compare failed\",\"failed_compare\":1,\"key\":\"txn/a\"}",
        failed.body().strip());
    assertEquals("2", get(leader, "txn%2Fa").body());
    assertEquals("new", get(leader, "txn%2Fc").body());
    assertTrue(cluster.servers.get(leader).loop().status().lastIndex() > before);

    // An empty transaction is a no-op that still goes through the log.
    HttpResponse<String> empty = txn(leader, "{}");
    assertEquals(200, empty.statusCode(), empty.body());
    assertTrue(number(empty.body(), "version") > index);

    // Keys from JSON escapes match keys from percent-encoded paths.
    HttpResponse<String> esc =
        txn(leader, "{\"puts\":[{\"key\":\"txn/caf\\u00e9 \\ud83d\\ude00\",\"value\":\"\"}]}");
    assertEquals(200, esc.statusCode(), esc.body());
    assertEquals(200, get(leader, "txn%2Fcaf%C3%A9%20%F0%9F%98%80").statusCode());
  }

  @Test
  void transactionsRetryUnderASessionAndFollowersRedirect() throws Exception {
    HttpResponse<String> s =
        send(req(leader, "/v1/sessions").POST(HttpRequest.BodyPublishers.noBody()).build());
    String client = Long.toString(number(s.body(), "client_id"));
    String create =
        "{\"compares\":[{\"key\":\"txn/once\",\"version\":0}],"
            + "\"puts\":[{\"key\":\"txn/once\",\"value\":\""
            + b64("first")
            + "\"}]}";
    HttpResponse<String> first = txn(leader, create, "Keel-Client", client, "Keel-Seq", "1");
    assertEquals(200, first.statusCode(), first.body());
    // The retry returns the first result instead of failing its clause now that the key exists.
    HttpResponse<String> retry = txn(leader, create, "Keel-Client", client, "Keel-Seq", "1");
    assertEquals(first.body(), retry.body());
    // A new request fails the clause, and its retry reports the same failure.
    HttpResponse<String> again = txn(leader, create, "Keel-Client", client, "Keel-Seq", "2");
    assertEquals(412, again.statusCode());
    put("txn%2Fonce", "gone");
    send(req(leader, "/v1/kv/txn%2Fonce").DELETE().build());
    assertEquals(again.body(), txn(leader, create, "Keel-Client", client, "Keel-Seq", "2").body());
    // A retry with a body that has fewer clauses still gets the number, without a key.
    HttpResponse<String> shorter = txn(leader, "{}", "Keel-Client", client, "Keel-Seq", "2");
    assertEquals(412, shorter.statusCode());
    assertEquals("{\"error\":\"compare failed\",\"failed_compare\":0}", shorter.body().strip());
    assertEquals(409, txn(leader, "{}", "Keel-Client", client, "Keel-Seq", "1").statusCode());
    assertEquals(410, txn(leader, "{}", "Keel-Client", "999999", "Keel-Seq", "1").statusCode());

    HttpResponse<String> redirected = txn(follower, "{}");
    assertEquals(307, redirected.statusCode());
    assertEquals(
        cluster.url(leader) + "/v1/txn", redirected.headers().firstValue("Location").orElseThrow());
  }

  @Test
  void malformedTransactionsAreRefusedBeforeAnythingIsProposed() throws Exception {
    long before = cluster.servers.get(leader).loop().status().lastIndex();
    String v = "\"" + b64("v") + "\"";
    String k1025 = "k".repeat(1025);
    StringBuilder many = new StringBuilder("{\"deletes\":[");
    for (int i = 0; i <= 128; i++) {
      many.append(i == 0 ? "" : ",").append("{\"key\":\"k").append(i).append("\"}");
    }
    many.append("]}");
    StringBuilder big = new StringBuilder("{\"puts\":[");
    for (int i = 0; i < 3; i++) {
      big.append(i == 0 ? "" : ",")
          .append("{\"key\":\"big")
          .append(i)
          .append("\",\"value\":\"")
          .append(java.util.Base64.getEncoder().encodeToString(new byte[(1 << 20) - 10]))
          .append("\"}");
    }
    big.append("]}");
    String[] bad = {
      "",
      "[]",
      "{\"compares\":{}}",
      "{\"compares\":null}",
      "{\"extra\":[]}",
      "{\"puts\":[1]}",
      "{\"puts\":[{\"value\":" + v + "}]}",
      "{\"puts\":[{\"key\":\"a\"}]}",
      "{\"puts\":[{\"key\":\"a\",\"value\":\"***\"}]}",
      "{\"puts\":[{\"key\":\"a\",\"value\":1}]}",
      "{\"puts\":[{\"key\":\"a\",\"value\":" + v + ",\"ttl_ms\":0}]}",
      "{\"puts\":[{\"key\":\"a\",\"value\":" + v + ",\"ttl_ms\":\"5\"}]}",
      "{\"puts\":[{\"key\":\"a\",\"value\":" + v + ",\"ttl_ms\":316224000001}]}",
      "{\"puts\":[{\"key\":\"a\",\"value\":" + v + ",\"version\":1}]}",
      "{\"puts\":[{\"key\":\"\",\"value\":" + v + "}]}",
      "{\"puts\":[{\"key\":\"" + k1025 + "\",\"value\":" + v + "}]}",
      "{\"puts\":[{\"key\":\"a\\nb\",\"value\":" + v + "}]}",
      "{\"puts\":[{\"key\":\"\\ud800\",\"value\":" + v + "}]}",
      "{\"puts\":[{\"key\":7,\"value\":" + v + "}]}",
      "{\"puts\":[{\"key\":\"a\",\"value\":" + v + "}],\"deletes\":[{\"key\":\"a\"}]}",
      "{\"deletes\":[{\"key\":\"a\",\"value\":" + v + "}]}",
      "{\"deletes\":[\"a\"]}",
      "{\"compares\":[{\"key\":\"a\"}]}",
      "{\"compares\":[{\"key\":\"a\",\"version\":1,\"value\":" + v + "}]}",
      "{\"compares\":[{\"key\":\"a\",\"version\":-1}]}",
      "{\"compares\":[{\"key\":\"a\",\"version\":1.0}]}",
      "{\"compares\":[{\"key\":\"a\",\"version\":true}]}",
      "{\"compares\":[{\"key\":\"a\",\"relation\":\"lt\",\"version\":1}]}",
      "{\"compares\":[{\"key\":\"a\",\"relation\":null,\"version\":1}]}",
      "{\"compares\":[{\"version\":1}]}",
      "{\"compares\":[{\"key\":\"a\",\"key\":\"b\",\"version\":1}]}",
      "{\"compares\":[[{\"key\":\"a\",\"version\":1}]]}",
      many.toString(),
      big.toString(),
    };
    for (String body : bad) {
      HttpResponse<String> r = txn(leader, body);
      assertEquals(
          400, r.statusCode(), body.substring(0, Math.min(body.length(), 200)) + ": " + r.body());
      assertTrue(r.body().startsWith("{\"error\":"), r.body());
    }
    // Invalid UTF-8 in the body.
    HttpResponse<String> utf8 =
        send(
            req(leader, "/v1/txn")
                .POST(HttpRequest.BodyPublishers.ofByteArray(new byte[] {'{', (byte) 0xC3, '}'}))
                .build());
    assertEquals(400, utf8.statusCode());
    assertEquals(400, send(req(leader, "/v1/txn?x=1").POST(body("{}")).build()).statusCode());
    assertEquals(405, send(req(leader, "/v1/txn").GET().build()).statusCode());
    assertEquals(
        401,
        send(HttpRequest.newBuilder(URI.create(cluster.url(leader) + "/v1/txn"))
                .POST(body("{}"))
                .build())
            .statusCode());
    // Too large by its declared length: refused without reading the body.
    HttpResponse<String> huge =
        send(
            req(leader, "/v1/txn")
                .POST(
                    HttpRequest.BodyPublishers.ofByteArray(
                        new byte[HttpApi.MAX_TXN_BODY_BYTES + 1]))
                .build());
    assertEquals(413, huge.statusCode());
    assertTrue(huge.body().contains("transaction larger than"), huge.body());
    assertEquals(before, cluster.servers.get(leader).loop().status().lastIndex());
  }

  static HttpRequest.BodyPublisher body(String s) {
    return HttpRequest.BodyPublishers.ofString(s);
  }
}
