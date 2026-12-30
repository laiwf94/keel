package io.github.laiwf94.keel.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import io.github.laiwf94.keel.client.KeelClient;
import io.github.laiwf94.keel.client.KeelException;
import io.github.laiwf94.keel.net.TestPki;
import io.github.laiwf94.keel.net.Tls;
import io.github.laiwf94.keel.raft.Feature;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The client API over HTTPS, and a Java client that verifies the server and pins its CA. */
class HttpsTest {
  @TempDir Path tmp;

  static byte[] b(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  static KeelClient client(List<URI> endpoints, Optional<SSLContext> tls, Duration retryFor) {
    return new KeelClient(
        new KeelClient.Options(endpoints, Optional.empty(), Duration.ofSeconds(1), retryFor, tls));
  }

  static KeelClient client(LocalCluster c, String first, Optional<SSLContext> tls, Duration retry) {
    List<URI> eps =
        c.ports.keySet().stream()
            .sorted((x, y) -> x.equals(first) ? -1 : y.equals(first) ? 1 : x.compareTo(y))
            .map(id -> URI.create(c.url(id)))
            .toList();
    return client(eps, tls, retry);
  }

  /** A one-node cluster whose client API presents {@code cert}. */
  static LocalCluster single(Path dir, Tls.Files cert) throws IOException {
    LocalCluster c = new LocalCluster(dir, 1);
    c.httpTls.put("n1", cert);
    return c.startAll();
  }

  /** The client gives up on this endpoint and says why; nothing reaches the server. */
  static KeelException refused(KeelClient k, String reason) {
    try (k) {
      KeelException e = assertThrows(KeelException.class, () -> k.put("k", b("v")));
      assertTrue(e.getMessage().startsWith("gave up: cannot reach https://"), e.getMessage());
      assertTrue(e.getMessage().contains(reason), e.getMessage());
      return e;
    }
  }

  @Test
  void tlsEverywhereServesAPinnedClientAndRedirectsOverHttps() throws Exception {
    TestPki ca = TestPki.ca(tmp.resolve("pki"), "keel-ca");
    try (LocalCluster c = new LocalCluster(tmp.resolve("c"), 3)) {
      for (String id : List.of("n1", "n2", "n3")) {
        Tls.Files f = ca.issue(id);
        c.peerTls.put(id, f);
        c.httpTls.put(id, f);
      }
      c.startAll();
      String leader = c.leaderId();
      String follower = c.ports.keySet().stream().filter(i -> !i.equals(leader)).findFirst().get();
      assertTrue(c.url(leader).startsWith("https://"));
      SSLContext pinned = Tls.trusting(ca.caCert());

      try (KeelClient k = client(c, follower, Optional.of(pinned), Duration.ofSeconds(15))) {
        k.openSession();
        long v = k.put("fruit", b("apple"));
        assertEquals(URI.create(c.url(leader)), k.current(), "followed the https redirect");
        var got = k.get("fruit", "linearizable").orElseThrow();
        assertEquals("apple", got.text());
        assertEquals(v, got.version());
        assertEquals(v, k.delete("fruit"));
      }

      try (HttpClient h = HttpClient.newBuilder().sslContext(pinned).build()) {
        HttpResponse<String> r =
            h.send(
                HttpRequest.newBuilder(
                        URI.create(c.url(follower) + "/v1/kv/fruit?consistency=lease"))
                    .build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(307, r.statusCode());
        assertEquals(
            c.url(leader) + "/v1/kv/fruit?consistency=lease",
            r.headers().firstValue("Location").orElseThrow());
        HttpResponse<String> health =
            h.send(
                HttpRequest.newBuilder(URI.create(c.url(follower) + "/healthz")).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, health.statusCode());
        assertEquals(HttpClient.Version.HTTP_1_1, health.version());
        assertEquals("TLSv1.3", health.sslSession().orElseThrow().getProtocol());
      }
    }
  }

  @Test
  void theClientRefusesAServerItCannotVerify() throws Exception {
    TestPki ca = TestPki.ca(tmp.resolve("pki"), "keel-ca");
    TestPki other = TestPki.ca(tmp.resolve("other"), "other-ca");
    Duration retry = Duration.ofMillis(400);
    try (LocalCluster c = single(tmp.resolve("good"), ca.issue("n1"))) {
      List<URI> eps = List.of(URI.create(c.url("n1")));
      c.leaderId();
      // The leader raises the feature version through the log on its own; let that land first.
      FeatureGateTest.awaitVersion(c, Feature.LATEST);
      long applied = c.servers.get("n1").loop().status().appliedIndex();
      // A client that trusts another CA, or only the JDK's default CAs, never sends a request.
      KeelException wrongCa =
          refused(
              client(eps, Optional.of(Tls.trusting(other.caCert())), retry),
              "PKIX path building failed");
      assertEquals(0, wrongCa.status(), "no HTTP status: the handshake failed");
      refused(client(eps, Optional.empty(), retry), "PKIX path building failed");
      // Plain HTTP to the HTTPS port gets no answer.
      try (KeelClient plain =
          client(
              List.of(URI.create("http://127.0.0.1:" + c.ports.get("n1")[1])),
              Optional.empty(),
              retry)) {
        KeelException e = assertThrows(KeelException.class, () -> plain.status());
        assertTrue(e.getMessage().startsWith("gave up"), e.getMessage());
      }
      // TLS 1.2 is not offered.
      SSLParameters tls12 = new SSLParameters();
      tls12.setProtocols(new String[] {"TLSv1.2"});
      try (HttpClient h =
          HttpClient.newBuilder()
              .sslContext(Tls.trusting(ca.caCert()))
              .sslParameters(tls12)
              .build()) {
        assertThrows(
            IOException.class,
            () ->
                h.send(
                    HttpRequest.newBuilder(URI.create(c.url("n1") + "/healthz")).build(),
                    HttpResponse.BodyHandlers.discarding()));
      }
      assertEquals(applied, c.servers.get("n1").loop().status().appliedIndex(), "nothing applied");
    }
    // A certificate from the right CA that names another host, or that has expired, is refused.
    try (LocalCluster c =
        single(tmp.resolve("elsewhere"), ca.issueFor("n1x", "dns:elsewhere.invalid"))) {
      refused(
          client(List.of(URI.create(c.url("n1"))), Optional.of(Tls.trusting(ca.caCert())), retry),
          "No subject alternative names matching IP address 127.0.0.1");
    }
    try (LocalCluster c = single(tmp.resolve("expired"), ca.issue("n1y", "-40d", 30))) {
      refused(
          client(List.of(URI.create(c.url("n1"))), Optional.of(Tls.trusting(ca.caCert())), retry),
          "validity check failed");
    }
  }

  @Test
  void theClientDoesNotFollowARedirectFromHttpsToHttp() throws Exception {
    TestPki ca = TestPki.ca(tmp.resolve("pki"), "keel-ca");
    HttpServer s =
        HttpApi.newServer(
            new InetSocketAddress(LocalCluster.LOOPBACK, 0),
            Optional.of(Tls.load(ca.issue("n1"))),
            16);
    s.createContext(
        "/",
        ex -> {
          ex.getResponseHeaders().set("Location", "http://127.0.0.1:1/v1/kv/k");
          ex.sendResponseHeaders(307, -1);
          ex.close();
        });
    s.start();
    try (KeelClient k =
        client(
            List.of(URI.create("https://127.0.0.1:" + s.getAddress().getPort())),
            Optional.of(Tls.trusting(ca.caCert())),
            Duration.ofSeconds(5))) {
      KeelException e = assertThrows(KeelException.class, () -> k.put("k", b("v")));
      assertTrue(e.getMessage().startsWith("refusing a redirect from https://"), e.getMessage());
      assertEquals(307, e.status());
      assertFalse(e.outcomeUnknown());
    } finally {
      s.stop(0);
    }
  }

  @Test
  void plainSocketsToAnHttpsPortAreClosedWithoutAnAnswer() throws Exception {
    TestPki ca = TestPki.ca(tmp.resolve("pki"), "keel-ca");
    try (LocalCluster c = single(tmp.resolve("c"), ca.issue("n1"));
        Socket sock = new Socket(LocalCluster.LOOPBACK, c.ports.get("n1")[1])) {
      sock.setSoTimeout(5_000);
      sock.getOutputStream().write(b("GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n"));
      byte[] answer = sock.getInputStream().readAllBytes();
      assertFalse(new String(answer, StandardCharsets.ISO_8859_1).startsWith("HTTP/"));
    }
  }
}
