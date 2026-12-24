package io.github.laiwf94.keel.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.client.KeelClient;
import io.github.laiwf94.keel.client.KeelException;
import io.github.laiwf94.keel.net.TestPki;
import io.github.laiwf94.keel.net.Tls;
import java.io.IOException;
import java.math.BigInteger;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import javax.net.ssl.SSLSocket;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Certificates rotated on disk under a running cluster, by polling and by SIGHUP. */
class TlsRotationTest {
  @TempDir Path tmp;

  static void await(BooleanSupplier cond, Duration limit, String what) throws InterruptedException {
    long deadline = System.nanoTime() + limit.toNanos();
    while (!cond.getAsBoolean()) {
      if (System.nanoTime() > deadline) {
        throw new AssertionError("timed out waiting for " + what);
      }
      Thread.sleep(10);
    }
  }

  /** The serial of the certificate a fresh TLS connection to {@code port} is shown. */
  static BigInteger servedSerial(Path ca, int port) throws IOException {
    // A new context each time, so nothing is resumed from an earlier session.
    try (SSLSocket s =
        (SSLSocket) Tls.trusting(ca).getSocketFactory().createSocket("127.0.0.1", port)) {
      s.setSoTimeout(5_000);
      s.startHandshake();
      return ((X509Certificate) s.getSession().getPeerCertificates()[0]).getSerialNumber();
    }
  }

  static BigInteger serialOf(Path cert) throws IOException {
    try (var in = Files.newInputStream(cert)) {
      return ((X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(in))
          .getSerialNumber();
    } catch (CertificateException e) {
      throw new IOException(e);
    }
  }

  /** Writes {@code next} over {@code files}, certificate first, as a plain copy would. */
  static void rotate(Tls.Files next, Tls.Files files) throws IOException {
    Files.copy(next.cert(), files.cert(), StandardCopyOption.REPLACE_EXISTING);
    Files.copy(next.key(), files.key(), StandardCopyOption.REPLACE_EXISTING);
  }

  /** Every node's role and term, such as {@code n1 leader 2, n2 follower 2, n3 follower 2}. */
  static String roles(LocalCluster c) {
    StringBuilder sb = new StringBuilder();
    new java.util.TreeMap<>(c.servers)
        .forEach(
            (id, s) -> {
              NodeStatus st = s.loop().status();
              sb.append(sb.isEmpty() ? "" : ", ")
                  .append(id)
                  .append(' ')
                  .append(st.role().name().toLowerCase(java.util.Locale.ROOT))
                  .append(' ')
                  .append(st.term());
            });
    return sb.toString();
  }

  @Test
  void rotatingEveryNodesCertificateUnderLoadFailsNoRequestAndDropsNoConnection() throws Exception {
    TestPki ca = TestPki.ca(tmp.resolve("pki"), "keel-ca");
    try (LocalCluster c = new LocalCluster(tmp.resolve("c"), 3)) {
      Map<String, Tls.Files> files = new HashMap<>();
      for (String id : List.of("n1", "n2", "n3")) {
        Tls.Files f = ca.issue(id);
        files.put(id, f);
        c.peerTls.put(id, f);
        c.httpTls.put(id, f);
      }
      c.startAll();
      try (RoleHistory history = new RoleHistory(c.servers);
          StallSampler stalls = new StallSampler()) {
        String leader = c.leaderId();
        long term = c.servers.get(leader).loop().status().term();
        Map<String, Long> rejectedBefore = new HashMap<>();
        c.servers.forEach((id, s) -> rejectedBefore.put(id, s.transport().rejectedCount()));

        AtomicBoolean stop = new AtomicBoolean();
        AtomicLong acknowledged = new AtomicLong();
        ConcurrentLinkedQueue<Throwable> failures = new ConcurrentLinkedQueue<>();
        List<Thread> writers = new java.util.ArrayList<>();
        for (int w = 0; w < 4; w++) {
          int writer = w;
          writers.add(
              Thread.ofVirtual()
                  .start(
                      () -> {
                        try (KeelClient k =
                            HttpsTest.client(
                                c,
                                leader,
                                Optional.of(Tls.trusting(ca.caCert())),
                                Duration.ofSeconds(10))) {
                          k.openSession();
                          for (int i = 0; !stop.get(); i++) {
                            k.put("w" + writer + "-" + i, "v".getBytes(StandardCharsets.UTF_8));
                            acknowledged.incrementAndGet();
                          }
                        } catch (KeelException | IOException | RuntimeException e) {
                          failures.add(e);
                        } catch (InterruptedException e) {
                          Thread.currentThread().interrupt();
                        }
                      }));
        }
        history.phase("writes before rotating");
        await(() -> acknowledged.get() > 200, Duration.ofSeconds(30), "writes before rotating");

        for (String id : List.of("n1", "n2", "n3")) {
          Tls.Files next = ca.issue(id + "-next");
          TlsReloader r = c.servers.get(id).tlsReloader().orElseThrow();
          long before = acknowledged.get();
          history.phase("rotating " + id);
          rotate(next, files.get(id));
          await(() -> r.reloads() == 1, Duration.ofSeconds(10), id + " reloading");
          assertEquals(
              serialOf(next.cert()),
              servedSerial(ca.caCert(), c.servers.get(id).httpPort()),
              id + " presents its new certificate on new connections");
          await(
              () -> acknowledged.get() > before + 100,
              Duration.ofSeconds(30),
              "writes after " + id);
        }
        history.phase("stopping the writers");
        stop.set(true);
        for (Thread t : writers) {
          t.join(30_000);
        }

        assertTrue(failures.isEmpty(), "failed requests: " + failures);
        // An election here has had three explanations (#89); the message tells them apart.
        String why =
            "leader "
                + leader
                + " in term "
                + term
                + " at the start; now "
                + roles(c)
                + "; the longest JVM stall was "
                + stalls.longestMillis()
                + " ms, with "
                + stalls.stallsOver100ms()
                + " over 100 ms; every change of role or term since startup:\n"
                + history.changes();
        assertEquals(leader, c.leaderId(), "no election: " + why);
        assertEquals(term, c.servers.get(leader).loop().status().term(), why);
        c.servers.forEach(
            (id, s) ->
                assertEquals(
                    rejectedBefore.get(id),
                    s.transport().rejectedCount(),
                    id + ": no peer connection was cut"));
        // Peers still dial and accept with the new certificates: replace a follower's connection.
        String follower =
            c.ports.keySet().stream().filter(i -> !i.equals(leader)).findFirst().get();
        c.stop(follower);
        c.start(follower);
        try (KeelClient k =
            HttpsTest.client(
                c, leader, Optional.of(Tls.trusting(ca.caCert())), Duration.ofSeconds(15))) {
          k.openSession();
          k.put("after", "rotation".getBytes(StandardCharsets.UTF_8));
        }
        await(
            () ->
                c.servers.get(follower).loop().status().commitIndex()
                    >= c.servers.get(leader).loop().status().commitIndex(),
            Duration.ofSeconds(30),
            follower + " catching up over connections made with the new certificates");
      }
    }
  }

  @Test
  void sighupReloadsTheFilesOfARealProcessWhichKeepsRunning() throws Exception {
    TestPki ca = TestPki.ca(tmp.resolve("pki"), "keel-ca");
    Tls.Files f = ca.issue("n1");
    Files.createDirectories(tmp.resolve("p"));
    try (ProcessCluster c = new ProcessCluster(tmp.resolve("p"), 1)) {
      c.extraArgs.addAll(
          List.of(
              "--tls-cert",
              f.cert().toString(),
              "--tls-key",
              f.key().toString(),
              "--tls-ca",
              f.ca().toString(),
              "--tls-reload-interval",
              "0s"));
      Process p = c.launch("n1");
      int port = c.ports.get("n1")[1];
      await(() -> logContains(c, "\"event\":\"listening\""), Duration.ofSeconds(30), "the node up");
      BigInteger old = serialOf(f.cert());
      assertEquals(old, servedSerial(ca.caCert(), port));

      Tls.Files next = ca.issue("n1-next");
      rotate(next, f);
      Thread.sleep(500);
      assertEquals(serialOf(next.cert()), serialOf(f.cert()), "the new files are in place");
      assertEquals(old, servedSerial(ca.caCert(), port), "but not in use before the signal");
      assertFalse(logContains(c, "tls_reloaded"), "no polling with --tls-reload-interval 0s");

      kill("HUP", p.pid());
      await(() -> logContains(c, "\"event\":\"tls_reloaded\""), Duration.ofSeconds(10), "SIGHUP");
      assertEquals(serialOf(next.cert()), servedSerial(ca.caCert(), port));
      assertFalse(logContains(c, "sighup_unavailable"), c.logs());

      // A second SIGHUP with nothing changed reloads nothing and does not stop the node.
      kill("HUP", p.pid());
      Thread.sleep(500);
      assertTrue(p.isAlive(), "SIGHUP no longer stops the JVM\n" + c.logs());
      assertEquals(1, c.log("n1").split("\"event\":\"tls_reloaded\"", -1).length - 1, c.logs());
      try (KeelClient k =
          HttpsTest.client(
              List.of(URI.create("https://127.0.0.1:" + port)),
              Optional.of(Tls.trusting(ca.caCert())),
              Duration.ofSeconds(30))) {
        k.openSession();
        k.put("k", "v".getBytes(StandardCharsets.UTF_8));
        assertEquals("v", k.get("k", "linearizable").orElseThrow().text());
      }
    }
  }

  static boolean logContains(ProcessCluster c, String s) {
    try {
      return c.log("n1").contains(s);
    } catch (IOException e) {
      return false;
    }
  }

  static void kill(String signal, long pid) throws IOException, InterruptedException {
    Process k = new ProcessBuilder("kill", "-" + signal, Long.toString(pid)).inheritIO().start();
    assertEquals(0, k.waitFor(), "kill -" + signal);
  }
}
