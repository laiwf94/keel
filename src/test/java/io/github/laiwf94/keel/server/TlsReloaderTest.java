package io.github.laiwf94.keel.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.net.TestPki;
import io.github.laiwf94.keel.net.Tls;
import io.github.laiwf94.keel.obs.Log;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.cert.X509Certificate;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TlsReloaderTest {
  @TempDir static Path pkiDir;
  @TempDir Path live;

  static Tls.Files first;
  static Tls.Files second;

  @BeforeAll
  static void makeCertificates() throws IOException {
    TestPki ca = TestPki.ca(pkiDir.resolve("ca"), "ca");
    first = ca.issue("first");
    second = ca.issue("second");
  }

  final ByteArrayOutputStream logBytes = new ByteArrayOutputStream();
  final Log log =
      new Log(
          "n1",
          new PrintStream(logBytes, true, StandardCharsets.UTF_8),
          Clock.systemUTC(),
          Log.Level.DEBUG);

  String logText() {
    return logBytes.toString(StandardCharsets.UTF_8);
  }

  Tls.Files install(Tls.Files from) throws IOException {
    Tls.Files to =
        new Tls.Files(live.resolve("node.crt"), live.resolve("node.key"), live.resolve("ca.crt"));
    Files.copy(from.cert(), to.cert(), StandardCopyOption.REPLACE_EXISTING);
    Files.copy(from.key(), to.key(), StandardCopyOption.REPLACE_EXISTING);
    Files.copy(from.ca(), to.ca(), StandardCopyOption.REPLACE_EXISTING);
    return to;
  }

  static void await(BooleanSupplier cond, String what) throws InterruptedException {
    long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (!cond.getAsBoolean()) {
      if (System.nanoTime() > deadline) {
        throw new AssertionError("timed out waiting for " + what);
      }
      Thread.sleep(5);
    }
  }

  static String serial(Tls.Files f) throws IOException {
    return Tls.load(f).certificate().getSerialNumber().toString(16);
  }

  @Test
  void pollingPicksUpNewFilesAndKeepsTheOldOnesWhenTheNewAreBad() throws Exception {
    Tls tls = Tls.load(install(first));
    try (TlsReloader r =
        new TlsReloader(List.of(tls), Duration.ofMillis(20), log, Clock.systemUTC())) {
      r.start();
      await(() -> r.checks() >= 2, "two quiet checks");
      assertEquals(0, r.reloads(), "nothing changed");

      install(second);
      await(() -> r.reloads() == 1, "the reload");
      assertEquals(serial(second), tls.certificate().getSerialNumber().toString(16));
      assertTrue(logText().contains("\"event\":\"tls_reloaded\""), logText());
      assertTrue(logText().contains("\"serial\":\"" + serial(second) + "\""), logText());

      // A key that does not match: counted on every check, logged once a minute.
      Files.copy(first.key(), live.resolve("node.key"), StandardCopyOption.REPLACE_EXISTING);
      await(() -> r.failures() >= 5, "five failed checks");
      assertEquals(1, logText().split("tls_reload_failed", -1).length - 1, logText());
      assertTrue(logText().contains("does not belong"), logText());
      assertEquals(serial(second), tls.certificate().getSerialNumber().toString(16));
      assertEquals(1, r.reloads());

      Files.copy(second.key(), live.resolve("node.key"), StandardCopyOption.REPLACE_EXISTING);
      long failures = r.failures();
      long checks = r.checks();
      await(() -> r.checks() > checks + 1, "a good check");
      assertEquals(failures, r.failures(), "the matching pair is back: nothing left to fail");
      assertEquals(1, r.reloads(), "the same bytes as before the bad key: no switch");
    }
  }

  @Test
  void withNoIntervalOnlyATriggerReloads() throws Exception {
    Tls tls = Tls.load(install(first));
    try (TlsReloader r = new TlsReloader(List.of(tls), Duration.ZERO, log, Clock.systemUTC())) {
      r.start();
      install(second);
      Thread.sleep(200);
      assertEquals(0, r.checks(), "no polling");
      r.trigger();
      r.trigger();
      await(() -> r.reloads() == 1, "the triggered reload");
      assertEquals(serial(second), tls.certificate().getSerialNumber().toString(16));
      assertTrue(logText().contains("\"reason\":\"signal_or_poll\""), logText());
    }
  }

  @Test
  void checkReloadsEveryIdentityAndReportsExpiry() throws Exception {
    Tls a = Tls.load(install(first));
    Tls b = Tls.load(second);
    X509Certificate cert = a.certificate();
    Instant at = cert.getNotAfter().toInstant().minus(Duration.ofDays(2));
    TlsReloader r =
        new TlsReloader(
            TlsReloader.distinct(List.of(a, b, a)),
            Duration.ofHours(1),
            log,
            Clock.fixed(at, ZoneOffset.UTC));
    assertEquals(0, r.check("test"));
    install(second);
    assertEquals(1, r.check("test"), "only the identity whose files changed");
    double expiry = r.secondsToExpiry();
    assertTrue(
        expiry <= Duration.ofDays(2).toSeconds() + 60 && expiry > 0, "seconds to expiry " + expiry);
    r.close();
  }

  @Test
  void rejectsANegativeInterval() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new TlsReloader(
                List.of(Tls.load(first)), Duration.ofSeconds(-1), log, Clock.systemUTC()));
  }
}
