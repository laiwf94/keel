package io.github.laiwf94.keel.server;

import io.github.laiwf94.keel.net.Tls;
import io.github.laiwf94.keel.obs.Log;
import java.io.IOException;
import java.security.cert.X509Certificate;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Keeps a node's {@link Tls} identities in step with their files on disk. A virtual thread checks
 * the files every {@code interval} (never, if the interval is zero) and whenever {@link #trigger()}
 * is called, which the command line does on SIGHUP. A check that finds new, valid files switches
 * new connections to them; open connections are left alone. A check that finds bad files keeps the
 * old identity, counts a failure and logs a warning at most once a minute per identity.
 */
final class TlsReloader implements AutoCloseable {
  private static final long FAILURE_LOG_INTERVAL_MS = 60_000;

  private final List<Tls> identities;
  private final Duration interval;
  private final Log log;
  private final Clock clock;
  private final Semaphore wake = new Semaphore(0);
  private final AtomicLong reloads = new AtomicLong();
  private final AtomicLong failures = new AtomicLong();
  private final AtomicLong checks = new AtomicLong();
  private volatile boolean closed;
  private Thread thread;

  /**
   * @param identities the identities to keep current, each loaded with {@link Tls#load}
   * @param interval how often to look at the files; zero to look only when triggered
   */
  TlsReloader(List<Tls> identities, Duration interval, Log log, Clock clock) {
    if (interval.isNegative()) {
      throw new IllegalArgumentException("the TLS reload interval must not be negative");
    }
    this.identities = List.copyOf(identities);
    this.interval = interval;
    this.log = log;
    this.clock = clock;
  }

  void start() {
    thread = Thread.ofVirtual().name("keel-tls-reload").start(this::run);
  }

  /** Asks for the files to be checked now, without waiting for the next interval. */
  void trigger() {
    wake.release();
  }

  private void run() {
    while (!closed) {
      try {
        if (interval.isZero()) {
          wake.acquire();
        } else if (wake.tryAcquire(interval.toNanos(), TimeUnit.NANOSECONDS)) {
          // Several triggers in a row need only one check.
          wake.drainPermits();
        }
      } catch (InterruptedException e) {
        return;
      }
      if (!closed) {
        check("signal_or_poll");
      }
    }
  }

  /**
   * Checks every identity's files once and returns how many identities switched to new files. Safe
   * to call from any thread.
   */
  synchronized int check(String reason) {
    int switched = 0;
    for (int i = 0; i < identities.size(); i++) {
      Tls t = identities.get(i);
      Tls.Files f = t.files().orElseThrow();
      try {
        if (t.reload()) {
          switched++;
          X509Certificate c = t.certificate();
          log.info(
              "tls_reloaded",
              "cert",
              f.cert(),
              "subject",
              c.getSubjectX500Principal().getName(),
              "serial",
              c.getSerialNumber().toString(16),
              "not_after",
              c.getNotAfter().toInstant(),
              "reason",
              reason);
          reloads.incrementAndGet();
        }
      } catch (IOException | RuntimeException e) {
        log.warnLimited(
            "tls_reload_failed:" + i,
            FAILURE_LOG_INTERVAL_MS,
            "tls_reload_failed",
            "cert",
            f.cert(),
            "error",
            e.getMessage(),
            "keeping",
            t.certificate().getSerialNumber().toString(16));
        failures.incrementAndGet();
      }
    }
    checks.incrementAndGet();
    return switched;
  }

  /** Identities switched to new files so far. */
  long reloads() {
    return reloads.get();
  }

  /** Checks that found files that could not be used. */
  long failures() {
    return failures.get();
  }

  /** Checks completed, whether or not anything changed. */
  long checks() {
    return checks.get();
  }

  /**
   * Seconds until the first certificate in use expires, negative once one has; so an alert can fire
   * well before a forgotten rotation takes the cluster down.
   */
  double secondsToExpiry() {
    long now = clock.millis();
    long first = Long.MAX_VALUE;
    for (Tls t : identities) {
      first = Math.min(first, t.certificate().getNotAfter().toInstant().toEpochMilli());
    }
    return (first - now) / 1000.0;
  }

  /** The identities, each once. */
  static List<Tls> distinct(List<Tls> all) {
    List<Tls> out = new ArrayList<>();
    for (Tls t : all) {
      if (out.stream().noneMatch(o -> o == t)) {
        out.add(t);
      }
    }
    return out;
  }

  @Override
  public void close() {
    closed = true;
    if (thread != null) {
      thread.interrupt();
      try {
        thread.join(5_000);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }
}
