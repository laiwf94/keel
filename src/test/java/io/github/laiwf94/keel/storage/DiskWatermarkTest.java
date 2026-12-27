package io.github.laiwf94.keel.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.obs.Log;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DiskWatermarkTest {
  static final long GIB = 1L << 30;

  /** A volume whose space the test sets, counting how often it is looked at. */
  static final class FakeVolume implements DiskWatermark.Volume {
    final AtomicLong total = new AtomicLong(100 * GIB);
    final AtomicLong usable = new AtomicLong(50 * GIB);
    final AtomicInteger looks = new AtomicInteger();
    volatile boolean failing;

    @Override
    public long total() throws IOException {
      if (failing) {
        throw new IOException("statfs failed");
      }
      return total.get();
    }

    @Override
    public long usable() {
      looks.incrementAndGet();
      return usable.get();
    }

    void used(double percent) {
      usable.set((long) (total.get() * (100 - percent) / 100));
    }
  }

  final FakeVolume volume = new FakeVolume();
  final AtomicLong nanos = new AtomicLong();
  final ByteArrayOutputStream logged = new ByteArrayOutputStream();
  final Log log =
      new Log(
          "n1",
          new PrintStream(logged, true, StandardCharsets.UTF_8),
          Clock.systemUTC(),
          Log.Level.INFO);

  DiskWatermark watermark(DiskWatermark.Marks marks, Duration recheck) {
    return new DiskWatermark(volume, marks, nanos::get, recheck, log);
  }

  String logs() {
    return logged.toString(StandardCharsets.UTF_8);
  }

  @Test
  void percentMarksStopAboveTheHighMarkAndResumeOnlyBelowTheLowMark() {
    DiskWatermark w = watermark(DiskWatermark.Marks.DEFAULTS, Duration.ZERO);
    volume.used(50);
    assertFalse(w.refuse());
    volume.used(95);
    assertFalse(w.refuse(), "exactly at the high mark is not above it");
    volume.used(95.5);
    assertTrue(w.refuse());
    assertTrue(w.state().refusing());
    // Between the marks the decision holds either way.
    volume.used(92);
    assertTrue(w.refuse());
    volume.used(90.01);
    assertTrue(w.refuse());
    volume.used(90);
    assertFalse(w.refuse(), "back at the low mark");
    volume.used(94);
    assertFalse(w.refuse(), "between the marks, coming up from below");
    assertEquals(3, w.refused());
    assertEquals(2, w.transitions());
    String logs = logs();
    assertTrue(logs.contains("disk_high_watermark"), logs);
    assertTrue(logs.contains("refusing new writes"), logs);
    assertTrue(logs.contains("disk_low_watermark"), logs);
    assertEquals(5 * GIB, w.highMarkFreeBytes());
    assertEquals(10 * GIB, w.lowMarkFreeBytes());
  }

  @Test
  void byteMarksCountSpaceLeft() {
    DiskWatermark w =
        watermark(
            DiskWatermark.Marks.of(DiskWatermark.Mark.free(GIB), DiskWatermark.Mark.free(2 * GIB)),
            Duration.ZERO);
    volume.usable.set(GIB);
    assertFalse(w.refuse());
    volume.usable.set(GIB - 1);
    assertTrue(w.refuse());
    volume.usable.set(2 * GIB - 1);
    assertTrue(w.refuse());
    volume.usable.set(2 * GIB);
    assertFalse(w.refuse());
    assertEquals(GIB, w.highMarkFreeBytes());
    assertEquals(2 * GIB, w.lowMarkFreeBytes());
  }

  @Test
  void aFullVolumeAtStartRefusesTheFirstWrite() {
    volume.used(99);
    DiskWatermark w = watermark(DiskWatermark.Marks.DEFAULTS, Duration.ofSeconds(1));
    assertTrue(w.refuse());
    String reason = w.reason();
    assertTrue(reason.startsWith(DiskWatermark.REFUSED), reason);
    assertTrue(reason.contains("95%") && reason.contains("90%"), reason);
    assertTrue(reason.contains(volume.usable.get() + " of " + volume.total.get()), reason);
  }

  @Test
  void theVolumeIsLookedAtOncePerInterval() {
    DiskWatermark w = watermark(DiskWatermark.Marks.DEFAULTS, Duration.ofMillis(250));
    assertEquals(1, volume.looks.get(), "looked at once when made");
    volume.used(99);
    for (int i = 0; i < 1000; i++) {
      assertFalse(w.refuse());
    }
    assertEquals(1, volume.looks.get());
    nanos.addAndGet(Duration.ofMillis(249).toNanos());
    assertFalse(w.refuse());
    nanos.addAndGet(Duration.ofMillis(1).toNanos());
    assertTrue(w.refuse());
    assertEquals(2, volume.looks.get());
    assertTrue(w.state().refusing());
    assertEquals(2, volume.looks.get(), "state() keeps to the same interval");
  }

  @Test
  void aFailedLookKeepsTheLastDecision() {
    DiskWatermark w = watermark(DiskWatermark.Marks.DEFAULTS, Duration.ZERO);
    volume.used(99);
    assertTrue(w.refuse());
    volume.failing = true;
    volume.used(10);
    assertTrue(w.refuse());
    assertTrue(w.refuse());
    assertTrue(logs().contains("disk_space_unavailable"), logs());
    assertEquals(1, logs().split("disk_space_unavailable", -1).length - 1, "logged once a minute");
    volume.failing = false;
    assertFalse(w.refuse());
  }

  @Test
  void offNeverRefusesNorLooks() {
    volume.used(100);
    DiskWatermark w = watermark(DiskWatermark.Marks.OFF, Duration.ZERO);
    assertFalse(w.enabled());
    assertFalse(w.refuse());
    assertEquals(0, volume.looks.get());
    assertEquals(-1, w.highMarkFreeBytes());
    assertEquals(-1, w.lowMarkFreeBytes());
    DiskWatermark off = DiskWatermark.off();
    assertFalse(off.refuse());
    assertEquals(new DiskWatermark.State(-1, -1, false), off.state());
  }

  @Test
  void manyThreadsLookAtTheVolumeOnlyOncePerInterval() throws Exception {
    DiskWatermark w = watermark(DiskWatermark.Marks.DEFAULTS, Duration.ofMillis(100));
    volume.used(99);
    nanos.addAndGet(Duration.ofMillis(100).toNanos());
    CountDownLatch go = new CountDownLatch(1);
    List<Thread> threads = new ArrayList<>();
    AtomicInteger refusedCount = new AtomicInteger();
    for (int t = 0; t < 8; t++) {
      threads.add(
          Thread.ofPlatform()
              .start(
                  () -> {
                    try {
                      go.await();
                    } catch (InterruptedException e) {
                      Thread.currentThread().interrupt();
                    }
                    for (int i = 0; i < 10_000; i++) {
                      if (w.refuse()) {
                        refusedCount.incrementAndGet();
                      }
                    }
                  }));
    }
    go.countDown();
    for (Thread t : threads) {
      t.join();
    }
    assertEquals(2, volume.looks.get());
    assertEquals(refusedCount.get(), w.refused());
    assertTrue(w.refused() > 0);
  }

  @Test
  void marksParse() {
    assertEquals(DiskWatermark.Mark.used(95), DiskWatermark.Mark.parse("95%"));
    assertEquals(DiskWatermark.Mark.used(97.5), DiskWatermark.Mark.parse(" 97.5% "));
    assertEquals(DiskWatermark.Mark.used(100), DiskWatermark.Mark.parse("100%"));
    assertEquals(DiskWatermark.Mark.free(1234), DiskWatermark.Mark.parse("1234"));
    assertEquals(DiskWatermark.Mark.free(1234), DiskWatermark.Mark.parse("1234b"));
    assertEquals(DiskWatermark.Mark.free(64 << 10), DiskWatermark.Mark.parse("64kb"));
    assertEquals(DiskWatermark.Mark.free(512 << 20), DiskWatermark.Mark.parse("512MiB"));
    assertEquals(DiskWatermark.Mark.free(2 * GIB), DiskWatermark.Mark.parse("2g"));
    assertEquals(DiskWatermark.Mark.free(3L << 40), DiskWatermark.Mark.parse("3T"));
    assertEquals(DiskWatermark.Mark.free(0), DiskWatermark.Mark.parse("0"));
    for (String bad :
        List.of(
            "", "0%", "101%", "-5%", "-1", "1.5g", "5x", "lots", "99999999999999999999", "9e9")) {
      assertThrows(IllegalArgumentException.class, () -> DiskWatermark.Mark.parse(bad), bad);
    }
    assertThrows(IllegalArgumentException.class, () -> DiskWatermark.Mark.parse("9000000000000t"));
    assertEquals("95%", DiskWatermark.Mark.used(95).toString());
    assertEquals("97.5%", DiskWatermark.Mark.used(97.5).toString());
    assertEquals("1024 bytes left", DiskWatermark.Mark.free(1024).toString());
  }

  @Test
  void marksMustBeOfOneKindWithTheLowMarkBelowTheHighMark() {
    assertThrows(
        IllegalArgumentException.class,
        () -> DiskWatermark.Marks.of(DiskWatermark.Mark.used(90), DiskWatermark.Mark.used(95)));
    assertThrows(
        IllegalArgumentException.class,
        () -> DiskWatermark.Marks.of(DiskWatermark.Mark.used(90), DiskWatermark.Mark.used(90)));
    assertThrows(
        IllegalArgumentException.class,
        () -> DiskWatermark.Marks.of(DiskWatermark.Mark.free(GIB), DiskWatermark.Mark.free(GIB)));
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                DiskWatermark.Marks.of(
                    DiskWatermark.Mark.free(2 * GIB), DiskWatermark.Mark.free(GIB)));
    assertTrue(e.getMessage().contains("leaves more space"), e.getMessage());
    assertThrows(
        IllegalArgumentException.class,
        () -> DiskWatermark.Marks.of(DiskWatermark.Mark.used(95), DiskWatermark.Mark.free(GIB)));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new DiskWatermark(
                volume, DiskWatermark.Marks.DEFAULTS, nanos::get, Duration.ofMillis(-1), log));
  }

  @Test
  void aRealVolumeIsRead(@TempDir Path dir) throws IOException {
    DiskWatermark w =
        DiskWatermark.forDirectory(
            dir,
            DiskWatermark.Marks.of(DiskWatermark.Mark.used(100), DiskWatermark.Mark.used(99.999)),
            log);
    DiskWatermark.State s = w.state();
    assertTrue(s.total() > 0 && s.usable() >= 0 && s.usable() <= s.total(), s.toString());
    assertFalse(w.refuse());
    assertFalse(DiskWatermark.forDirectory(dir, DiskWatermark.Marks.OFF, log).enabled());
    DiskWatermark full =
        DiskWatermark.forDirectory(
            dir,
            DiskWatermark.Marks.of(
                DiskWatermark.Mark.free(1L << 60), DiskWatermark.Mark.free(1L << 61)),
            log);
    assertTrue(full.refuse(), "no volume has that much space left");
  }
}
