package io.github.laiwf94.keel.server;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Measures how long the JVM failed to run a thread that asked to wake every millisecond: a garbage
 * collection pause, a safepoint or a starved CPU. A test that fails on an unexpected election
 * reports the longest stall, so the failure shows whether the nodes could have kept their election
 * timeout at all.
 */
final class StallSampler implements AutoCloseable {
  private static final long PERIOD_NANOS = 1_000_000;

  private final AtomicLong longestNanos = new AtomicLong();
  private final AtomicLong stallsOver100ms = new AtomicLong();
  private volatile boolean running = true;
  private final Thread thread;

  StallSampler() {
    thread =
        Thread.ofPlatform()
            .daemon()
            .name("stall-sampler")
            .start(
                () -> {
                  long last = System.nanoTime();
                  while (running) {
                    try {
                      Thread.sleep(1);
                    } catch (InterruptedException e) {
                      return;
                    }
                    long now = System.nanoTime();
                    long late = now - last - PERIOD_NANOS;
                    if (late > 100_000_000) {
                      stallsOver100ms.incrementAndGet();
                    }
                    longestNanos.accumulateAndGet(late, Math::max);
                    last = now;
                  }
                });
  }

  /** The longest time, in milliseconds, the sampling thread woke later than it asked to. */
  long longestMillis() {
    return longestNanos.get() / 1_000_000;
  }

  /** How many times the sampling thread woke more than 100 ms late. */
  long stallsOver100ms() {
    return stallsOver100ms.get();
  }

  @Override
  public void close() {
    running = false;
    thread.interrupt();
    try {
      thread.join();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
