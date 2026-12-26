package io.github.laiwf94.keel.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class RateLimiterTest {
  static final long MS = 1_000_000L;
  static final long SECOND = 1_000_000_000L;

  final AtomicLong clock = new AtomicLong(Long.MAX_VALUE - 10 * SECOND);

  RateLimiter limiter(Optional<RateLimiter.Rate> client, Optional<RateLimiter.Rate> token) {
    return new RateLimiter(new RateLimiter.Limits(client, token), clock::get, 4);
  }

  static InetAddress ip(String s) throws Exception {
    return InetAddress.getByName(s);
  }

  @Test
  void admitsTheBurstThenOneRequestPerInterval() throws Exception {
    // 10 a second, bursts of 3: the interval is 100 ms and the clock starts near the end of the
    // long range, so every comparison must survive wrapping.
    RateLimiter l = limiter(Optional.of(new RateLimiter.Rate(10, 3)), Optional.empty());
    InetAddress a = ip("10.0.0.1");
    for (int i = 0; i < 3; i++) {
      assertTrue(l.acquire(a, Optional.empty()).admitted(), "request " + i);
    }
    RateLimiter.Decision d = l.acquire(a, Optional.empty());
    assertFalse(d.admitted());
    assertEquals(RateLimiter.Scope.CLIENT, d.scope());
    assertEquals(100 * MS, d.retryAfterNanos());
    assertEquals(100, d.retryAfterMillis());
    assertEquals(1, d.retryAfterSeconds());

    // A refused request is not charged: the wait does not grow.
    clock.addAndGet(40 * MS);
    assertEquals(60 * MS, l.acquire(a, Optional.empty()).retryAfterNanos());
    clock.addAndGet(60 * MS);
    assertTrue(l.acquire(a, Optional.empty()).admitted());
    assertEquals(100 * MS, l.acquire(a, Optional.empty()).retryAfterNanos());

    // Idle for longer than the burst takes to refill: the full burst again, not more.
    clock.addAndGet(10 * SECOND);
    for (int i = 0; i < 3; i++) {
      assertTrue(l.acquire(a, Optional.empty()).admitted(), "request " + i);
    }
    assertFalse(l.acquire(a, Optional.empty()).admitted());
  }

  @Test
  void aClientThatRetriesAsToldGetsExactlyTheRate() throws Exception {
    RateLimiter l = limiter(Optional.of(new RateLimiter.Rate(250, 50)), Optional.empty());
    InetAddress a = ip("10.0.0.2");
    long start = clock.get();
    int admitted = 0;
    while (clock.get() - start <= 20 * SECOND) {
      RateLimiter.Decision d = l.acquire(a, Optional.empty());
      if (d.admitted()) {
        admitted++;
      } else {
        clock.addAndGet(d.retryAfterNanos());
      }
    }
    // The burst at the start, then one every 4 ms up to and including the 20th second.
    assertEquals(50 + 250 * 20, admitted);
  }

  @Test
  void clientsAreLimitedApartAndIpv6ByTheirSlash64() throws Exception {
    RateLimiter l = limiter(Optional.of(new RateLimiter.Rate(1, 1)), Optional.empty());
    assertTrue(l.acquire(ip("10.0.0.1"), Optional.empty()).admitted());
    assertFalse(l.acquire(ip("10.0.0.1"), Optional.empty()).admitted());
    assertTrue(l.acquire(ip("10.0.0.2"), Optional.empty()).admitted());
    assertTrue(l.acquire(ip("2001:db8:1:2::1"), Optional.empty()).admitted());
    // Another host in the same /64 shares its limit; the next /64 does not.
    assertFalse(l.acquire(ip("2001:db8:1:2:ffff::9"), Optional.empty()).admitted());
    assertTrue(l.acquire(ip("2001:db8:1:3::1"), Optional.empty()).admitted());
    assertEquals(4, l.keys(RateLimiter.Scope.CLIENT));
    assertEquals(0, l.keys(RateLimiter.Scope.TOKEN));

    assertEquals("10.0.0.1", RateLimiter.clientKey(ip("10.0.0.1")));
    assertEquals("20010db800010002::/64", RateLimiter.clientKey(ip("2001:db8:1:2::1")));
    assertEquals(
        "192.0.2.7",
        RateLimiter.clientKey(
            InetAddress.getByAddress(
                new byte[] {
                  0, 0, 0, 0, 0, 0, 0, 0, 0, 0, (byte) 0xff, (byte) 0xff, (byte) 192, 0, 2, 7
                })));
    assertEquals(
        "00000000000000ff::/64",
        RateLimiter.clientKey(
            InetAddress.getByAddress(
                new byte[] {
                  0, 0, 0, 0, 0, 0, 0, (byte) 0xff, 0, 0, (byte) 0xff, (byte) 0xff, 1, 2, 3, 4
                })));
  }

  @Test
  void aTokenLimitSpansClientsAndRefundsTheClient() throws Exception {
    RateLimiter l =
        limiter(Optional.of(new RateLimiter.Rate(10, 2)), Optional.of(new RateLimiter.Rate(10, 3)));
    Optional<String> shared = Optional.of("client");
    assertTrue(l.acquire(ip("10.0.0.1"), shared).admitted());
    assertTrue(l.acquire(ip("10.0.0.2"), shared).admitted());
    assertTrue(l.acquire(ip("10.0.0.3"), shared).admitted());
    RateLimiter.Decision d = l.acquire(ip("10.0.0.4"), shared);
    assertEquals(RateLimiter.Scope.TOKEN, d.scope());
    assertEquals(100 * MS, d.retryAfterNanos());

    // 10.0.0.1 has one slot left of its burst of two. The token refuses its next request, and the
    // client's slot comes back, so it still has one for a request without the token.
    assertEquals(RateLimiter.Scope.TOKEN, l.acquire(ip("10.0.0.1"), shared).scope());
    assertEquals(RateLimiter.Scope.TOKEN, l.acquire(ip("10.0.0.1"), shared).scope());
    assertTrue(l.acquire(ip("10.0.0.1"), Optional.empty()).admitted());
    assertEquals(RateLimiter.Scope.CLIENT, l.acquire(ip("10.0.0.1"), Optional.empty()).scope());

    // Another token has its own limit.
    assertTrue(l.acquire(ip("10.0.0.5"), Optional.of("admin")).admitted());
    assertEquals(2, l.keys(RateLimiter.Scope.TOKEN));
  }

  @Test
  void aTokenLimitAloneLeavesClientsAlone() throws Exception {
    RateLimiter l = limiter(Optional.empty(), Optional.of(new RateLimiter.Rate(1, 1)));
    assertTrue(l.enabled());
    for (int i = 0; i < 100; i++) {
      assertTrue(l.acquire(ip("10.0.0.1"), Optional.empty()).admitted());
    }
    assertTrue(l.acquire(ip("10.0.0.1"), Optional.of("client")).admitted());
    assertFalse(l.acquire(ip("10.0.0.1"), Optional.of("client")).admitted());
    assertEquals(0, l.keys(RateLimiter.Scope.CLIENT));
  }

  @Test
  void noLimitsAdmitEverythingAndHoldNothing() throws Exception {
    RateLimiter l = new RateLimiter(RateLimiter.Limits.NONE);
    assertFalse(l.enabled());
    assertFalse(RateLimiter.Limits.NONE.any());
    for (int i = 0; i < 1000; i++) {
      assertTrue(l.acquire(ip("10.0.0.1"), Optional.of("client")).admitted());
    }
    assertEquals(0, l.keys(RateLimiter.Scope.CLIENT));
    assertEquals(0, l.keys(RateLimiter.Scope.TOKEN));
  }

  @Test
  void fullBucketsAreSweptAndAFullTableSharesOneOverflowBucket() throws Exception {
    // Four keys at most. Bursts of 2 at 1 a second: a key's bucket is full 2 s after its burst.
    RateLimiter l = limiter(Optional.of(new RateLimiter.Rate(1, 2)), Optional.empty());
    for (int i = 1; i <= 4; i++) {
      assertTrue(l.acquire(ip("10.0.0." + i), Optional.empty()).admitted());
    }
    assertEquals(4, l.keys(RateLimiter.Scope.CLIENT));
    // New clients now share the overflow bucket, with its burst of two.
    assertTrue(l.acquire(ip("10.0.1.1"), Optional.empty()).admitted());
    assertTrue(l.acquire(ip("10.0.1.2"), Optional.empty()).admitted());
    assertEquals(RateLimiter.Scope.CLIENT, l.acquire(ip("10.0.1.3"), Optional.empty()).scope());
    assertEquals(3, l.overflowed());
    assertEquals(5, l.keys(RateLimiter.Scope.CLIENT));
    // Clients already in the table keep their own buckets.
    assertTrue(l.acquire(ip("10.0.0.1"), Optional.empty()).admitted());

    // 1.5 s on, 10.0.0.1 and the overflow bucket have spent more than one slot and are not full
    // again; the other three are. The sweep, run by the first request after a second, drops them.
    clock.addAndGet(1500 * MS);
    assertTrue(l.acquire(ip("10.0.2.1"), Optional.empty()).admitted());
    assertEquals(3, l.keys(RateLimiter.Scope.CLIENT));
    // The sweep runs at most once a second: 0.9 s later nothing has gone.
    clock.addAndGet(900 * MS);
    assertTrue(l.acquire(ip("10.0.2.2"), Optional.empty()).admitted());
    assertEquals(4, l.keys(RateLimiter.Scope.CLIENT));
    // A second after the last sweep, only 10.0.2.2 is still refilling.
    clock.addAndGet(100 * MS);
    assertTrue(l.acquire(ip("10.0.3.1"), Optional.empty()).admitted());
    assertEquals(2, l.keys(RateLimiter.Scope.CLIENT));
    assertEquals(3, l.overflowed());
  }

  @Test
  void concurrentRequestsNeverGetPastTheBurst() throws Exception {
    // The clock stands still, so exactly the burst may pass, however the threads interleave.
    RateLimiter l =
        new RateLimiter(
            new RateLimiter.Limits(
                Optional.of(new RateLimiter.Rate(1, 500)),
                Optional.of(new RateLimiter.Rate(1, 300))),
            clock::get,
            RateLimiter.DEFAULT_MAX_KEYS);
    AtomicInteger admitted = new AtomicInteger();
    AtomicInteger byToken = new AtomicInteger();
    CountDownLatch go = new CountDownLatch(1);
    List<Thread> threads = new ArrayList<>();
    InetAddress a = ip("10.9.9.9");
    for (int t = 0; t < 8; t++) {
      threads.add(
          Thread.ofPlatform()
              .start(
                  () -> {
                    try {
                      go.await();
                    } catch (InterruptedException e) {
                      Thread.currentThread().interrupt();
                      return;
                    }
                    for (int i = 0; i < 250; i++) {
                      RateLimiter.Decision d = l.acquire(a, Optional.of("client"));
                      if (d.admitted()) {
                        admitted.incrementAndGet();
                      } else if (d.scope() == RateLimiter.Scope.TOKEN) {
                        byToken.incrementAndGet();
                      }
                    }
                  }));
    }
    go.countDown();
    for (Thread t : threads) {
      t.join();
    }
    // The token admits 300. The 1,700 it refuses are refunded to the client, which therefore
    // never refuses anything: every refusal is the token's.
    assertEquals(300, admitted.get());
    assertEquals(1700, byToken.get());
  }

  @Test
  void ratesAreChecked() {
    assertThrows(IllegalArgumentException.class, () -> new RateLimiter.Rate(0, 1));
    assertThrows(IllegalArgumentException.class, () -> new RateLimiter.Rate(-1, 1));
    assertThrows(IllegalArgumentException.class, () -> new RateLimiter.Rate(Double.NaN, 1));
    assertThrows(IllegalArgumentException.class, () -> new RateLimiter.Rate(2e9, 1));
    assertThrows(IllegalArgumentException.class, () -> new RateLimiter.Rate(1, 0));
    assertThrows(IllegalArgumentException.class, () -> new RateLimiter.Rate(1, 2_000_000_000L));
    assertEquals(new RateLimiter.Rate(0.5, 1), RateLimiter.Rate.perSecond(0.5));
    assertEquals(new RateLimiter.Rate(100, 100), RateLimiter.Rate.perSecond(100));
    assertEquals(new RateLimiter.Rate(2.5, 3), RateLimiter.Rate.perSecond(2.5));
    assertEquals(400_000_000L, new RateLimiter.Rate(2.5, 3).intervalNanos());
    assertEquals(1, new RateLimiter.Rate(1e9, 1).intervalNanos());
    assertThrows(
        IllegalArgumentException.class,
        () -> new RateLimiter(RateLimiter.Limits.NONE, System::nanoTime, 0));
  }

  @Test
  void waitsRoundUp() {
    RateLimiter.Decision d = new RateLimiter.Decision(RateLimiter.Scope.CLIENT, SECOND + 1);
    assertEquals(2, d.retryAfterSeconds());
    assertEquals(1001, d.retryAfterMillis());
    d = new RateLimiter.Decision(RateLimiter.Scope.TOKEN, 1);
    assertEquals(1, d.retryAfterSeconds());
    assertEquals(1, d.retryAfterMillis());
    assertEquals("client", RateLimiter.Scope.CLIENT.label());
    assertEquals("token", RateLimiter.Scope.TOKEN.label());
  }
}
