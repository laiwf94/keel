package io.github.laiwf94.keel.examples;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.client.KeelClient;
import io.github.laiwf94.keel.examples.ConfigService.Snapshot;
import io.github.laiwf94.keel.examples.ConfigService.Subscription;
import io.github.laiwf94.keel.server.ClusterAccess;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The configuration service example end to end: prefix scans, transactions and watches on a live
 * three-node cluster, across the loss of its leader.
 */
class ConfigServiceTest {
  private static final String ROOT = "config/";
  private static final int FLAGS = 3;

  @TempDir Path tmp;

  /** A client that tries {@code first} before the other nodes. */
  static KeelClient client(ClusterAccess c, String first, Duration retryFor) {
    List<URI> eps =
        c.ids().stream()
            .sorted((x, y) -> x.equals(first) ? -1 : y.equals(first) ? 1 : x.compareTo(y))
            .map(id -> URI.create(c.url(id)))
            .toList();
    return new KeelClient(
        new KeelClient.Options(eps, Optional.of("tok"), Duration.ofSeconds(1), retryFor));
  }

  /** What revision {@code r} holds: five settings naming it, and one flag of three turned on. */
  static Map<String, String> settings(long r) {
    TreeMap<String, String> m = new TreeMap<>();
    if (r == 0) {
      return m;
    }
    for (int i = 0; i < 5; i++) {
      m.put("k" + i, "r" + r);
    }
    m.put("flag-" + (r % FLAGS), "on");
    return m;
  }

  /** Publishes revision {@code base + 1} on top of {@code base}. */
  static long publishNext(ConfigService s, String app, long base) throws Exception {
    Map<String, String> next = settings(base + 1);
    List<String> off = new ArrayList<>();
    for (int f = 0; f < FLAGS; f++) {
      if (!next.containsKey("flag-" + f) && settings(base).containsKey("flag-" + f)) {
        off.add("flag-" + f);
      }
    }
    return s.publish(app, base, next, off);
  }

  static void assertWhole(Snapshot s) {
    assertEquals(settings(s.revision()), s.values(), "revision " + s.revision() + " is whole");
  }

  @Test
  void publishersAndASubscriberKeepGoingAcrossALeaderKill() throws Exception {
    final long revisions = 40;
    final long killAt = 15;
    try (ClusterAccess c =
        new ClusterAccess(tmp, 3)
            .tokens("tok", null)
            .watches(Duration.ofMillis(200), 1 << 16)
            .startAll()) {
      String leader = c.leaderId();
      // The subscriber reads from the leader, so the kill breaks its watch as well as the writes.
      try (KeelClient reader = client(c, leader, Duration.ofSeconds(20))) {
        ConfigService readSide = new ConfigService(reader, ROOT, 2);
        Subscription sub = readSide.subscribe("billing");
        try (sub) {
          assertEquals(0, sub.current().revision());
          assertTrue(sub.current().values().isEmpty());
          assertEquals(URI.create(c.url(leader)), sub.node());

          // Two publishers race on the same application; each conflict is retried on top of the
          // revision that won.
          AtomicLong published = new AtomicLong();
          AtomicInteger conflicts = new AtomicInteger();
          ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
          List<Thread> publishers = new ArrayList<>();
          for (String start : List.of("n1", "n2")) {
            publishers.add(
                Thread.ofPlatform()
                    .name("publisher-" + start)
                    .start(
                        () -> {
                          try (KeelClient k = client(c, start, Duration.ofSeconds(20))) {
                            ConfigService s = new ConfigService(k, ROOT, 2);
                            long base = s.read("billing").revision();
                            while (base < revisions) {
                              try {
                                base = publishNext(s, "billing", base);
                                published.accumulateAndGet(base, Math::max);
                              } catch (ConfigService.Conflict e) {
                                conflicts.incrementAndGet();
                                assertTrue(e.currentRevision() > base);
                                base = s.read("billing").revision();
                              }
                            }
                          } catch (Throwable t) {
                            errors.add(t);
                          }
                        }));
          }

          List<Long> seen = new ArrayList<>();
          boolean killed = false;
          long deadline = System.nanoTime() + Duration.ofSeconds(90).toNanos();
          while (seen.isEmpty() || seen.get(seen.size() - 1) < revisions) {
            assertTrue(System.nanoTime() < deadline, "saw " + seen + ", errors " + errors);
            assertTrue(errors.isEmpty(), () -> "publisher failed: " + errors.peek());
            Optional<Snapshot> s = sub.next(Duration.ofMillis(500));
            if (s.isEmpty()) {
              continue;
            }
            assertWhole(s.get());
            seen.add(s.get().revision());
            if (!killed && s.get().revision() >= killAt) {
              c.stop(leader);
              killed = true;
            }
          }
          for (Thread t : publishers) {
            t.join(Duration.ofSeconds(30).toMillis());
            assertFalse(t.isAlive());
          }
          assertTrue(errors.isEmpty(), () -> "publisher failed: " + errors.peek());
          assertTrue(killed);
          assertEquals(revisions, published.get());
          assertEquals(
              LongStream.rangeClosed(1, revisions).boxed().toList(),
              seen,
              "every revision once, in order, across the leader kill");
          assertNotEquals(URI.create(c.url(leader)), sub.node(), "the watch moved off the leader");
          assertEquals(0, sub.resyncs());
          assertTrue(sub.next(Duration.ofMillis(300)).isEmpty(), "nothing after the last publish");

          // A fresh read on a survivor, one key a page, matches what the subscriber holds.
          String survivor =
              c.ids().stream().filter(i -> !i.equals(leader)).findFirst().orElseThrow();
          try (KeelClient fresh = client(c, survivor, Duration.ofSeconds(20))) {
            Snapshot read = new ConfigService(fresh, ROOT, 1).read("billing");
            assertEquals(revisions, read.revision());
            assertEquals(sub.current().values(), read.values());
            assertWhole(read);
            assertTrue(read.version() >= sub.current().version());
          }
          System.out.println(
              "config service: " + revisions + " revisions, " + conflicts.get() + " conflicts");
        }

        // The killed leader comes back and catches up; a read through it sees the last revision.
        c.start(leader);
        try (KeelClient back = client(c, leader, Duration.ofSeconds(20))) {
          Snapshot read = new ConfigService(back, ROOT, 3).read("billing");
          assertEquals(revisions, read.revision());
          assertWhole(read);
        }
      }
    }
  }

  @Test
  void aReadThatAPublishSplitsReplaysTheChangesBetweenItsPages() throws Exception {
    try (ClusterAccess c =
        new ClusterAccess(tmp, 3)
            .tokens("tok", null)
            .watches(Duration.ofMillis(200), 1 << 16)
            .startAll()) {
      String leader = c.leaderId();
      try (KeelClient writer = client(c, leader, Duration.ofSeconds(15));
          KeelClient reader = client(c, leader, Duration.ofSeconds(15))) {
        ConfigService w = new ConfigService(writer, ROOT, 100);
        for (long r = 0; r < 4; r++) {
          publishNext(w, "web", r);
        }
        // Between pages of the read, two more revisions land. Revision 5 moves the flag from
        // flag-1 to flag-2, so the first page has a key that is later deleted and the last page
        // misses one that the first did not reach.
        AtomicInteger pages = new AtomicInteger();
        ConfigService r =
            new ConfigService(
                reader,
                ROOT,
                1,
                () -> {
                  if (pages.incrementAndGet() == 2) {
                    try {
                      publishNext(w, "web", 4);
                      publishNext(w, "web", 5);
                    } catch (Exception e) {
                      throw new IllegalStateException(e);
                    }
                  }
                });
        Snapshot s = r.read("web");
        assertTrue(pages.get() >= 6, "the read took a page a key");
        assertEquals(6, s.revision());
        assertWhole(s);

        // A subscription from that snapshot sees only what comes after it.
        try (Subscription sub = r.subscribe(s)) {
          assertTrue(sub.next(Duration.ofMillis(300)).isEmpty());
          publishNext(w, "web", 6);
          Snapshot seven = sub.next(Duration.ofSeconds(10)).orElseThrow();
          assertEquals(7, seven.revision());
          assertWhole(seven);
          assertTrue(seven.version() > s.version());
          assertEquals(seven, sub.current());
        }

        // Writes to other keys under the root, and to another application, are not settings.
        writer.put(ROOT + "web/notes", "x".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        publishNext(w, "webapp", 0);
        Snapshot again = new ConfigService(reader, ROOT, 2).read("web");
        assertEquals(7, again.revision());
        assertWhole(again);
      }
    }
  }

  @Test
  void aSubscriberThatFellBehindTheHistoryReadsAgain() throws Exception {
    try (ClusterAccess c =
        new ClusterAccess(tmp, 1)
            .tokens("tok", null)
            .watches(Duration.ofMillis(200), 8)
            .startAll()) {
      c.leaderId();
      try (KeelClient k = client(c, "n1", Duration.ofSeconds(10))) {
        ConfigService s = new ConfigService(k, ROOT, 10);
        publishNext(s, "jobs", 0);
        Snapshot kept = s.read("jobs");
        // Each revision writes seven keys, so the node's history of eight changes is soon past the
        // version the kept snapshot was read at.
        for (long r = 1; r < 6; r++) {
          publishNext(s, "jobs", r);
        }
        try (Subscription sub = s.subscribe(kept, Duration.ofSeconds(5))) {
          Snapshot latest = sub.next(Duration.ofSeconds(10)).orElseThrow();
          assertEquals(1, sub.resyncs());
          assertEquals(6, latest.revision());
          assertWhole(latest);
          assertTrue(sub.next(Duration.ofMillis(300)).isEmpty());
          publishNext(s, "jobs", 6);
          assertEquals(7, sub.next(Duration.ofSeconds(10)).orElseThrow().revision());
          assertEquals(1, sub.resyncs());
        }
      }
    }
  }

  @Test
  void conflictsAndInvalidPublishes() throws Exception {
    try (ClusterAccess c = new ClusterAccess(tmp, 1).tokens("tok", null).startAll()) {
      c.leaderId();
      try (KeelClient k = client(c, "n1", Duration.ofSeconds(10));
          KeelClient other = client(c, "n1", Duration.ofSeconds(10))) {
        ConfigService a = new ConfigService(k, ROOT, 10);
        ConfigService b = new ConfigService(other, ROOT, 10);
        assertEquals(1, a.publish("app", 0, Map.of("port", "80"), List.of()));
        ConfigService.Conflict first =
            assertThrows(
                ConfigService.Conflict.class,
                () -> b.publish("app", 0, Map.of("port", "81"), List.of()));
        assertEquals(1, first.currentRevision());
        assertTrue(first.getMessage().contains("revision 1, not 0"));
        assertEquals(2, b.publish("app", 1, Map.of("host", "h"), Set.of("port")));
        ConfigService.Conflict stale =
            assertThrows(
                ConfigService.Conflict.class, () -> a.publish("app", 1, Map.of(), List.of()));
        assertEquals(2, stale.currentRevision());
        ConfigService.Conflict ahead =
            assertThrows(
                ConfigService.Conflict.class, () -> a.publish("new", 3, Map.of(), List.of()));
        assertEquals(0, ahead.currentRevision());
        Snapshot s = a.read("app");
        assertEquals(2, s.revision());
        assertEquals(Map.of("host", "h"), s.values());
        assertThrows(UnsupportedOperationException.class, () -> s.values().put("x", "y"));
        assertEquals(0, a.read("none").revision());

        assertThrows(IllegalArgumentException.class, () -> a.read(""));
        assertThrows(IllegalArgumentException.class, () -> a.read("a/b"));
        assertThrows(
            IllegalArgumentException.class, () -> a.publish("app", -1, Map.of(), List.of()));
        assertThrows(
            IllegalArgumentException.class,
            () -> a.publish("app", 2, Map.of("x", "1"), List.of("x")));
        assertThrows(
            IllegalArgumentException.class, () -> a.publish("app", 2, Map.of("", "1"), List.of()));
        Map<String, String> many = new TreeMap<>();
        for (int i = 0; i < 121; i++) {
          many.put("s" + i, "v");
        }
        assertThrows(IllegalArgumentException.class, () -> a.publish("app", 2, many, List.of()));
        assertThrows(IllegalArgumentException.class, () -> new ConfigService(k, ROOT, 0));
        assertThrows(IllegalArgumentException.class, () -> new ConfigService(k, ROOT, 10_001));
        assertEquals(2, a.read("app").revision(), "nothing invalid was applied");
      }
    }
  }
}
