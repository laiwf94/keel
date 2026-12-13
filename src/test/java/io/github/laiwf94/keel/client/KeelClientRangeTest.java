package io.github.laiwf94.keel.client;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.server.ClusterAccess;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Scans, TTLs, transactions and watches through the Java client. */
class KeelClientRangeTest {
  @TempDir Path tmp;

  static byte[] b(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  static List<String> keys(List<KeyValue> kvs) {
    return kvs.stream().map(KeyValue::key).toList();
  }

  @Test
  void scansPagesRangesAndKeysOnly() throws Exception {
    try (ClusterAccess c = new ClusterAccess(tmp, 3).tokens("tok", null).startAll()) {
      c.leaderId();
      try (KeelClient k = KeelClientTest.client(c, "n1", Duration.ofSeconds(15))) {
        for (String key : List.of("app/b", "app/a", "app/c", "app/d", "apq", "zz", "ap")) {
          k.put(key, b("v-" + key));
        }
        Page first = k.scan(Scan.prefix("app/").withLimit(3), Optional.empty());
        assertEquals(List.of("app/a", "app/b", "app/c"), keys(first.kvs()));
        assertEquals("v-app/a", first.kvs().get(0).text());
        assertArrayEquals(b("v-app/a"), first.kvs().get(0).value());
        assertTrue(first.nextPageToken().isPresent());
        assertTrue(first.appliedIndex() >= 7, "a scan reports the applied index");
        Page second = k.scan(Scan.prefix("app/").withLimit(3), first.nextPageToken());
        assertEquals(List.of("app/d"), keys(second.kvs()));
        assertTrue(second.nextPageToken().isEmpty());

        assertEquals(
            List.of("app/a", "app/b", "app/c", "app/d"),
            keys(k.scanAll(Scan.prefix("app/").withLimit(1))));
        assertEquals(List.of("ap", "app/a", "app/b"), keys(k.scanAll(Scan.range("ap", "app/c"))));
        assertEquals(List.of("apq", "zz"), keys(k.scanAll(Scan.from("app0"))));
        assertEquals(7, k.scanAll(Scan.prefix("")).size());
        assertEquals(
            List.of("app/c", "app/d"),
            keys(
                k.scanAll(new Scan("app/", "app/c", Optional.empty(), 10, false, "linearizable"))));

        List<KeyValue> lease =
            k.scanAll(Scan.prefix("app/").withKeysOnly(true).withConsistency("lease"));
        assertEquals(4, lease.size());
        assertEquals(0, lease.get(0).value().length, "keys only leaves the values out");
        assertTrue(lease.get(0).version() > 0);
        assertTrue(lease.get(0).toString().startsWith("app/a@"));
        assertEquals(4, k.scanAll(Scan.prefix("app/").withConsistency("stale")).size());

        KeelException bad =
            assertThrows(
                KeelException.class, () -> k.scan(Scan.prefix("app/"), Optional.of("not base64!")));
        assertEquals(400, bad.status());
        assertThrows(IllegalArgumentException.class, () -> Scan.prefix("").withLimit(0));
        assertThrows(IllegalArgumentException.class, () -> Scan.prefix("").withLimit(10_001));
        assertThrows(IllegalArgumentException.class, () -> Scan.range("a", ""));
      }
    }
  }

  @Test
  void ttlsAndTransactions() throws Exception {
    try (ClusterAccess c = new ClusterAccess(tmp, 3).tokens("tok", null).startAll()) {
      c.leaderId();
      try (KeelClient k = KeelClientTest.client(c, "n2", Duration.ofSeconds(15))) {
        k.openSession();
        long lease = k.put("lock", b("me"), Duration.ofMillis(400));
        assertEquals("me", k.get("lock", "linearizable").orElseThrow().text());
        assertThrows(
            KeelException.Conflict.class,
            () -> k.putIf("lock", b("you"), 0, Duration.ofSeconds(1)));
        long renewed = k.putIf("lock", b("me"), lease, Duration.ofMillis(400));
        assertTrue(renewed > lease);
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (k.get("lock", "linearizable").isPresent()) {
          assertTrue(System.nanoTime() < deadline, "the key expires");
          Thread.sleep(50);
        }
        assertThrows(IllegalArgumentException.class, () -> k.put("x", b("v"), Duration.ZERO));
        assertThrows(
            IllegalArgumentException.class, () -> k.put("x", b("v"), Duration.ofNanos(999_999)));
        assertThrows(
            IllegalArgumentException.class, () -> k.put("x", b("v"), Duration.ofSeconds(-1)));
        assertThrows(
            IllegalArgumentException.class,
            () -> k.put("x", b("v"), Duration.ofSeconds(Long.MAX_VALUE)));
        KeelException tooLong =
            assertThrows(KeelException.class, () -> k.put("x", b("v"), Duration.ofDays(366L * 11)));
        assertEquals(400, tooLong.status());

        long port = k.put("app/port", b("8080"));
        k.put("app/color", b("blue"));
        TxnResult ok =
            k.txn(
                Txn.create()
                    .ifVersion("app/port", port)
                    .ifVersion("app/missing", 0)
                    .ifValue("app/color", b("blue"))
                    .ifValue("app/color", Txn.Relation.GREATER, b("aaa"))
                    .ifVersion("app/port", Txn.Relation.LESS, port + 100)
                    .put("app/port", b("8081"))
                    .put("app/build", b("12"), Duration.ofMillis(300))
                    .delete("app/color"));
        assertTrue(ok.succeeded());
        assertEquals(-1, ok.failedCompare());
        KeyValue portNow = k.scanAll(Scan.prefix("app/port")).get(0);
        assertEquals("8081", portNow.text());
        assertEquals(ok.version(), portNow.version(), "every put takes the transaction's index");
        assertTrue(k.get("app/color", "linearizable").isEmpty());
        deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (k.get("app/build", "linearizable").isPresent()) {
          assertTrue(System.nanoTime() < deadline, "a put in a transaction can expire");
          Thread.sleep(50);
        }

        TxnResult failed =
            k.txn(
                Txn.create()
                    .ifVersion("app/port", Txn.Relation.GREATER, 0)
                    .ifValue("app/port", Txn.Relation.NOT_EQUAL, b("8081"))
                    .put("app/port", b("9090")));
        assertFalse(failed.succeeded());
        assertEquals(1, failed.failedCompare());
        assertEquals(Optional.of("app/port"), failed.failedKey());
        assertEquals(0, failed.version());
        assertEquals("8081", k.get("app/port", "linearizable").orElseThrow().text());

        KeelException dup =
            assertThrows(
                KeelException.class, () -> k.txn(Txn.create().put("a", b("1")).delete("a")));
        assertEquals(400, dup.status());
        assertThrows(IllegalArgumentException.class, () -> Txn.create().put("", b("1")));
        assertThrows(IllegalArgumentException.class, () -> Txn.create().ifVersion("a", -1));
        assertTrue(k.txn(Txn.create()).succeeded(), "an empty transaction applies");
      }
    }
  }

  @Test
  void watchResumesOnAnotherNodeWithoutGapsOrRepeats() throws Exception {
    try (ClusterAccess c =
        new ClusterAccess(tmp, 3)
            .tokens("tok", null)
            .watches(Duration.ofMillis(200), 1 << 16)
            .startAll()) {
      String leader = c.leaderId();
      String follower = c.ids().stream().filter(i -> !i.equals(leader)).findFirst().orElseThrow();
      try (KeelClient k = KeelClientTest.client(c, follower, Duration.ofSeconds(15));
          KeelClient writer = KeelClientTest.client(c, leader, Duration.ofSeconds(15))) {
        writer.openSession();
        long before = writer.put("cfg/zero", b("0"));
        Watch w = k.watchPrefix("cfg/", before + 1);
        try (w) {
          assertEquals(URI.create(c.url(follower)), w.node());
          assertEquals(before, w.position());
          List<String> expected = new ArrayList<>();
          for (int i = 0; i < 5; i++) {
            writer.put("cfg/" + i, b("v" + i));
            expected.add("put cfg/" + i + "=v" + i);
          }
          writer.put("other", b("x"));
          writer.txn(Txn.create().put("cfg/a", b("A")).put("cfg/b", b("B")).delete("cfg/0"));
          expected.add("put cfg/a=A");
          expected.add("put cfg/b=B");
          expected.add("delete cfg/0");
          List<String> seen = new ArrayList<>();
          long txnVersion = 0;
          while (seen.size() < expected.size()) {
            Watch.Batch batch = w.poll(Duration.ofSeconds(10)).orElseThrow();
            for (Watch.Event e : batch.events()) {
              seen.add(e.toString());
            }
            if (batch.events().size() == 3) {
              txnVersion = batch.version();
            }
          }
          assertEquals(expected, seen, "a transaction's changes arrive in one batch");
          assertTrue(txnVersion > 0);
          assertEquals(txnVersion, w.position());

          // The node the watch reads from dies; writes go on and the watch picks up elsewhere.
          c.stop(follower);
          List<String> later = new ArrayList<>();
          for (int i = 5; i < 10; i++) {
            writer.put("cfg/" + i, b("v" + i));
            later.add("put cfg/" + i + "=v" + i);
          }
          writer.delete("cfg/1");
          later.add("delete cfg/1");
          List<String> after = new ArrayList<>();
          long last = txnVersion;
          while (after.size() < later.size()) {
            Watch.Batch batch = w.poll(Duration.ofSeconds(20)).orElseThrow();
            assertTrue(batch.version() > last, "versions only go up");
            last = batch.version();
            for (Watch.Event e : batch.events()) {
              after.add(e.deleted() ? "delete " + e.key() : "put " + e.key() + "=" + e.text());
              assertArrayEquals(e.deleted() ? new byte[0] : b(e.text()), e.value());
            }
          }
          assertEquals(later, after, "nothing repeated or skipped across the move");
          assertFalse(w.node().equals(URI.create(c.url(follower))));
          assertTrue(w.poll(Duration.ofMillis(300)).isEmpty(), "nothing more to see");
        }
        assertThrows(IllegalStateException.class, () -> w.poll(Duration.ZERO));
      }
    }
  }

  @Test
  void watchFromNowIdleReconnectCompactionAndErrors() throws Exception {
    try (ClusterAccess c =
        new ClusterAccess(tmp, 1)
            .tokens("tok", null)
            .watches(Duration.ofMinutes(1), 4)
            .startAll()) {
      c.leaderId();
      try (KeelClient k = KeelClientTest.client(c, "n1", Duration.ofSeconds(5))) {
        long v1 = k.put("a", b("1"));
        // No progress lines for a minute: the watch reconnects every 200 ms but keeps its place.
        try (Watch w = k.watch(Watch.Target.key("a"), 0, Duration.ofMillis(200))) {
          assertEquals(0, w.position());
          assertTrue(w.poll(Duration.ofMillis(700)).isEmpty());
          assertTrue(w.position() >= v1, "starting from now reads the node's index");
          long v2 = k.put("a", b("2"));
          k.put("b", b("x"));
          Watch.Batch batch = w.next();
          assertEquals(v2, batch.version());
          assertEquals("2", batch.events().get(0).text());
          assertFalse(batch.events().get(0).deleted());
        }

        for (int i = 0; i < 10; i++) {
          k.put("fill/" + i, b("x"));
        }
        try (Watch old = k.watchKey("a", 1)) {
          KeelException.Compacted e =
              assertThrows(KeelException.Compacted.class, () -> old.poll(Duration.ofSeconds(5)));
          assertTrue(e.oldestVersion() > 1);
          assertEquals(410, e.status());
          assertFalse(e.outcomeUnknown());
        }
        assertThrows(IllegalArgumentException.class, () -> k.watchKey("a", -1));
        assertThrows(IllegalArgumentException.class, () -> k.watchKey("", 0));
        assertThrows(
            IllegalArgumentException.class,
            () -> k.watch(Watch.Target.prefix(""), 0, Duration.ZERO));
      }

      try (KeelClient wrong =
              new KeelClient(
                  new KeelClient.Options(
                      List.of(URI.create(c.url("n1"))),
                      Optional.of("wrong"),
                      Duration.ofSeconds(1),
                      Duration.ofSeconds(1)));
          Watch w = wrong.watchPrefix("", 0)) {
        KeelException e = assertThrows(KeelException.class, () -> w.poll(Duration.ofSeconds(5)));
        assertEquals(401, e.status());
      }

      c.stop("n1");
      try (KeelClient k = KeelClientTest.client(c, "n1", Duration.ofMillis(300));
          Watch w = k.watchPrefix("", 1)) {
        KeelException e = assertThrows(KeelException.class, () -> w.poll(Duration.ofSeconds(10)));
        assertTrue(e.getMessage().startsWith("watch gave up"), e.getMessage());
        assertEquals(0, e.status());
      }
    }
  }

  @Test
  void watchLinesAndResponsesAreCheckedStrictly() throws Exception {
    Watch.Item line =
        Watch.parse(
            b(
                "{\"version\":7,\"events\":[{\"type\":\"put\",\"key\":\"k\",\"value\":\"dg==\"},"
                    + "{\"type\":\"delete\",\"key\":\"j\"}]}"));
    Watch.Batch batch = assertInstanceOf(Watch.Line.class, line).batch();
    assertEquals(7, batch.version());
    assertEquals("put k=v", batch.events().get(0).toString());
    assertEquals("delete j", batch.events().get(1).toString());
    assertEquals(
        12,
        assertInstanceOf(
                Watch.Compacted.class,
                Watch.parse(b("{\"error\":\"compacted\",\"oldest_version\":12}")))
            .oldest());
    assertEquals(
        "shutting down",
        assertInstanceOf(Watch.End.class, Watch.parse(b("{\"error\":\"shutting down\"}")))
            .reason());
    for (String bad :
        List.of(
            "[]",
            "{\"version\":\"7\",\"events\":[]}",
            "{\"version\":7}",
            "{\"version\":7,\"events\":[{\"type\":\"move\",\"key\":\"k\"}]}",
            "{\"version\":7,\"events\":[{\"type\":\"put\",\"key\":\"k\",\"value\":\"%%\"}]}",
            "{\"version\":7,\"events\":[1]}")) {
      assertThrows(IllegalArgumentException.class, () -> Watch.parse(b(bad)), bad);
    }

    ByteArrayInputStream in = new ByteArrayInputStream(b("one\n\ntwo\nthree"));
    assertEquals("one", new String(Watch.readLine(in), StandardCharsets.UTF_8));
    assertEquals(0, Watch.readLine(in).length);
    assertEquals("two", new String(Watch.readLine(in), StandardCharsets.UTF_8));
    assertThrows(IOException.class, () -> Watch.readLine(in), "a torn last line");
    assertEquals(null, Watch.readLine(new ByteArrayInputStream(new byte[0])));
    byte[] huge = new byte[Watch.MAX_LINE_BYTES + 1];
    assertThrows(IOException.class, () -> Watch.readLine(new ByteArrayInputStream(huge)));

    assertThrows(KeelException.class, () -> Page.parse(b("{\"kvs\":7}"), 0));
    assertThrows(KeelException.class, () -> Page.parse(b("{\"kvs\":[],\"more\":true}"), 0));
    assertThrows(KeelException.class, () -> Page.parse(b("not json"), 0));
    KeelException unknown = assertThrows(KeelException.class, () -> TxnResult.parse(200, b("{}")));
    assertTrue(unknown.outcomeUnknown(), "a write with an unreadable answer may have applied");
    assertEquals(Optional.empty(), TxnResult.parse(412, b("{\"failed_compare\":3}")).failedKey());
  }
}
