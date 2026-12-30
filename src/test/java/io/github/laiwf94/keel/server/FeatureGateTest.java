package io.github.laiwf94.keel.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.codec.JsonReader;
import io.github.laiwf94.keel.kv.KvMachine;
import io.github.laiwf94.keel.raft.Feature;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The cluster feature version on real nodes: raised by the leader once every member supports it,
 * held back by one node of an older release, and a node too old for the cluster's version stops.
 */
class FeatureGateTest {
  @TempDir Path tmp;
  final HttpClient http = HttpClient.newHttpClient();

  static int featureVersion(LocalCluster c, String id) {
    return ((KvMachine) c.servers.get(id).loop().machine()).featureVersion();
  }

  static void await(BooleanSupplier condition, String what) throws InterruptedException {
    long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
    while (!condition.getAsBoolean()) {
      assertTrue(System.nanoTime() < deadline, "timed out waiting for " + what);
      Thread.sleep(20);
    }
  }

  static void awaitVersion(LocalCluster c, int version) throws InterruptedException {
    for (String id : c.servers.keySet()) {
      await(() -> featureVersion(c, id) == version, id + " at feature version " + version);
    }
  }

  @SuppressWarnings("unchecked")
  Map<String, Object> status(LocalCluster c, String id) throws Exception {
    HttpResponse<byte[]> r =
        http.send(
            HttpRequest.newBuilder(URI.create(c.url(id) + "/v1/status")).build(),
            HttpResponse.BodyHandlers.ofByteArray());
    assertEquals(200, r.statusCode());
    return (Map<String, Object>) JsonReader.parse(r.body(), 8, 10_000);
  }

  String metrics(LocalCluster c, String id) throws Exception {
    return http.send(
            HttpRequest.newBuilder(URI.create(c.url(id) + "/metrics")).build(),
            HttpResponse.BodyHandlers.ofString())
        .body();
  }

  void put(LocalCluster c, String id, String key) throws Exception {
    HttpResponse<String> r =
        http.send(
            HttpRequest.newBuilder(URI.create(c.url(id) + "/v1/kv/" + key))
                .PUT(HttpRequest.BodyPublishers.ofString("v"))
                .build(),
            HttpResponse.BodyHandlers.ofString());
    assertEquals(200, r.statusCode(), r.body());
  }

  String logs(LocalCluster c) {
    return c.logs.toString(StandardCharsets.UTF_8);
  }

  @Test
  void aClusterOfThisReleaseIsRaisedToItsLatestVersion() throws Exception {
    try (LocalCluster c = new LocalCluster(tmp, 3).startAll()) {
      awaitVersion(c, Feature.LATEST);
      for (String id : c.servers.keySet()) {
        Map<String, Object> s = status(c, id);
        assertEquals((long) Feature.LATEST, ((Number) s.get("feature_version")).longValue());
        assertEquals((long) Feature.LATEST, ((Number) s.get("max_feature_version")).longValue());
        String m = metrics(c, id);
        assertTrue(m.contains("\nkeel_cluster_feature_version " + Feature.LATEST), m);
        assertTrue(m.contains("\nkeel_max_feature_version " + Feature.LATEST), m);
      }
      assertTrue(logs(c).contains("\"event\":\"feature_version_raised\""), logs(c));
      // Exactly one raise: once at the latest version the leader proposes nothing more.
      Thread.sleep(3 * KeelServer.FEATURE_CHECK_INTERVAL.toMillis());
      String leader = c.leaderId();
      assertTrue(
          metrics(c, leader).contains("\nkeel_feature_version_raises_total 1"), metrics(c, leader));
    }
  }

  @Test
  void oneOlderNodeHoldsTheClusterBackUntilItIsUpgraded() throws Exception {
    try (LocalCluster c = new LocalCluster(tmp, 3)) {
      c.maxFeatures.put("n3", Feature.BASE.version());
      c.startAll();
      String leader = c.leaderId();
      for (int i = 0; i < 20; i++) {
        put(c, leader, "k" + i);
      }
      // Several checks later the cluster is still at the base version on every node.
      Thread.sleep(4 * KeelServer.FEATURE_CHECK_INTERVAL.toMillis());
      for (String id : c.servers.keySet()) {
        assertEquals(Feature.BASE.version(), featureVersion(c, id), id);
      }
      assertEquals(
          (long) Feature.BASE.version(),
          ((Number) status(c, "n3").get("max_feature_version")).longValue());
      assertFalse(logs(c).contains("feature_version_raised"), logs(c));
      // Upgrade n3 in place: once it is back and replying, the cluster moves up.
      c.stop("n3");
      c.maxFeatures.remove("n3");
      c.start("n3");
      awaitVersion(c, Feature.LATEST);
      put(c, c.leaderId(), "after");
    }
  }

  @Test
  void aNodeTooOldForTheClusterStopsInsteadOfApplyingWhatItCannotRead() throws Exception {
    try (LocalCluster c = new LocalCluster(tmp, 3).startAll()) {
      awaitVersion(c, Feature.LATEST);
      // Enough writes after the raise that the nodes take snapshots (every 50 entries here) that
      // carry the version, as well as the log entry that raised it.
      String leader = c.leaderId();
      for (int i = 0; i < 120; i++) {
        put(c, leader, "k" + i);
      }
      String follower =
          c.servers.keySet().stream().filter(id -> !id.equals(leader)).findFirst().orElseThrow();
      c.stop(follower);
      c.maxFeatures.put(follower, Feature.BASE.version());
      KeelServer old;
      try {
        old = c.start(follower);
      } catch (IOException | RuntimeException e) {
        old = null;
        assertTrue(String.valueOf(e.getMessage()).contains("feature version"), e.toString());
      }
      if (old != null) {
        KeelServer o = old;
        await(() -> !o.loop().isRunning(), "the old node to stop");
      }
      assertTrue(logs(c).contains("the cluster is at feature version " + Feature.LATEST), logs(c));
      // The other two carry on.
      put(c, c.leaderId(), "still-writable");
    }
  }
}
