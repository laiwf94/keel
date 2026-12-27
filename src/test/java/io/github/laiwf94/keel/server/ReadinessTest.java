package io.github.laiwf94.keel.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.codec.JsonReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * GET /readyz on real nodes: not ready without a leader, ready once one is elected, and on the
 * leader a stopped follower that misses writes is reported slow, logged and counted, then reported
 * caught up once it is back.
 */
class ReadinessTest {
  @TempDir Path tmp;
  final HttpClient http = HttpClient.newHttpClient();

  record Ready(int status, Map<String, Object> body) {
    @SuppressWarnings("unchecked")
    List<String> slowFollowers() {
      return (List<String>) body.get("slow_followers");
    }

    @SuppressWarnings("unchecked")
    List<Map<String, Object>> followers() {
      return (List<Map<String, Object>>) body.get("followers");
    }
  }

  @SuppressWarnings("unchecked")
  Ready readyz(LocalCluster c, String id) throws Exception {
    HttpResponse<byte[]> r =
        http.send(
            HttpRequest.newBuilder(URI.create(c.url(id) + "/readyz")).build(),
            HttpResponse.BodyHandlers.ofByteArray());
    assertEquals("application/json", r.headers().firstValue("Content-Type").orElseThrow());
    return new Ready(r.statusCode(), (Map<String, Object>) JsonReader.parse(r.body(), 8, 10_000));
  }

  String metrics(LocalCluster c, String id) throws Exception {
    return http.send(
            HttpRequest.newBuilder(URI.create(c.url(id) + "/metrics")).build(),
            HttpResponse.BodyHandlers.ofString())
        .body();
  }

  double metric(LocalCluster c, String id, String series) throws Exception {
    for (String line : metrics(c, id).lines().toList()) {
      if (line.startsWith(series + " ")) {
        return Double.parseDouble(line.substring(series.length() + 1));
      }
    }
    throw new AssertionError("no series " + series);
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
  void readinessFollowsTheLeaderAndTheLeaderReportsASlowFollower() throws Exception {
    try (LocalCluster c = new LocalCluster(tmp, 3)) {
      c.slowFollowerMs = 300;
      // One node of three alone cannot elect a leader: alive, but not ready.
      c.start("n1");
      Ready alone = readyz(c, "n1");
      assertEquals(503, alone.status(), alone.body().toString());
      assertEquals(false, alone.body().get("ready"));
      assertEquals(List.of("no leader known"), alone.body().get("reasons"));
      assertEquals(JsonReader.NULL, alone.body().get("leader"));
      assertEquals(List.of(), alone.followers());
      assertEquals(0.0, metric(c, "n1", "keel_ready"));
      // The probe's 503 is its answer, not a server error.
      assertEquals(0.0, metric(c, "n1", "keel_http_errors_total"));

      c.start("n2");
      c.start("n3");
      String leader = c.leaderId();
      for (String id : c.servers.keySet()) {
        String node = id;
        FailureTest.await(
            () -> {
              try {
                return readyz(c, node).status() == 200;
              } catch (Exception e) {
                throw new IllegalStateException(e);
              }
            },
            node + " ready");
        Ready r = readyz(c, node);
        assertEquals(true, r.body().get("ready"));
        assertEquals(List.of(), r.body().get("reasons"));
        assertEquals(leader, r.body().get("leader"));
        assertEquals(1000L, r.body().get("max_apply_lag"));
        assertEquals(300L, r.body().get("slow_follower_ms"));
        assertEquals(1.0, metric(c, node, "keel_ready"));
      }
      Ready lead = readyz(c, leader);
      assertEquals("leader", lead.body().get("role"));
      assertEquals(2, lead.followers().size());
      assertEquals(List.of(), lead.slowFollowers());
      assertEquals(0.0, metric(c, leader, "keel_replication_slow_followers"));

      List<String> followers = new ArrayList<>(c.servers.keySet());
      followers.remove(leader);
      String stopped = followers.get(0);
      String other = followers.get(1);
      assertEquals(List.of(), readyz(c, other).followers(), "only a leader reports followers");

      // A stopped follower misses writes and, past the threshold, is slow. The leader still
      // commits with the other follower, so it stays ready.
      c.stop(stopped);
      for (int i = 0; i < 20; i++) {
        put(c, leader, "k" + i);
      }
      FailureTest.await(
          () -> {
            try {
              return readyz(c, leader).slowFollowers().equals(List.of(stopped));
            } catch (Exception e) {
              throw new IllegalStateException(e);
            }
          },
          stopped + " reported slow");
      Ready slow = readyz(c, leader);
      assertEquals(200, slow.status(), slow.body().toString());
      Map<String, Object> s =
          slow.followers().stream().filter(f -> f.get("id").equals(stopped)).findFirst().get();
      assertEquals(true, s.get("slow"));
      assertTrue((Long) s.get("lag") >= 20, s.toString());
      assertTrue((Long) s.get("delay_ms") > 300, s.toString());
      Map<String, Object> o =
          slow.followers().stream().filter(f -> f.get("id").equals(other)).findFirst().get();
      assertEquals(false, o.get("slow"));
      assertEquals(1.0, metric(c, leader, "keel_replication_slow_followers"));
      assertTrue(
          metric(c, leader, "keel_replication_follower_delay_seconds{follower=\"" + stopped + "\"}")
              > 0.3);
      assertTrue(
          logs(c).contains("\"event\":\"slow_follower\",\"follower\":\"" + stopped + "\""),
          "no slow_follower line for " + stopped);

      // Back, it catches up and is no longer slow.
      c.start(stopped);
      FailureTest.await(
          () -> {
            try {
              return readyz(c, leader).slowFollowers().isEmpty();
            } catch (Exception e) {
              throw new IllegalStateException(e);
            }
          },
          stopped + " caught up");
      assertEquals(leader, c.leaderId(), "leadership moved during the test");
      assertEquals(0.0, metric(c, leader, "keel_replication_slow_followers"));
      assertTrue(
          logs(c).contains("\"event\":\"follower_caught_up\",\"follower\":\"" + stopped + "\""),
          "no follower_caught_up line for " + stopped);

      // Only GET is allowed.
      HttpResponse<String> post =
          http.send(
              HttpRequest.newBuilder(URI.create(c.url(leader) + "/readyz"))
                  .POST(HttpRequest.BodyPublishers.noBody())
                  .build(),
              HttpResponse.BodyHandlers.ofString());
      assertEquals(405, post.statusCode());
    }
  }
}
