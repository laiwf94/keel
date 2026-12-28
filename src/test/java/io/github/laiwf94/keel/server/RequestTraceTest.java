package io.github.laiwf94.keel.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.codec.JsonReader;
import io.github.laiwf94.keel.obs.Log;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Follows one request id through the logs of three real servers: from the HTTP request through the
 * proposal, the leader's fsync, each follower's acknowledgement, the commit and the apply.
 */
class RequestTraceTest {
  @TempDir Path tmp;
  final HttpClient http = HttpClient.newHttpClient();

  /** Every log line the cluster wrote that carries {@code requestId}, in the order written. */
  @SuppressWarnings("unchecked")
  static List<Map<String, Object>> lines(LocalCluster c, String requestId) {
    List<Map<String, Object>> out = new ArrayList<>();
    for (String line : c.logs.toString(StandardCharsets.UTF_8).lines().toList()) {
      if (line.contains("\"" + requestId + "\"")) {
        Map<String, Object> m =
            (Map<String, Object>) JsonReader.parse(line.getBytes(StandardCharsets.UTF_8), 4, 1_000);
        if (requestId.equals(m.get("request_id"))) {
          out.add(m);
        }
      }
    }
    return out;
  }

  static List<String> stages(List<Map<String, Object>> lines) {
    List<String> out = new ArrayList<>();
    for (Map<String, Object> m : lines) {
      out.add(m.get("event").equals("span") ? (String) m.get("stage") : (String) m.get("event"));
    }
    return out;
  }

  static long number(Map<String, Object> m, String field) {
    return ((Number) m.get(field)).longValue();
  }

  HttpResponse<String> put(LocalCluster c, String node, String key, String id, boolean forced)
      throws Exception {
    HttpRequest.Builder b =
        HttpRequest.newBuilder(URI.create(c.url(node) + "/v1/kv/" + key))
            .header("X-Request-Id", id)
            .PUT(HttpRequest.BodyPublishers.ofString("v"));
    if (forced) {
      b.header("Keel-Trace", "true");
    }
    return http.send(b.build(), HttpResponse.BodyHandlers.ofString());
  }

  /** Waits until both followers' acknowledgements of {@code id}'s write are logged. */
  static List<Map<String, Object>> awaitBothFollowers(LocalCluster c, String id)
      throws InterruptedException {
    long deadline = System.nanoTime() + 10_000_000_000L;
    while (true) {
      List<Map<String, Object>> lines = lines(c, id);
      long acks = stages(lines).stream().filter("replicate"::equals).count();
      if (acks == 2 || System.nanoTime() > deadline) {
        return lines;
      }
      Thread.sleep(10);
    }
  }

  @Test
  void aWriteIsFollowedFromHttpThroughApplyOnTheLeader() throws Exception {
    try (LocalCluster c = new LocalCluster(tmp, 3).startAll()) {
      String leader = c.leaderId();
      HttpResponse<String> r = put(c, leader, "traced", "trace-put-1", false);
      assertEquals(200, r.statusCode(), r.body());
      assertEquals("trace-put-1", r.headers().firstValue("X-Request-Id").orElseThrow());
      long version = Long.parseLong(r.body().replaceAll("\\D", ""));

      List<Map<String, Object>> lines = awaitBothFollowers(c, "trace-put-1");
      List<String> stages = stages(lines);
      for (Map<String, Object> m : lines) {
        assertEquals(leader, m.get("node"), m.toString());
        assertEquals("DEBUG", m.get("level"), m.toString());
      }
      // Each stage once, in order, but for a follower acknowledging before the leader's fsync ends
      // or after the commit: a quorum needs only one of them.
      List<String> core = new ArrayList<>(stages);
      core.removeIf("replicate"::equals);
      assertEquals(
          List.of("propose", "persist", "commit", "apply", "done", "http"),
          core,
          stages.toString());
      assertTrue(stages.indexOf("replicate") < stages.indexOf("commit"), stages.toString());
      Set<String> followers = new TreeSet<>();
      long previousUs = -1;
      for (Map<String, Object> m : lines) {
        if (m.get("event").equals("span")) {
          if (!m.get("stage").equals("done")) {
            assertEquals(version, number(m, "index"), m.toString());
          }
          long us = number(m, "us");
          if (!m.get("stage").equals("replicate")) {
            assertTrue(us >= previousUs, lines.toString());
            previousUs = us;
          }
        }
        if ("replicate".equals(m.get("stage"))) {
          followers.add((String) m.get("follower"));
        }
      }
      Set<String> expected = new TreeSet<>(c.ports.keySet());
      expected.remove(leader);
      assertEquals(expected, followers);
      Map<String, Object> propose = lines.get(stages.indexOf("propose"));
      assertEquals(c.awaitLeader().loop().status().term(), number(propose, "term"));
      assertEquals("applied", lines.get(stages.indexOf("done")).get("outcome"));
      Map<String, Object> done = lines.get(stages.indexOf("http"));
      assertEquals(200L, number(done, "status"));
      assertEquals("PUT", done.get("method"));

      // A follower refuses the write without proposing it and redirects to the leader.
      String follower = expected.iterator().next();
      assertEquals(307, put(c, follower, "traced", "trace-redirected", false).statusCode());
      List<Map<String, Object>> redirected = lines(c, "trace-redirected");
      assertEquals(List.of("done", "http"), stages(redirected));
      assertEquals("not leader", redirected.get(0).get("outcome"));
      assertEquals(follower, redirected.get(0).get("node"));
      assertEquals(307L, number(redirected.get(1), "status"));

      // A read logs the index it was served at.
      HttpResponse<String> got =
          http.send(
              HttpRequest.newBuilder(URI.create(c.url(leader) + "/v1/kv/traced"))
                  .header("X-Request-Id", "trace-get-1")
                  .build(),
              HttpResponse.BodyHandlers.ofString());
      assertEquals(200, got.statusCode());
      List<Map<String, Object>> read = lines(c, "trace-get-1");
      assertEquals(List.of("read", "http"), stages(read));
      assertEquals("linearizable", read.get(0).get("consistency"));
      assertTrue(number(read.get(0), "index") >= version);
    }
  }

  @Test
  void atInfoLevelOnlyRequestsThatAskAreTraced() throws Exception {
    LocalCluster c = new LocalCluster(tmp, 3);
    c.logLevel = Log.Level.INFO;
    try (c) {
      c.startAll();
      String leader = c.leaderId();
      assertEquals(200, put(c, leader, "quiet", "trace-quiet", false).statusCode());
      assertEquals(200, put(c, leader, "loud", "trace-loud", true).statusCode());
      List<Map<String, Object>> loud = awaitBothFollowers(c, "trace-loud");
      List<String> stages = stages(loud);
      assertTrue(
          stages.containsAll(
              List.of("propose", "persist", "replicate", "commit", "apply", "done", "http")),
          stages.toString());
      for (Map<String, Object> m : loud) {
        assertEquals("INFO", m.get("level"), m.toString());
      }
      assertEquals(List.of(), lines(c, "trace-quiet"));
    }
  }

  @Test
  void aTraceIsNotCarriedOverToTheNextRequest() throws Exception {
    LocalCluster c = new LocalCluster(tmp, 3);
    c.logLevel = Log.Level.INFO;
    try (c) {
      c.startAll();
      String leader = c.leaderId();
      HttpResponse<String> loud = put(c, leader, "first", "trace-first", true);
      assertEquals(200, loud.statusCode(), loud.body());
      long version = Long.parseLong(loud.body().replaceAll("\\D", ""));
      for (int i = 0; i < 5; i++) {
        assertEquals(200, put(c, leader, "after" + i, "trace-after-" + i, false).statusCode());
      }
      List<Map<String, Object>> lines = awaitBothFollowers(c, "trace-first");
      List<String> stages = stages(lines);
      stages.removeIf("replicate"::equals);
      assertEquals(
          List.of("propose", "persist", "commit", "apply", "done", "http"),
          stages,
          "the untraced puts that followed were logged under trace-first: " + lines);
      for (Map<String, Object> m : lines) {
        if (m.containsKey("index")) {
          assertEquals(version, number(m, "index"), m.toString());
        }
      }
      for (int i = 0; i < 5; i++) {
        assertEquals(List.of(), lines(c, "trace-after-" + i));
      }
    }
  }
}
