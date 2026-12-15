package io.github.laiwf94.keel.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** A leader with more writes waiting than it allows sheds the rest with 503 and Retry-After. */
class OverloadTest {
  @TempDir Path tmp;

  static int get(HttpClient http, String base, String key) throws Exception {
    return http.send(
            HttpRequest.newBuilder(URI.create(base + "/v1/kv/" + key)).build(),
            HttpResponse.BodyHandlers.discarding())
        .statusCode();
  }

  @Test
  void writesBeyondTheLimitGet503WithRetryAfterAndAreNotApplied() throws Exception {
    try (LocalCluster c = new LocalCluster(tmp, 3);
        HttpClient http = HttpClient.newHttpClient();
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
      c.maxPendingWrites = 2;
      c.startAll();
      String leader = c.leaderId();
      List<String> applied = new ArrayList<>();
      List<String> shed = new ArrayList<>();
      for (int round = 0; round < 50 && shed.isEmpty(); round++) {
        CountDownLatch go = new CountDownLatch(1);
        List<Future<HttpResponse<String>>> rs = new ArrayList<>();
        for (int i = 0; i < 64; i++) {
          String key = "r" + round + "-" + i;
          HttpRequest put =
              HttpRequest.newBuilder(URI.create(c.url(leader) + "/v1/kv/" + key))
                  .PUT(HttpRequest.BodyPublishers.ofString("v"))
                  .build();
          rs.add(
              pool.submit(
                  () -> {
                    go.await();
                    return http.send(put, HttpResponse.BodyHandlers.ofString());
                  }));
        }
        go.countDown();
        for (int i = 0; i < rs.size(); i++) {
          HttpResponse<String> r = rs.get(i).get();
          String key = "r" + round + "-" + i;
          if (r.statusCode() == 200) {
            applied.add(key);
            continue;
          }
          assertEquals(503, r.statusCode(), r.body());
          assertEquals("1", r.headers().firstValue("Retry-After").orElse(""), r.body());
          assertTrue(r.body().contains(NodeLoop.OVERLOADED), r.body());
          assertTrue(r.body().contains("2 writes are waiting"), r.body());
          shed.add(key);
        }
      }
      assertTrue(!shed.isEmpty(), "64 writes at once against a limit of 2 shed some");
      assertTrue(!applied.isEmpty(), "and admit some");
      for (String key : applied) {
        assertEquals(200, get(http, c.url(leader), key), key);
      }
      for (String key : shed) {
        assertEquals(404, get(http, c.url(leader), key), "a shed write never applies: " + key);
      }
      assertEquals(0, c.servers.get(leader).loop().pendingWrites());
      String metrics =
          http.send(
                  HttpRequest.newBuilder(URI.create(c.url(leader) + "/metrics")).build(),
                  HttpResponse.BodyHandlers.ofString())
              .body();
      assertTrue(metrics.contains("keel_writes_shed_total " + shed.size()), metrics);
      assertTrue(metrics.contains("keel_pending_writes 0"), metrics);
    }
  }
}
