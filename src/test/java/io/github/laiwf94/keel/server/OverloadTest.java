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
import java.util.function.Supplier;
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
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        StallSampler stalls = new StallSampler()) {
      c.maxPendingWrites = 2;
      c.startAll();
      String leader = c.leaderId();
      long term = c.servers.get(leader).loop().status().term();
      // A refusal other than overload has so far meant a leader change (#94); the message says
      // whether the JVM stalled for longer than an election timeout while the test ran.
      Supplier<String> why =
          () ->
              "; leader "
                  + leader
                  + " in term "
                  + term
                  + " at the start; now "
                  + TlsRotationTest.roles(c)
                  + "; the longest JVM stall was "
                  + stalls.longestMillis()
                  + " ms, with "
                  + stalls.stallsOver100ms()
                  + " over 100 ms";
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
          Supplier<String> body = () -> r.body() + why.get();
          assertEquals(503, r.statusCode(), body);
          assertEquals("1", r.headers().firstValue("Retry-After").orElse(""), body);
          assertTrue(r.body().contains(NodeLoop.OVERLOADED), body);
          assertTrue(r.body().contains("2 writes are waiting"), body);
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
