package io.github.laiwf94.keel.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.client.KeelClient;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Overload end to end: three nodes in their own JVMs with the production tick, and pipelined Java
 * clients that want twice as many writes in flight as the leader lets wait.
 */
class OverloadEndToEndTest {
  static final int CLIENTS = 4;
  static final int WRITES_PER_CLIENT = 512;

  /** Writes the leader lets wait: half of what four full client windows put in flight. */
  static final int LIMIT = CLIENTS * KeelClient.WINDOW / 2;

  @TempDir Path tmp;

  static String key(int client, int i) {
    return "c" + client + "-" + i;
  }

  static String value(int client, int i) {
    return "v" + client + "-" + i;
  }

  static String metric(ProcessCluster c, String id, String name) throws Exception {
    String body =
        c.http
            .send(
                HttpRequest.newBuilder(c.url(id).resolve("/metrics")).build(),
                HttpResponse.BodyHandlers.ofString())
            .body();
    for (String line : body.lines().toList()) {
      if (line.startsWith(name + " ")) {
        return line.substring(name.length() + 1).trim();
      }
    }
    throw new AssertionError("no " + name + " in " + body);
  }

  /**
   * Each client keeps a full window of {@link KeelClient#WINDOW} writes in flight, so the leader is
   * offered twice the {@link #LIMIT} writes it lets wait. Every response any client gets is a 200
   * (201 for opening its session) or a 503, every 503 is a write the leader shed, and each shed
   * write is sent again after its {@code Retry-After} until it applies. In the end every write has
   * applied exactly once: each key holds its own value at the version its write reported.
   */
  @Test
  void fourPipelinedClientsAtTwiceTheLimitGetOnly200sAnd503sAndLoseNoWrite() throws Exception {
    try (ProcessCluster c = new ProcessCluster(tmp, 3)) {
      // The production tick of 25 ms, for a 250 ms election timeout, rather than the 10 ms tick
      // of the other process tests. The leader must keep its term through the whole run.
      c.extraArgs.addAll(List.of("--tick-ms", "25", "--max-pending-writes", String.valueOf(LIMIT)));
      c.startAll();
      String leader = c.leader();
      long term = c.status(leader).orElseThrow().term();
      // The leader first, so that no client starts with a redirect.
      List<URI> endpoints = new ArrayList<>(List.of(c.url(leader)));
      c.ports.keySet().stream()
          .filter(id -> !id.equals(leader))
          .map(c::url)
          .forEach(endpoints::add);
      List<KeelClient> clients = new ArrayList<>();
      try {
        for (int j = 0; j < CLIENTS; j++) {
          KeelClient k =
              new KeelClient(
                  new KeelClient.Options(
                      endpoints, Optional.empty(), Duration.ofSeconds(10), Duration.ofMinutes(2)));
          clients.add(k);
          k.openSession();
        }
        List<List<CompletableFuture<Long>>> writes = new ArrayList<>();
        // Each client's writes start from a thread of their own, so all four windows fill at once.
        try (ExecutorService starters = Executors.newVirtualThreadPerTaskExecutor()) {
          for (int j = 0; j < CLIENTS; j++) {
            List<CompletableFuture<Long>> fs = new ArrayList<>();
            writes.add(fs);
            KeelClient k = clients.get(j);
            int cj = j;
            starters.execute(
                () -> {
                  for (int i = 0; i < WRITES_PER_CLIENT; i++) {
                    fs.add(k.putAsync(key(cj, i), value(cj, i).getBytes(StandardCharsets.UTF_8)));
                  }
                });
          }
        }
        int peak = 0;
        long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(3);
        while (writes.stream().flatMap(List::stream).anyMatch(f -> !f.isDone())) {
          assertTrue(System.nanoTime() < deadline, "the writes finish within 3 minutes");
          peak = Math.max(peak, clients.stream().mapToInt(KeelClient::inFlight).sum());
          Thread.sleep(1);
        }
        int peakInFlight = peak;
        List<List<Long>> versions = new ArrayList<>();
        for (List<CompletableFuture<Long>> fs : writes) {
          List<Long> vs = new ArrayList<>();
          for (CompletableFuture<Long> f : fs) {
            vs.add(f.get());
          }
          versions.add(vs);
        }
        SortedMap<Integer, Long> seen = new TreeMap<>();
        for (KeelClient k : clients) {
          k.responses().forEach((status, n) -> seen.merge(status, n, Long::sum));
        }
        Supplier<String> report =
            () -> {
              StringBuilder b =
                  new StringBuilder("responses by status ")
                      .append(seen)
                      .append("; peak writes in flight ")
                      .append(peakInFlight)
                      .append("; leader ")
                      .append(leader)
                      .append(" in term ")
                      .append(term)
                      .append(" at the start, now");
              for (String id : c.ports.keySet()) {
                try {
                  b.append(' ').append(id).append(' ').append(c.status(id).orElse(null));
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                }
              }
              return b.append(c.logs()).toString();
            };
        assertTrue(Set.of(200, 201, 503).containsAll(seen.keySet()), report);
        assertEquals(CLIENTS, seen.get(201), report);
        assertEquals(
            CLIENTS * WRITES_PER_CLIENT,
            seen.get(200),
            () -> "one 200 for each write, and none lost on the way; " + report.get());
        long shed = seen.getOrDefault(503, 0L);
        assertTrue(shed > 0, report);
        assertTrue(peakInFlight > LIMIT, report);
        assertEquals(
            String.valueOf(shed),
            metric(c, leader, "keel_writes_shed_total"),
            () -> "every 503 was a write the leader shed; " + report.get());
        assertEquals("0", metric(c, leader, "keel_overloaded_total"), report);
        assertEquals("0", metric(c, leader, "keel_pending_writes"), report);
        assertEquals(
            new ProcessCluster.Status("leader", term), c.status(leader).orElseThrow(), report);
        // No write lost and none applied twice, read through the log on the leader.
        KeelClient reader = clients.get(0);
        for (int j = 0; j < CLIENTS; j++) {
          for (int i = 0; i < WRITES_PER_CLIENT; i++) {
            String k = key(j, i);
            KeelClient.Versioned v =
                reader.get(k, "linearizable").orElseThrow(() -> new AssertionError(k + " is lost"));
            assertEquals(value(j, i), v.text(), k);
            assertEquals(versions.get(j).get(i), v.version(), k + " applied once");
          }
        }
      } finally {
        for (KeelClient k : clients) {
          k.close();
        }
      }
    }
  }
}
