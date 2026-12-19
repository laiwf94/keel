package io.github.laiwf94.keel.bench;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.client.KeelClient;
import io.github.laiwf94.keel.server.ClusterAccess;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class BenchTest {
  @TempDir Path tmp;

  @Test
  void histogramPercentilesAreWithinItsPrecision() {
    LatencyHistogram h = new LatencyHistogram();
    assertEquals(0, h.percentile(50));
    for (long v = 1; v <= 100_000; v++) {
      h.record(v);
    }
    assertEquals(100_000, h.count());
    for (double p : new double[] {1, 50, 90, 99, 99.9}) {
      long exact = (long) Math.ceil(p / 100 * 100_000);
      long got = h.percentile(p);
      assertTrue(Math.abs(got - exact) <= exact / 64 + 1, p + ": " + got + " vs " + exact);
    }
    assertEquals(100_000, h.percentile(100));
    assertEquals(100_000, h.max());
    LatencyHistogram other = new LatencyHistogram();
    other.record(-5);
    other.record(Long.MAX_VALUE / 2);
    h.merge(other);
    assertEquals(100_002, h.count());
    assertEquals(Long.MAX_VALUE / 2, h.percentile(100));
    assertEquals(0, other.percentile(1));
    Random r = new Random(1);
    LatencyHistogram small = new LatencyHistogram();
    for (int i = 0; i < 1000; i++) {
      small.record(r.nextInt(64));
    }
    assertTrue(small.percentile(50) < 64);
  }

  @Test
  void reportsP999InTheTableAndAsJson() {
    LatencyHistogram h = new LatencyHistogram();
    for (long v = 1; v <= 10_000; v++) {
      h.record(v < 9_990 ? 1_000 : 50_000 + v);
    }
    Bench.Result r =
        new Bench.Result(Bench.Workload.READ_LEASE, 8, 10_000, 3, Duration.ofSeconds(4), h);
    String header = Bench.header();
    String row = Bench.row(r);
    assertTrue(header.contains("p99 ms") && header.contains("p999 ms"), header);
    String[] cols = row.trim().split("\\s+", -1);
    assertEquals("read-lease", cols[0]);
    assertEquals("2500", cols[2]);
    assertEquals(String.format(java.util.Locale.ROOT, "%.2f", h.percentile(50) / 1000.0), cols[3]);
    assertEquals(String.format(java.util.Locale.ROOT, "%.2f", h.percentile(99) / 1000.0), cols[4]);
    assertEquals(
        String.format(java.util.Locale.ROOT, "%.2f", h.percentile(99.9) / 1000.0), cols[5]);
    assertTrue(Double.parseDouble(cols[3]) < 1.1 && Double.parseDouble(cols[5]) > 50, row);
    assertEquals("60.00", cols[6]);
    assertEquals("3", cols[7]);
    Object parsed =
        io.github.laiwf94.keel.codec.JsonReader.parse(
            Bench.json(List.of(r)).getBytes(StandardCharsets.UTF_8), 4, 100);
    java.util.Map<?, ?> m = (java.util.Map<?, ?>) assertInstanceOf(List.class, parsed).get(0);
    assertEquals("read-lease", m.get("workload"));
    assertEquals(8L, m.get("clients"));
    assertEquals(10_000L, m.get("ops"));
    assertEquals(3L, m.get("errors"));
    assertEquals(4_000L, m.get("window_ms"));
    assertEquals(2_500L, m.get("ops_per_s"));
    assertEquals(h.percentile(50), m.get("p50_us"));
    assertEquals(h.percentile(99), m.get("p99_us"));
    assertEquals(h.percentile(99.9), m.get("p999_us"));
    assertEquals(60_000L, m.get("max_us"));
    assertTrue((Long) m.get("p999_us") > 50_000, m.toString());
    assertEquals("[]", Bench.json(List.of()));
  }

  @Test
  void runsEveryWorkloadAgainstALiveCluster() throws Exception {
    try (ClusterAccess c = new ClusterAccess(tmp, 3).startAll()) {
      c.leaderId();
      List<URI> eps = c.ids().stream().map(id -> URI.create(c.url(id))).toList();
      KeelClient.Options opts =
          new KeelClient.Options(
              eps, Optional.empty(), Duration.ofSeconds(1), Duration.ofSeconds(5));
      // The read workloads preload their keys, so the cluster has taken writes before they are
      // timed. Do the same for the write workload: on a cold JVM a new leader can stall the first
      // writes for longer than the whole measured window.
      try (KeelClient warm = new KeelClient(opts)) {
        warm.openSession();
        warm.put("bench-warm", new byte[64]);
      }
      ByteArrayOutputStream buf = new ByteArrayOutputStream();
      PrintStream out = new PrintStream(buf, true, StandardCharsets.UTF_8);
      List<Bench.Result> results =
          List.of(
              Bench.run(
                  () -> new KeelClient(opts),
                  Bench.Workload.WRITE,
                  4,
                  50,
                  64,
                  Duration.ofMillis(200),
                  Duration.ofMillis(700)),
              Bench.run(
                  () -> new KeelClient(opts),
                  Bench.Workload.READ_LINEARIZABLE,
                  4,
                  50,
                  64,
                  Duration.ofMillis(200),
                  Duration.ofMillis(700)),
              Bench.run(
                  () -> new KeelClient(opts),
                  Bench.Workload.READ_LEASE,
                  4,
                  50,
                  64,
                  Duration.ofMillis(200),
                  Duration.ofMillis(700)));
      Bench.print(out, results);
      for (Bench.Result r : results) {
        assertTrue(r.ops() > 10, r.workload() + " did " + r.ops());
        assertEquals(0, r.errors());
        assertTrue(r.opsPerSecond() > 0);
      }
      String table = buf.toString(StandardCharsets.UTF_8);
      assertTrue(table.startsWith("workload"), table);
      assertTrue(table.contains("read-lease"), table);
    }
  }
}
