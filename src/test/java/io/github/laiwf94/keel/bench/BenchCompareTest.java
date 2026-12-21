package io.github.laiwf94.keel.bench;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.codec.JsonReader;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

class BenchCompareTest {
  private static final String SETUP =
      "\"date\":\"20261220T000000Z\",\"commit\":\"abc1234\",\"cpu_model\":\"Test CPU\",\"cpus\":4,"
          + "\"kernel\":\"6.18\",\"java\":\"openjdk 21\",\"heap\":\"512m\",\"clients\":16,"
          + "\"value_size\":100,\"keys\":1000,\"warmup\":\"3s\",\"duration\":\"15s\"";

  private static String result(String workload, long ops, long p50, long p99, long p999) {
    return result(workload, ops, p50, p99, p999, 0);
  }

  private static String result(
      String workload, long ops, long p50, long p99, long p999, long errors) {
    return String.format(
        "{\"workload\":\"%s\",\"clients\":16,\"ops\":%d,\"errors\":%d,\"window_ms\":15000,"
            + "\"ops_per_s\":%d,\"p50_us\":%d,\"p99_us\":%d,\"p999_us\":%d,\"max_us\":%d}",
        workload, ops * 15, errors, ops, p50, p99, p999, p999 * 2);
  }

  private static String run(long nodes, long round, String... results) {
    return String.format(
        "{\"nodes\":%d,\"round\":%d,\"shared_cpus\":false,\"node_cpus\":[],\"client_cpus\":\"3\","
            + "\"results\":[%s]}",
        nodes, round, String.join(",", results));
  }

  private static byte[] doc(String setup, String... runs) {
    return ("{" + setup + ",\"runs\":[" + String.join(",", runs) + "]}")
        .getBytes(StandardCharsets.UTF_8);
  }

  /** Three rounds of three nodes, with the medians 1000 ops/s and 2000, 10000, 20000 us. */
  private static byte[] threeRounds() {
    return doc(
        SETUP,
        run(
            3,
            1,
            result("write", 900, 2500, 9000, 21000),
            result("read-lease", 5000, 800, 2000, 4000)),
        run(
            3,
            2,
            result("write", 1000, 2000, 12000, 20000),
            result("read-lease", 5100, 700, 2100, 3900)),
        run(
            3,
            3,
            result("write", 1300, 1900, 10000, 19000),
            result("read-lease", 4900, 900, 1900, 4100)));
  }

  @Test
  void theMedianIsTakenForEachMetricSeparately() throws Exception {
    BenchCompare.Summary s = BenchCompare.read(threeRounds());
    assertEquals(3, s.rounds());
    assertEquals(
        Map.of("ops_per_s", 1000L, "p50_us", 2000L, "p99_us", 10000L, "p999_us", 20000L),
        s.medians().get(new BenchCompare.Key(3, "write")));
    assertEquals(
        Map.of("ops_per_s", 5000L, "p50_us", 800L, "p99_us", 2000L, "p999_us", 4000L),
        s.medians().get(new BenchCompare.Key(3, "read-lease")));
    assertEquals(5, BenchCompare.median(new long[] {9, 1, 5}));
    assertEquals(4, BenchCompare.median(new long[] {7, 1}));
    assertEquals(3, BenchCompare.median(new long[] {3}));
  }

  @Test
  void aBaselineKeepsTheSetupAndTheMediansAndComparesCleanWithItsRun() throws Exception {
    String baseline = BenchCompare.baseline(threeRounds(), "test numbers");
    Map<?, ?> b =
        (Map<?, ?>) JsonReader.parse(baseline.getBytes(StandardCharsets.UTF_8), 8, 10_000);
    assertEquals("test numbers", b.get("note"));
    assertEquals("abc1234", b.get("commit"));
    assertEquals("Test CPU", b.get("cpu_model"));
    assertEquals(16L, b.get("clients"));
    assertEquals("15s", b.get("duration"));
    assertEquals(3L, b.get("rounds"));
    List<?> medians = (List<?>) b.get("medians");
    assertEquals(2, medians.size());
    Map<?, ?> first = (Map<?, ?>) medians.get(0);
    assertEquals(3L, first.get("nodes"));
    assertEquals("read-lease", first.get("workload"));
    assertEquals(5000L, first.get("ops_per_s"));
    // One median per line, so a new baseline reads well in a diff.
    assertTrue(
        baseline.contains("\n    {\"nodes\":3,\"workload\":\"write\",\"ops_per_s\":1000,"),
        baseline);

    byte[] base = baseline.getBytes(StandardCharsets.UTF_8);
    BenchCompare.Report same = BenchCompare.compare(base, threeRounds(), 5, false);
    assertFalse(same.regressed());
    assertEquals(8, same.lines().size());
    assertTrue(same.lines().stream().allMatch(l -> l.changePercent() == 0));
    assertTrue(same.text().endsWith("no regression larger than 5.0%\n"), same.text());
    // A baseline compares with a baseline too.
    assertFalse(BenchCompare.compare(base, base, 0, false).regressed());
    BenchCompare.BadInput again =
        assertThrows(BenchCompare.BadInput.class, () -> BenchCompare.baseline(base, "x"));
    assertTrue(again.getMessage().contains("already a baseline"), again.getMessage());
  }

  @Test
  void flagsFewerOpsAndHigherLatencyBeyondTheThresholdOnly() throws Exception {
    byte[] base = BenchCompare.baseline(threeRounds(), "b").getBytes(StandardCharsets.UTF_8);
    byte[] now =
        doc(
            SETUP,
            // Writes: ops/s 5% lower is within the threshold, 5.1% lower is not. Lower latency is
            // an improvement, never a regression.
            run(
                3,
                1,
                result("write", 949, 1000, 10500, 21020),
                result("read-lease", 5600, 800, 2000, 4000)));
    BenchCompare.Report r = BenchCompare.compare(base, now, 5, false);
    Map<String, BenchCompare.Line> lines =
        r.lines().stream().collect(Collectors.toMap(l -> l.workload() + " " + l.metric(), l -> l));
    assertTrue(lines.get("write ops_per_s").regression());
    assertEquals(-5.1, lines.get("write ops_per_s").changePercent(), 1e-9);
    assertFalse(lines.get("write p50_us").regression());
    assertFalse(lines.get("write p99_us").regression(), "exactly 5% is not more than 5%");
    assertTrue(lines.get("write p999_us").regression());
    assertFalse(lines.get("read-lease ops_per_s").regression(), "more ops/s is better");
    assertEquals(12.0, lines.get("read-lease ops_per_s").changePercent(), 1e-9);
    assertTrue(r.regressed());
    String text = r.text();
    assertTrue(text.contains("3     write              ops/s"), text);
    assertTrue(text.contains("-5.1%  REGRESSION"), text);
    assertTrue(text.contains("+12.0%\n"), text);
    assertTrue(text.contains("p999 us"), text);
    assertTrue(text.endsWith("2 of 8 numbers regressed by more than 5.0%\n"), text);
    // A larger threshold passes the same run.
    assertFalse(BenchCompare.compare(base, now, 6, false).regressed());
  }

  @Test
  void listsWhatTheRunDidNotMeasureAndNeedsSomethingInCommon() throws Exception {
    byte[] base =
        BenchCompare.baseline(
                doc(
                    SETUP,
                    run(3, 1, result("write", 1000, 1, 1, 1)),
                    run(5, 1, result("write", 900, 1, 1, 1))),
                "b")
            .getBytes(StandardCharsets.UTF_8);
    BenchCompare.Report r =
        BenchCompare.compare(base, doc(SETUP, run(3, 1, result("write", 1000, 1, 1, 1))), 5, false);
    assertEquals(List.of("5 nodes write"), r.notMeasured());
    assertTrue(r.text().contains("not measured in this run: 5 nodes write\n"), r.text());
    BenchCompare.BadInput none =
        assertThrows(
            BenchCompare.BadInput.class,
            () ->
                BenchCompare.compare(
                    base, doc(SETUP, run(7, 1, result("write", 1000, 1, 1, 1))), 5, false));
    assertTrue(none.getMessage().contains("none of the baseline's"), none.getMessage());
  }

  @Test
  void refusesRunsFromAnotherSetupUnlessTold() throws Exception {
    byte[] base = BenchCompare.baseline(threeRounds(), "b").getBytes(StandardCharsets.UTF_8);
    byte[] other =
        doc(
            SETUP
                .replace("\"clients\":16", "\"clients\":4")
                .replace("\"duration\":\"15s\"", "\"duration\":\"2s\""),
            run(3, 1, result("write", 100, 1, 1, 1)));
    BenchCompare.BadInput e =
        assertThrows(
            BenchCompare.BadInput.class, () -> BenchCompare.compare(base, other, 5, false));
    assertTrue(e.getMessage().contains("clients 16 in the baseline, 4 now"), e.getMessage());
    assertTrue(e.getMessage().contains("duration 15s in the baseline, 2s now"), e.getMessage());
    BenchCompare.Report r = BenchCompare.compare(base, other, 5, true);
    assertTrue(r.regressed());
    assertEquals(2, r.setupDifferences().size());
    assertTrue(r.text().startsWith("setup differs: clients 16 in the baseline, 4 now\n"), r.text());
  }

  @Test
  void filesWithoutATargetSentEveryClientToTheFirstNode() throws Exception {
    // The stored baseline and older runs have no "target"; they ran as TARGET=first does.
    String base = BenchCompare.baseline(threeRounds(), "b");
    assertTrue(base.contains("\"target\": \"first\""), base);
    byte[] baseBytes = base.getBytes(StandardCharsets.UTF_8);
    byte[] first = doc(SETUP + ",\"target\":\"first\"", run(3, 1, result("write", 1000, 1, 1, 1)));
    assertTrue(BenchCompare.compare(baseBytes, first, 5, false).setupDifferences().isEmpty());
    for (String t : List.of("leader", "all")) {
      byte[] other =
          doc(SETUP + ",\"target\":\"" + t + "\"", run(3, 1, result("write", 1000, 1, 1, 1)));
      BenchCompare.BadInput e =
          assertThrows(
              BenchCompare.BadInput.class, () -> BenchCompare.compare(baseBytes, other, 5, false));
      assertTrue(
          e.getMessage().contains("target first in the baseline, " + t + " now"), e.getMessage());
      assertEquals(
          List.of("target first in the baseline, " + t + " now"),
          BenchCompare.compare(baseBytes, other, 5, true).setupDifferences());
    }
  }

  @Test
  void filesWithoutACpuQuotaRanWithUncappedNodes() throws Exception {
    // Runs from before NODE_CPU_QUOTA leave it out; their nodes had no cap.
    String base = BenchCompare.baseline(threeRounds(), "b");
    assertTrue(base.contains("\"node_cpu_quota\": \"none\""), base);
    byte[] baseBytes = base.getBytes(StandardCharsets.UTF_8);
    byte[] none =
        doc(SETUP + ",\"node_cpu_quota\":\"none\"", run(3, 1, result("write", 1000, 1, 1, 1)));
    assertTrue(BenchCompare.compare(baseBytes, none, 5, false).setupDifferences().isEmpty());
    byte[] capped =
        doc(SETUP + ",\"node_cpu_quota\":\"0.5\"", run(3, 1, result("write", 1000, 1, 1, 1)));
    BenchCompare.BadInput e =
        assertThrows(
            BenchCompare.BadInput.class, () -> BenchCompare.compare(baseBytes, capped, 5, false));
    assertTrue(
        e.getMessage().contains("node_cpu_quota none in the baseline, 0.5 now"), e.getMessage());
    // Two capped runs with the same quota compare; a different quota does not.
    String cappedBase = BenchCompare.baseline(capped, "c");
    assertTrue(cappedBase.contains("\"node_cpu_quota\": \"0.5\""), cappedBase);
    byte[] cappedBaseBytes = cappedBase.getBytes(StandardCharsets.UTF_8);
    assertFalse(BenchCompare.compare(cappedBaseBytes, capped, 5, false).regressed());
    byte[] other =
        doc(SETUP + ",\"node_cpu_quota\":\"0.25\"", run(3, 1, result("write", 1000, 1, 1, 1)));
    assertEquals(
        List.of("node_cpu_quota 0.5 in the baseline, 0.25 now"),
        BenchCompare.compare(cappedBaseBytes, other, 5, true).setupDifferences());
  }

  @Test
  void refusesFilesThatAreNotValidMeasurements() {
    byte[] good = threeRounds();
    final class Case {
      final String why;
      final byte[] json;
      final String message;

      Case(String why, byte[] json, String message) {
        this.why = why;
        this.json = json;
        this.message = message;
      }
    }
    List<Case> cases =
        List.of(
            new Case("not JSON", "{".getBytes(StandardCharsets.UTF_8), "not valid JSON"),
            new Case("an array", "[]".getBytes(StandardCharsets.UTF_8), "not a JSON object"),
            new Case(
                "no setup",
                "{\"runs\":[]}".getBytes(StandardCharsets.UTF_8),
                "has no \"cpu_model\""),
            new Case("no runs", ("{" + SETUP + "}").getBytes(StandardCharsets.UTF_8), "neither"),
            new Case("empty runs", doc(SETUP), "has no results"),
            new Case(
                "runs not an array",
                ("{" + SETUP + ",\"runs\":7}").getBytes(StandardCharsets.UTF_8),
                "\"runs\" is not a JSON array"),
            new Case("a run not an object", doc(SETUP, "3"), "a run is not a JSON object"),
            new Case(
                "failed requests",
                doc(SETUP, run(3, 1, result("write", 1000, 1, 1, 1, 2))),
                "3 nodes write had failed requests"),
            new Case(
                "a metric missing",
                doc(
                    SETUP,
                    run(3, 1, result("write", 1000, 1, 1, 1).replace("\"p99_us\"", "\"p98\""))),
                "\"p99_us\" is missing"),
            new Case(
                "no workload name",
                doc(SETUP, run(3, 1, result("write", 1000, 1, 1, 1).replace("\"write\"", "3"))),
                "\"workload\" is missing or not a string"),
            new Case(
                "a baseline without medians",
                ("{" + SETUP + ",\"rounds\":1,\"medians\":[]}").getBytes(StandardCharsets.UTF_8),
                "has no medians"),
            new Case(
                "a baseline with a key twice",
                ("{"
                        + SETUP
                        + ",\"rounds\":1,\"medians\":["
                        + "{\"nodes\":3,\"workload\":\"write\",\"ops_per_s\":1,\"p50_us\":1,\"p99_us\":1,\"p999_us\":1},"
                        + "{\"nodes\":3,\"workload\":\"write\",\"ops_per_s\":1,\"p50_us\":1,\"p99_us\":1,\"p999_us\":1}]}")
                    .getBytes(StandardCharsets.UTF_8),
                "3 nodes write twice"));
    for (Case c : cases) {
      BenchCompare.BadInput e =
          assertThrows(
              BenchCompare.BadInput.class,
              () -> BenchCompare.compare(c.json, good, 5, false),
              c.why);
      assertTrue(e.getMessage().contains(c.message), c.why + ": " + e.getMessage());
      assertThrows(
          BenchCompare.BadInput.class, () -> BenchCompare.compare(good, c.json, 5, false), c.why);
    }
    for (double bad : new double[] {-1, Double.NaN, Double.POSITIVE_INFINITY}) {
      assertThrows(BenchCompare.BadInput.class, () -> BenchCompare.compare(good, good, bad, false));
    }
    assertThrows(
        BenchCompare.BadInput.class,
        () -> BenchCompare.baseline("nope".getBytes(StandardCharsets.UTF_8), "x"));
    assertThrows(
        BenchCompare.BadInput.class,
        () -> BenchCompare.baseline("[]".getBytes(StandardCharsets.UTF_8), "x"));
  }
}
