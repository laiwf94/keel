package io.github.laiwf94.keel.bench;

import io.github.laiwf94.keel.codec.CodecException;
import io.github.laiwf94.keel.codec.JsonReader;
import io.github.laiwf94.keel.obs.Json;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

/**
 * Baselines for the Linux benchmark, and the comparison of a new run against one.
 *
 * <p>A run is the JSON file {@code bench/linux/run.sh} writes: the machine and settings, then one
 * entry per cluster size and round with the results of each workload. A baseline keeps the same
 * machine and settings and, for each cluster size and workload, the median over the rounds of ops/s
 * and of p50, p99 and p999 latency, each metric taken separately.
 *
 * <p>A comparison takes the medians of the new run the same way and flags each metric that is worse
 * than the baseline by more than the threshold: fewer ops/s, or a higher latency. It refuses to
 * compare runs whose machine or settings differ, unless asked to, because a change of machine or
 * client count moves every number by more than any threshold.
 */
public final class BenchCompare {
  /** The settings that must match for two runs to be comparable. */
  static final List<String> SETUP =
      List.of(
          "cpu_model",
          "cpus",
          "heap",
          "clients",
          "value_size",
          "keys",
          "warmup",
          "duration",
          "target",
          "node_cpu_quota");

  /**
   * Settings that files from before they existed leave out, with the value those files ran with.
   * Runs from before {@code TARGET} all sent every client to the first node, and runs from before
   * {@code NODE_CPU_QUOTA} put no cap on a node's CPU time.
   */
  static final Map<String, Object> DEFAULTS = Map.of("target", "first", "node_cpu_quota", "none");

  /** The metrics compared, in report order. Only ops/s is better when higher. */
  static final List<String> METRICS = List.of("ops_per_s", "p50_us", "p99_us", "p999_us");

  /** A file that is not a benchmark run or baseline, or runs that cannot be compared. */
  public static final class BadInput extends Exception {
    private static final long serialVersionUID = 1L;

    BadInput(String message) {
      super(message);
    }
  }

  /** One cluster size and workload. */
  record Key(long nodes, String workload) implements Comparable<Key> {
    @Override
    public int compareTo(Key o) {
      int c = Long.compare(nodes, o.nodes);
      return c != 0 ? c : workload.compareTo(o.workload);
    }

    @Override
    public String toString() {
      return nodes + " nodes " + workload;
    }
  }

  /** A benchmark summarized to one value per metric for each cluster size and workload. */
  record Summary(Map<String, Object> setup, long rounds, Map<Key, Map<String, Long>> medians) {}

  /** One metric of one cluster size and workload, in both runs. */
  public record Line(
      long nodes, String workload, String metric, long baseline, long current, boolean regression) {
    /** The change from the baseline in percent; positive means the number went up. */
    public double changePercent() {
      return baseline == 0 ? 0 : (current - baseline) * 100.0 / baseline;
    }
  }

  /** The outcome of a comparison. */
  public record Report(
      List<Line> lines, List<String> notMeasured, List<String> setupDifferences, double threshold) {
    public boolean regressed() {
      return lines.stream().anyMatch(Line::regression);
    }

    /** A table of every metric compared, then a verdict line. */
    public String text() {
      StringBuilder sb = new StringBuilder();
      for (String d : setupDifferences) {
        sb.append("setup differs: ").append(d).append('\n');
      }
      sb.append(
          String.format(
              Locale.ROOT,
              "%-5s %-18s %-10s %10s %10s %8s%n",
              "nodes",
              "workload",
              "metric",
              "baseline",
              "current",
              "change"));
      long regressions = 0;
      for (Line l : lines) {
        String metric = l.metric().equals("ops_per_s") ? "ops/s" : l.metric().replace("_us", " us");
        sb.append(
            String.format(
                Locale.ROOT,
                "%-5d %-18s %-10s %10d %10d %+7.1f%%%s%n",
                l.nodes(),
                l.workload(),
                metric,
                l.baseline(),
                l.current(),
                l.changePercent(),
                l.regression() ? "  REGRESSION" : ""));
        if (l.regression()) {
          regressions++;
        }
      }
      for (String m : notMeasured) {
        sb.append("not measured in this run: ").append(m).append('\n');
      }
      sb.append(
          regressions == 0
              ? String.format(Locale.ROOT, "no regression larger than %.1f%%%n", threshold)
              : String.format(
                  Locale.ROOT,
                  "%d of %d numbers regressed by more than %.1f%%%n",
                  regressions,
                  lines.size(),
                  threshold));
      return sb.toString();
    }
  }

  private BenchCompare() {}

  /**
   * Summarizes a run or a baseline. A run with a failed request is refused: its numbers are not a
   * valid measurement.
   */
  static Summary read(byte[] json) throws BadInput {
    Object parsed;
    try {
      parsed = JsonReader.parse(json, 16, 1_000_000);
    } catch (CodecException e) {
      throw new BadInput("not valid JSON: " + e.getMessage());
    }
    Map<String, Object> doc = object(parsed, "the file");
    Map<String, Object> setup = new LinkedHashMap<>();
    for (String s : SETUP) {
      Object v = doc.containsKey(s) ? doc.get(s) : DEFAULTS.get(s);
      if (v == null) {
        throw new BadInput("the file has no \"" + s + "\"");
      }
      setup.put(s, v);
    }
    if (doc.containsKey("medians")) {
      return readBaseline(doc, setup);
    }
    if (!doc.containsKey("runs")) {
      throw new BadInput("the file is neither a run of bench/linux/run.sh nor a baseline");
    }
    Map<Key, List<Map<String, Long>>> rounds = new TreeMap<>();
    long maxRound = 0;
    for (Object r : list(doc.get("runs"), "runs")) {
      Map<String, Object> run = object(r, "a run");
      long nodes = number(run, "nodes");
      maxRound = Math.max(maxRound, number(run, "round"));
      for (Object w : list(run.get("results"), "results")) {
        Map<String, Object> result = object(w, "a result");
        String workload = text(result, "workload");
        if (number(result, "errors") != 0) {
          throw new BadInput(
              nodes + " nodes " + workload + " had failed requests; it is not a valid measurement");
        }
        Map<String, Long> values = new LinkedHashMap<>();
        for (String m : METRICS) {
          values.put(m, number(result, m));
        }
        rounds.computeIfAbsent(new Key(nodes, workload), k -> new ArrayList<>()).add(values);
      }
    }
    if (rounds.isEmpty()) {
      throw new BadInput("the run has no results");
    }
    Map<Key, Map<String, Long>> medians = new TreeMap<>();
    rounds.forEach(
        (k, rs) -> {
          Map<String, Long> m = new LinkedHashMap<>();
          for (String metric : METRICS) {
            m.put(metric, median(rs.stream().mapToLong(r -> r.get(metric)).toArray()));
          }
          medians.put(k, m);
        });
    return new Summary(setup, maxRound, medians);
  }

  private static Summary readBaseline(Map<String, Object> doc, Map<String, Object> setup)
      throws BadInput {
    Map<Key, Map<String, Long>> medians = new TreeMap<>();
    for (Object o : list(doc.get("medians"), "medians")) {
      Map<String, Object> e = object(o, "a median");
      Map<String, Long> values = new LinkedHashMap<>();
      for (String m : METRICS) {
        values.put(m, number(e, m));
      }
      Key k = new Key(number(e, "nodes"), text(e, "workload"));
      if (medians.put(k, values) != null) {
        throw new BadInput("the baseline has " + k + " twice");
      }
    }
    if (medians.isEmpty()) {
      throw new BadInput("the baseline has no medians");
    }
    return new Summary(setup, number(doc, "rounds"), medians);
  }

  /** The median of the values; with an even count, the mean of the middle two, rounded. */
  static long median(long[] values) {
    long[] v = values.clone();
    Arrays.sort(v);
    int n = v.length;
    return n % 2 == 1 ? v[n / 2] : Math.round((v[n / 2 - 1] + v[n / 2]) / 2.0);
  }

  /**
   * A baseline made from a run: its machine and settings, and the medians over its rounds. The
   * {@code note} says where the numbers come from, for a reader of the file.
   */
  public static String baseline(byte[] runJson, String note) throws BadInput {
    Object parsed;
    try {
      parsed = JsonReader.parse(runJson, 16, 1_000_000);
    } catch (CodecException e) {
      throw new BadInput("not valid JSON: " + e.getMessage());
    }
    Map<String, Object> doc = object(parsed, "the file");
    if (doc.containsKey("medians")) {
      throw new BadInput("the file is already a baseline");
    }
    Summary s = read(runJson);
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("note", note);
    for (String f : List.of("date", "commit", "kernel", "java")) {
      if (doc.get(f) instanceof String v) {
        out.put(f, v);
      }
    }
    out.putAll(s.setup());
    out.put("rounds", s.rounds());
    List<Object> medians = new ArrayList<>();
    s.medians()
        .forEach(
            (k, m) -> {
              Map<String, Object> e = new LinkedHashMap<>();
              e.put("nodes", k.nodes());
              e.put("workload", k.workload());
              e.putAll(m);
              medians.add(e);
            });
    out.put("medians", medians);
    // One median per line, so a change to the baseline reads well in a diff.
    StringBuilder sb = new StringBuilder("{\n");
    int i = 0;
    for (Map.Entry<String, Object> e : out.entrySet()) {
      sb.append("  ");
      Json.string(sb, e.getKey());
      sb.append(": ");
      if (e.getValue() instanceof List<?> l) {
        sb.append("[\n");
        for (int j = 0; j < l.size(); j++) {
          sb.append("    ");
          Json.value(sb, l.get(j));
          sb.append(j + 1 < l.size() ? ",\n" : "\n");
        }
        sb.append("  ]");
      } else {
        Json.value(sb, e.getValue());
      }
      sb.append(++i < out.size() ? ",\n" : "\n");
    }
    return sb.append("}\n").toString();
  }

  /**
   * Compares a run, or another baseline, against a baseline. Every cluster size and workload in
   * both is compared; those only in the baseline are listed as not measured.
   *
   * @param threshold the largest change in percent that is not a regression
   * @param ignoreSetup compare even if the machine or settings differ; the differences are listed
   * @throws BadInput if the files are not valid, have nothing in common, or differ in setup
   */
  public static Report compare(
      byte[] baselineJson, byte[] currentJson, double threshold, boolean ignoreSetup)
      throws BadInput {
    if (!(threshold >= 0) || Double.isInfinite(threshold)) {
      throw new BadInput("the threshold must be a percentage of 0 or more");
    }
    Summary base = read(baselineJson);
    Summary cur = read(currentJson);
    List<String> differences = new ArrayList<>();
    for (String s : SETUP) {
      Object b = base.setup().get(s);
      Object c = cur.setup().get(s);
      if (!b.equals(c)) {
        differences.add(s + " " + b + " in the baseline, " + c + " now");
      }
    }
    if (!differences.isEmpty() && !ignoreSetup) {
      throw new BadInput(
          "the runs are not comparable: "
              + String.join("; ", differences)
              + " (run with the baseline's settings on its machine, or ignore the setup)");
    }
    List<Line> lines = new ArrayList<>();
    List<String> notMeasured = new ArrayList<>();
    for (Map.Entry<Key, Map<String, Long>> e : base.medians().entrySet()) {
      Map<String, Long> now = cur.medians().get(e.getKey());
      if (now == null) {
        notMeasured.add(e.getKey().toString());
        continue;
      }
      for (String m : METRICS) {
        long b = e.getValue().get(m);
        long c = now.get(m);
        boolean higherIsBetter = m.equals("ops_per_s");
        double worse = higherIsBetter ? b - c : c - b;
        boolean regression = worse > b * threshold / 100.0;
        lines.add(new Line(e.getKey().nodes(), e.getKey().workload(), m, b, c, regression));
      }
    }
    if (lines.isEmpty()) {
      throw new BadInput("the run measured none of the baseline's cluster sizes and workloads");
    }
    return new Report(lines, notMeasured, differences, threshold);
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> object(Object o, String what) throws BadInput {
    if (o instanceof Map<?, ?> m) {
      return (Map<String, Object>) m;
    }
    throw new BadInput(what + " is not a JSON object");
  }

  private static List<?> list(Object o, String field) throws BadInput {
    if (o instanceof List<?> l) {
      return l;
    }
    throw new BadInput("\"" + field + "\" is not a JSON array");
  }

  private static long number(Map<String, Object> m, String field) throws BadInput {
    if (m.get(field) instanceof Long v) {
      return v;
    }
    throw new BadInput("\"" + field + "\" is missing or not an integer");
  }

  private static String text(Map<String, Object> m, String field) throws BadInput {
    if (m.get(field) instanceof String v) {
      return v;
    }
    throw new BadInput("\"" + field + "\" is missing or not a string");
  }
}
