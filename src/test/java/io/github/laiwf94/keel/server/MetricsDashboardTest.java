package io.github.laiwf94.keel.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.codec.JsonReader;
import io.github.laiwf94.keel.storage.DiskWatermark;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The replication, storage, snapshot and read-path metrics on three real nodes, and the dashboard
 * in examples/dashboards built on them. A follower is stopped while the leader writes and compacts
 * past it, then restarted so it catches up from a snapshot; the metrics must show its lag growing,
 * the snapshot going out and being restored, and the lag returning to zero. Every metric the
 * dashboard queries must be one a node serves, and every replication, storage, snapshot and read
 * metric a node serves must be on the dashboard.
 */
class MetricsDashboardTest {
  static final Path DASHBOARD = Path.of("examples/dashboards/keel.json");

  // One sample line of the text exposition format, with at most one label besides le.
  static final Pattern SAMPLE =
      Pattern.compile(
          "([a-zA-Z_][a-zA-Z0-9_]*)(\\{[a-zA-Z_][a-zA-Z0-9_]*=\"(?:[^\"\\\\\\n]|\\\\.)*\"\\})?"
              + " (-?[0-9.eE+-]+|NaN|[+-]Inf)");
  static final Pattern TYPE =
      Pattern.compile("# TYPE ([a-zA-Z_][a-zA-Z0-9_]*) (counter|gauge|histogram)");
  static final Pattern HELP = Pattern.compile("# HELP ([a-zA-Z_][a-zA-Z0-9_]*) \\S.*");
  static final Pattern METRIC_IN_EXPR = Pattern.compile("keel_[a-z0-9_]+");
  static final List<String> COVERED_PREFIXES =
      List.of("keel_raft_", "keel_replication_", "keel_storage_", "keel_snapshot", "keel_read_");

  @TempDir Path tmp;
  final HttpClient http = HttpClient.newHttpClient();

  /** One node's /metrics: each series with its value, and each family with its type. */
  record Scrape(Map<String, Double> series, Map<String, String> types) {
    double get(String series) {
      Double v = this.series.get(series);
      assertTrue(v != null, series + " missing from " + this.series.keySet());
      return v;
    }

    boolean hasSeriesOf(String family) {
      return series.keySet().stream().anyMatch(s -> s.startsWith(family + "{"));
    }
  }

  static Scrape parse(String body) {
    Map<String, Double> series = new HashMap<>();
    Map<String, String> types = new HashMap<>();
    Set<String> helped = new HashSet<>();
    for (String line : body.split("\n", -1)) {
      if (line.isEmpty()) {
        continue;
      }
      Matcher type = TYPE.matcher(line);
      Matcher help = HELP.matcher(line);
      if (type.matches()) {
        assertEquals(null, types.put(type.group(1), type.group(2)), "TYPE twice: " + line);
        assertTrue(helped.contains(type.group(1)), "TYPE before HELP: " + line);
      } else if (help.matches()) {
        assertTrue(helped.add(help.group(1)), "HELP twice: " + line);
      } else {
        Matcher m = SAMPLE.matcher(line);
        assertTrue(m.matches(), "not a sample line: " + line);
        String family = m.group(1).replaceFirst("_(bucket|sum|count)$", "");
        String declared = types.containsKey(m.group(1)) ? types.get(m.group(1)) : types.get(family);
        assertTrue(declared != null, "sample before its TYPE: " + line);
        String v = m.group(3);
        double value =
            v.equals("+Inf")
                ? Double.POSITIVE_INFINITY
                : v.equals("-Inf") ? Double.NEGATIVE_INFINITY : Double.parseDouble(v);
        String key = m.group(1) + (m.group(2) == null ? "" : m.group(2));
        assertEquals(null, series.put(key, value), "series twice: " + line);
      }
    }
    return new Scrape(series, types);
  }

  Scrape scrape(LocalCluster c, String id) throws Exception {
    HttpResponse<String> r =
        http.send(
            HttpRequest.newBuilder(URI.create(c.url(id) + "/metrics")).build(),
            HttpResponse.BodyHandlers.ofString());
    assertEquals(200, r.statusCode());
    return parse(r.body());
  }

  void put(LocalCluster c, String id, String key, String value) throws Exception {
    HttpResponse<String> r =
        http.send(
            HttpRequest.newBuilder(URI.create(c.url(id) + "/v1/kv/" + key))
                .PUT(HttpRequest.BodyPublishers.ofString(value))
                .build(),
            HttpResponse.BodyHandlers.ofString());
    assertEquals(200, r.statusCode(), r.body());
  }

  void get(LocalCluster c, String id, String key, String consistency) throws Exception {
    HttpResponse<String> r =
        http.send(
            HttpRequest.newBuilder(
                    URI.create(c.url(id) + "/v1/kv/" + key + "?consistency=" + consistency))
                .build(),
            HttpResponse.BodyHandlers.ofString());
    assertEquals(200, r.statusCode(), r.body());
  }

  @Test
  void metricsShowAFollowerFallBehindAndCatchUpFromASnapshot() throws Exception {
    try (LocalCluster c = new LocalCluster(tmp, 3)) {
      // Marks that only a volume with no space at all would pass, so the disk watermark's metrics
      // are served without the test depending on how full the volume is.
      c.diskMarks = DiskWatermark.Marks.of(DiskWatermark.Mark.free(0), DiskWatermark.Mark.free(1));
      c.startAll();
      String leader = c.leaderId();
      List<String> followers = new ArrayList<>(c.servers.keySet());
      followers.remove(leader);
      String reader = followers.get(0);
      String lagging = followers.get(1);
      for (int i = 0; i < 60; i++) {
        put(c, leader, "a" + i, "v" + i);
      }
      for (String consistency : List.of("linearizable", "lease", "stale")) {
        get(c, leader, "a1", consistency);
      }
      // A follower confirms a linearizable read with its leader.
      get(c, reader, "a1", "linearizable");

      c.stop(lagging);
      // Every 50 entries the leader snapshots and compacts, so 400 writes put the lagging node's
      // log far behind the leader's first entry.
      for (int i = 0; i < 400; i++) {
        put(c, leader, "b" + i, "x".repeat(100));
      }
      Scrape behind = scrape(c, leader);
      assertTrue(
          behind.get("keel_replication_follower_lag_entries{follower=\"" + lagging + "\"}") >= 400,
          behind.series().toString());
      assertTrue(behind.get("keel_replication_max_lag_entries") >= 400);
      assertTrue(behind.get("keel_raft_snapshot_index") >= 400);

      KeelServer back = c.start(lagging);
      long commit = c.servers.get(leader).loop().status().commitIndex();
      FailureTest.await(() -> back.loop().status().appliedIndex() >= commit, "catch-up");
      // Heartbeats bring every follower's match index to the leader's last index.
      FailureTest.await(
          () -> {
            try {
              return scrape(c, leader).get("keel_replication_max_lag_entries") == 0;
            } catch (Exception e) {
              throw new IllegalStateException(e);
            }
          },
          "lag back to zero");
      assertEquals(leader, c.leaderId(), "leadership moved during the test");

      Scrape l = scrape(c, leader);
      Scrape r = scrape(c, reader);
      Scrape g = scrape(c, lagging);

      // Replication, on the leader only.
      assertEquals(1, l.get("keel_raft_leader"));
      long last = c.servers.get(leader).loop().status().lastIndex();
      for (String f : followers) {
        assertEquals(0, l.get("keel_replication_follower_lag_entries{follower=\"" + f + "\"}"));
        assertTrue(l.get("keel_replication_follower_match_index{follower=\"" + f + "\"}") <= last);
      }
      assertEquals(0, l.get("keel_replication_followers_snapshotting"));
      assertTrue(l.get("keel_raft_commit_seconds_count") >= 1);
      assertTrue(l.get("keel_raft_commit_seconds_sum") > 0);
      assertTrue(l.get("keel_raft_leader_changes_total") >= 1);
      for (Scrape s : List.of(r, g)) {
        assertFalse(s.hasSeriesOf("keel_replication_follower_lag_entries"));
        assertFalse(s.hasSeriesOf("keel_replication_follower_match_index"));
        assertEquals(0, s.get("keel_replication_max_lag_entries"));
        assertEquals(0, s.get("keel_raft_commit_seconds_count"));
      }

      // Storage.
      for (Scrape s : List.of(l, r, g)) {
        assertTrue(s.get("keel_storage_log_segments") >= 1);
        assertTrue(s.get("keel_storage_log_bytes") > 0);
        // Every node holds the values it applied in its data files.
        assertTrue(s.get("keel_storage_data_files") >= 1);
        assertTrue(s.get("keel_storage_data_live_bytes") > 0);
        assertTrue(s.get("keel_storage_data_file_bytes") >= s.get("keel_storage_data_live_bytes"));
        assertTrue(s.get("keel_storage_fsyncs_total") > 0);
        assertTrue(s.get("keel_storage_sync_seconds_count") > 0);
        assertTrue(s.get("keel_storage_disk_free_bytes") > 0);
        assertTrue(s.get("keel_storage_disk_free_bytes") <= s.get("keel_storage_disk_total_bytes"));
        assertTrue(s.get("keel_snapshot_bytes") > 0);
        assertTrue(s.get("keel_raft_apply_lag_entries") >= 0);
      }
      assertTrue(l.get("keel_storage_appended_entries_total") >= 460);
      assertTrue(l.get("keel_storage_appended_bytes_total") >= 400 * 100);

      // Snapshots: taken by the leader, sent to the lagging node in chunks, restored there.
      assertTrue(l.get("keel_snapshots_taken_total") >= 8);
      assertEquals(l.get("keel_snapshots_taken_total"), l.get("keel_snapshot_take_seconds_count"));
      assertTrue(l.get("keel_storage_snapshot_save_seconds_count") >= 8);
      assertTrue(l.get("keel_storage_segments_compacted_total") >= 0);
      assertTrue(l.get("keel_snapshot_chunks_sent_total") >= 1);
      assertTrue(l.get("keel_snapshot_bytes_sent_total") > 0);
      assertEquals(0, l.get("keel_snapshots_restored_total"));
      assertTrue(g.get("keel_snapshots_restored_total") >= 1);
      assertEquals(
          g.get("keel_snapshots_restored_total"), g.get("keel_snapshot_restore_seconds_count"));
      assertTrue(g.get("keel_snapshot_chunks_received_total") >= 1);
      assertTrue(g.get("keel_snapshot_bytes_received_total") > 0);
      assertEquals(0, r.get("keel_snapshots_restored_total"));

      // Reads: by consistency where they were asked, and the follower's batch confirmed by the
      // leader.
      assertEquals(1, l.get("keel_read_requests_total{consistency=\"linearizable\"}"));
      assertEquals(1, l.get("keel_read_requests_total{consistency=\"lease\"}"));
      // The TTL sweeper reads at stale consistency on the leader too.
      assertTrue(l.get("keel_read_requests_total{consistency=\"stale\"}") >= 1);
      assertEquals(1, r.get("keel_read_requests_total{consistency=\"linearizable\"}"));
      assertTrue(r.get("keel_read_index_forwarded_total") >= 1);
      assertTrue(l.get("keel_read_index_answered_total") >= 1);
      assertEquals(2, l.get("keel_read_seconds_count"));

      checkDashboard(List.of(l, r, g));
    }
  }

  /**
   * Every metric the dashboard queries is served by a node, with the right suffix for its type, and
   * every replication, storage, snapshot and read metric served is on the dashboard.
   */
  static void checkDashboard(List<Scrape> scrapes) throws Exception {
    Map<String, String> types = new HashMap<>();
    scrapes.forEach(s -> types.putAll(s.types()));
    Object doc = JsonReader.parse(Files.readAllBytes(DASHBOARD), 64, 100_000);
    List<String> exprs = new ArrayList<>();
    Set<Object> ids = new HashSet<>();
    for (Object p : list(map(doc).get("panels"))) {
      Map<String, Object> panel = map(p);
      assertTrue(ids.add(panel.get("id")), "duplicate panel id " + panel.get("id"));
      Map<String, Object> pos = map(panel.get("gridPos"));
      long x = ((Number) pos.get("x")).longValue();
      long w = ((Number) pos.get("w")).longValue();
      assertTrue(x >= 0 && w > 0 && x + w <= 24, "panel off the grid: " + panel.get("title"));
      if (panel.get("type").equals("row")) {
        continue;
      }
      assertEquals("${datasource}", map(panel.get("datasource")).get("uid"));
      List<Object> targets = list(panel.get("targets"));
      assertFalse(targets.isEmpty(), "panel without a query: " + panel.get("title"));
      for (Object t : targets) {
        exprs.add((String) map(t).get("expr"));
      }
    }
    Set<String> used = new TreeSet<>();
    for (String expr : exprs) {
      Matcher m = METRIC_IN_EXPR.matcher(expr);
      while (m.find()) {
        String name = m.group();
        if (name.endsWith("_bucket")) {
          String family = name.substring(0, name.length() - "_bucket".length());
          assertEquals("histogram", types.get(family), "not a histogram: " + name);
          used.add(family);
        } else {
          assertTrue(types.containsKey(name), "the dashboard queries " + name + ", not served");
          assertFalse(types.get(name).equals("histogram"), "use the buckets of " + name);
          used.add(name);
        }
      }
    }
    Set<String> missing = new TreeSet<>();
    for (String name : types.keySet()) {
      if (COVERED_PREFIXES.stream().anyMatch(name::startsWith) && !used.contains(name)) {
        missing.add(name);
      }
    }
    assertTrue(missing.isEmpty(), "not on the dashboard: " + missing);
  }

  @SuppressWarnings("unchecked")
  static Map<String, Object> map(Object o) {
    return (Map<String, Object>) o;
  }

  @SuppressWarnings("unchecked")
  static List<Object> list(Object o) {
    return (List<Object>) o;
  }

  @Test
  void theDashboardIsValidJson() throws Exception {
    Object doc = JsonReader.parse(Files.readAllBytes(DASHBOARD), 64, 100_000);
    assertEquals("keel", map(doc).get("title"));
    assertTrue(
        new String(Files.readAllBytes(DASHBOARD), StandardCharsets.UTF_8).endsWith("}\n"),
        "the file ends with a newline");
  }
}
