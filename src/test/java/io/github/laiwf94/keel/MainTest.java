package io.github.laiwf94.keel;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.client.KeelClient;
import io.github.laiwf94.keel.net.TestPki;
import io.github.laiwf94.keel.net.Tls;
import io.github.laiwf94.keel.raft.Configuration;
import io.github.laiwf94.keel.raft.Entry;
import io.github.laiwf94.keel.raft.EntryType;
import io.github.laiwf94.keel.raft.Feature;
import io.github.laiwf94.keel.raft.Member;
import io.github.laiwf94.keel.raft.RaftNode;
import io.github.laiwf94.keel.raft.SnapshotMeta;
import io.github.laiwf94.keel.server.ClusterAccess;
import io.github.laiwf94.keel.server.KeelServer;
import io.github.laiwf94.keel.server.NodeLoop;
import io.github.laiwf94.keel.server.RateLimiter;
import io.github.laiwf94.keel.server.RestoreTest;
import io.github.laiwf94.keel.storage.Backup;
import io.github.laiwf94.keel.storage.DiskWatermark;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class MainTest {
  @TempDir Path tmp;
  final ByteArrayOutputStream out = new ByteArrayOutputStream();
  final ByteArrayOutputStream err = new ByteArrayOutputStream();

  int run(Map<String, String> env, String... args) {
    out.reset();
    err.reset();
    return Main.run(
        args,
        env,
        new PrintStream(out, true, StandardCharsets.UTF_8),
        new PrintStream(err, true, StandardCharsets.UTF_8));
  }

  String out() {
    return out.toString(StandardCharsets.UTF_8);
  }

  String err() {
    return err.toString(StandardCharsets.UTF_8);
  }

  @Test
  void clientCommandsAgainstALiveCluster() throws Exception {
    try (ClusterAccess c = new ClusterAccess(tmp.resolve("c"), 3).tokens(null, "adm").startAll()) {
      c.leaderId();
      Map<String, String> env = Map.of("KEEL_ENDPOINTS", c.endpoints());
      assertEquals(0, run(env, "put", "greeting", "hello"));
      assertTrue(out().startsWith("version "), out());
      assertEquals(0, run(env, "get", "greeting", "--consistency", "lease"));
      assertEquals("hello\n", out());
      assertEquals(0, run(env, "delete", "greeting"));
      assertEquals(1, run(env, "get", "greeting"));
      assertEquals("not found\n", err());
      assertEquals(0, run(env, "status"));
      assertTrue(out().contains("\"members\""));
      assertEquals(
          0,
          run(env, "members", "add", "n9", "127.0.0.1:1", "127.0.0.1:2", "--admin-token", "adm"));
      assertEquals(0, run(env, "members", "remove", "n9", "--admin-token", "adm"));
      assertEquals(1, run(env, "members", "remove", "n9", "--admin-token", "wrong"));
      assertTrue(err().contains("invalid token"), err());
      assertEquals(2, run(env, "members", "rename"));
      assertEquals(2, run(env, "members", "list", "n1"));
      assertEquals(2, run(env, "put", "only-key"));

      Path log = tmp.resolve("acked.log");
      Path benchJson = tmp.resolve("bench.json");
      assertEquals(
          0, run(env, "load", "--duration", "2s", "--clients", "3", "--out", log.toString()));
      assertTrue(out().contains("load done: acked="), out());
      long acked = Files.readAllLines(log).size();
      assertTrue(acked > 10, "only " + acked + " writes");
      assertEquals(0, run(env, "verify", "--in", log.toString()));
      assertTrue(out().contains("lost=0"), out());

      // A stop file ends a long load early, and every write it acknowledged reads back.
      Path stop = tmp.resolve("stop");
      Path stopped = tmp.resolve("stopped.log");
      Thread stopper =
          Thread.ofVirtual()
              .start(
                  () -> {
                    try {
                      Thread.sleep(1_500);
                      Files.writeString(stop, "");
                    } catch (IOException | InterruptedException e) {
                      throw new IllegalStateException(e);
                    }
                  });
      long began = System.nanoTime();
      assertEquals(
          0,
          run(
              env,
              "load",
              "--duration",
              "60s",
              "--clients",
              "2",
              "--prefix",
              "stopped",
              "--stop-file",
              stop.toString(),
              "--out",
              stopped.toString()));
      stopper.join();
      Duration took = Duration.ofNanos(System.nanoTime() - began);
      assertTrue(took.compareTo(Duration.ofSeconds(20)) < 0, "the stop file was ignored: " + took);
      assertTrue(out().contains("load done: acked="), out());
      assertFalse(Files.readAllLines(stopped).isEmpty(), "nothing was written before the stop");
      assertEquals(0, run(env, "verify", "--in", stopped.toString()));
      assertTrue(out().contains("lost=0"), out());
      Files.writeString(log, "never-written\t1\tx\n", java.nio.file.StandardOpenOption.APPEND);
      assertEquals(1, run(env, "verify", "--in", log.toString()));
      assertTrue(out().contains("LOST never-written"), out());
      assertEquals(
          0,
          run(
              env,
              "bench",
              "--clients",
              "2",
              "--keys",
              "10",
              "--warmup",
              "100ms",
              "--duration",
              "300ms",
              "--workloads",
              "write,read-lease",
              "--json",
              benchJson.toString()));
      assertTrue(out().contains("read-lease"), out());
      assertTrue(out().contains("p999 ms"), out());
      Object parsed =
          io.github.laiwf94.keel.codec.JsonReader.parse(Files.readAllBytes(benchJson), 4, 1000);
      List<?> runs = assertInstanceOf(List.class, parsed);
      assertEquals(2, runs.size());
      Map<?, ?> lease = assertInstanceOf(Map.class, runs.get(1));
      assertEquals("read-lease", lease.get("workload"));
      assertEquals(2L, ((Number) lease.get("clients")).longValue());
      assertEquals(0L, ((Number) lease.get("errors")).longValue());
      assertTrue(((Number) lease.get("ops")).longValue() > 0, lease.toString());
      long p50 = (Long) lease.get("p50_us");
      long p99 = (Long) lease.get("p99_us");
      long p999 = (Long) lease.get("p999_us");
      assertTrue(0 < p50 && p50 <= p99 && p99 <= p999, lease.toString());
      assertTrue(p999 <= (Long) lease.get("max_us"), lease.toString());
      assertEquals(300L, lease.get("window_ms"));
      assertEquals(2, run(env, "bench", "--workloads", "everything"));
      assertEquals(2, run(env, "bench", "--clients", "0"));
      Files.writeString(log, "malformed\n", java.nio.file.StandardOpenOption.APPEND);
      assertEquals(2, run(env, "verify", "--in", log.toString()));
    }
  }

  @Test
  void benchBaselineAndCompareCommands() throws Exception {
    String setup =
        "\"cpu_model\":\"Test CPU\",\"cpus\":4,\"heap\":\"512m\",\"clients\":16,"
            + "\"value_size\":100,\"keys\":1000,\"warmup\":\"3s\",\"duration\":\"15s\"";
    String result =
        "{\"workload\":\"write\",\"errors\":0,\"ops_per_s\":%d,\"p50_us\":2000,"
            + "\"p99_us\":9000,\"p999_us\":20000}";
    Path before = tmp.resolve("before.json");
    Path after = tmp.resolve("after.json");
    Path other = tmp.resolve("other.json");
    Path baseline = tmp.resolve("baseline.json");
    Files.writeString(
        before,
        "{"
            + setup
            + ",\"runs\":[{\"nodes\":3,\"round\":1,\"results\":["
            + result.formatted(1000)
            + "]}]}");
    Files.writeString(
        after,
        "{"
            + setup
            + ",\"runs\":[{\"nodes\":3,\"round\":1,\"results\":["
            + result.formatted(900)
            + "]}]}");
    Files.writeString(other, Files.readString(after).replace("\"clients\":16", "\"clients\":4"));
    Map<String, String> env = Map.of();

    assertEquals(0, run(env, "bench-baseline", before.toString()));
    assertTrue(out().contains("\"note\": \"Medians over the rounds of before.json"), out());
    assertEquals(
        0,
        run(env, "bench-baseline", before.toString(), "--out", baseline.toString(), "--note", "n"));
    assertTrue(Files.readString(baseline).contains("\"note\": \"n\""));
    assertEquals(0, run(env, "bench-compare", baseline.toString(), before.toString()));
    assertTrue(out().endsWith("no regression larger than 5.0%\n"), out());
    assertEquals(1, run(env, "bench-compare", baseline.toString(), after.toString()));
    assertTrue(out().contains("-10.0%  REGRESSION"), out());
    assertEquals(
        0, run(env, "bench-compare", baseline.toString(), after.toString(), "--threshold", "10"));
    assertEquals(2, run(env, "bench-compare", baseline.toString(), other.toString()));
    assertTrue(err().contains("clients 16 in the baseline, 4 now"), err());
    assertEquals(
        1, run(env, "bench-compare", baseline.toString(), other.toString(), "--ignore-setup"));
    assertTrue(out().startsWith("setup differs: clients"), out());

    assertEquals(1, run(env, "bench-baseline", baseline.toString()));
    assertTrue(err().contains("already a baseline"), err());
    assertEquals(1, run(env, "bench-baseline", tmp.resolve("missing.json").toString()));
    assertEquals(2, run(env, "bench-baseline"));
    assertEquals(2, run(env, "bench-compare", baseline.toString()));
    assertEquals(
        2, run(env, "bench-compare", baseline.toString(), before.toString(), "--threshold", "x"));
  }

  @Test
  void scanTxnWatchAndTtlCommands() throws Exception {
    try (ClusterAccess c = new ClusterAccess(tmp.resolve("c"), 3).startAll()) {
      c.leaderId();
      Map<String, String> env = Map.of("KEEL_ENDPOINTS", c.endpoints());
      assertEquals(0, run(env, "put", "app/port", "8080"));
      long port = Long.parseLong(out().trim().substring("version ".length()));
      assertEquals(0, run(env, "put", "app/name", "keel"));
      assertEquals(0, run(env, "put", "zone", "eu"));
      assertEquals(0, run(env, "scan", "--prefix", "app/"));
      assertEquals("app/name\tkeel\napp/port\t8080\n", out());
      assertEquals(0, run(env, "scan", "--keys-only", "--limit", "2"));
      assertEquals("app/name\napp/port\n", out());
      assertEquals(0, run(env, "scan", "--start", "app/p", "--end", "zzz", "--keys-only"));
      assertEquals("app/port\nzone\n", out());
      assertEquals(0, run(env, "scan", "--prefix", "none/"));
      assertEquals("", out());

      assertEquals(
          0,
          run(
              env,
              "txn",
              "if",
              "app/port",
              "version",
              "=",
              Long.toString(port),
              "if",
              "app/name",
              "value",
              "!=",
              "other",
              "put",
              "app/port",
              "8081",
              "put-ttl",
              "app/build",
              "12",
              "1h",
              "delete",
              "zone"));
      long txn = Long.parseLong(out().trim().substring("version ".length()));
      assertEquals(0, run(env, "scan", "--keys-only"));
      assertEquals("app/build\napp/name\napp/port\n", out());
      assertEquals(
          1, run(env, "txn", "if", "app/port", "version", "lt", "1", "put", "app/port", "1"));
      assertEquals("condition 0 on app/port failed; nothing was written\n", err());
      assertEquals(0, run(env, "get", "app/port"));
      assertEquals("8081\n", out());

      assertEquals(0, run(env, "put", "lock", "me", "--ttl", "300ms"));
      long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
      while (run(env, "get", "lock") == 0) {
        assertTrue(System.nanoTime() < deadline, "the key expires");
        Thread.sleep(50);
      }

      // From the first write: the watch prints the history and stops after --count events.
      assertEquals(0, run(env, "watch", "--prefix", "app/", "--from", "1", "--count", "4"));
      assertEquals(
          List.of(
              port + " put app/port 8080",
              (port + 1) + " put app/name keel",
              txn + " put app/port 8081",
              txn + " put app/build 12"),
          List.of(out().split("\n")));
      assertEquals(0, run(env, "watch", "app/port", "--from", "1", "--count", "2"));
      assertEquals(port + " put app/port 8080\n" + txn + " put app/port 8081\n", out());
      assertEquals(0, run(env, "watch", "zone", "--from", "1", "--count", "2"));
      assertTrue(out().endsWith(txn + " delete zone\n"), out());
    }
  }

  @Test
  void scanTxnAndWatchUsageErrors() {
    Map<String, String> env = Map.of("KEEL_ENDPOINTS", "http://127.0.0.1:1");
    for (String[] bad :
        new String[][] {
          {"put", "k", "v", "--ttl", "0ms"},
          {"put", "k", "v", "--ttl", "soon"},
          {"scan", "app/"},
          {"scan", "--limit", "0"},
          {"scan", "--limit", "x"},
          {"txn"},
          {"txn", "if", "k", "version", "="},
          {"txn", "if", "k", "version", "~", "1"},
          {"txn", "if", "k", "version", "=", "one"},
          {"txn", "if", "k", "size", "=", "1"},
          {"txn", "if", "k", "version", "=", "-1"},
          {"txn", "put", "k"},
          {"txn", "put-ttl", "k", "v", "0s"},
          {"txn", "delete"},
          {"txn", "delete", ""},
          {"txn", "rename", "a", "b"},
          {"watch"},
          {"watch", "a", "b"},
          {"watch", "a", "--prefix", "p"},
          {"watch", ""},
          {"watch", "a", "--from", "0"},
          {"watch", "a", "--from", "x"},
          {"watch", "a", "--count", "0"},
        }) {
      assertEquals(2, run(env, bad), String.join(" ", bad));
    }
    assertEquals(1, run(env, "scan", "--retry-for", "100ms"));
    assertTrue(err().contains("gave up"), err());
    assertEquals(1, run(env, "watch", "--prefix", "", "--retry-for", "100ms"));
    assertTrue(err().contains("watch gave up"), err());
  }

  @Test
  void usageErrors() {
    Map<String, String> env = Map.of();
    assertEquals(2, run(env));
    assertTrue(err().contains("usage: keel"));
    assertEquals(2, run(env, "frobnicate"));
    assertEquals(2, run(env, "get", "k", "--endpoints"));
    assertEquals(2, run(env, "get", "k", "--endpoints", "not a url"));
    assertEquals(2, run(env, "get", "k", "--endpoints", "relative/path"));
    assertEquals(2, run(env, "get", "k", "--timeout", "soon"));
    assertEquals(2, run(env, "load", "--clients", "many"));
    assertEquals(2, run(env, "server"));
    assertEquals(1, run(env, "verify", "--in", tmp.resolve("missing").toString()));
  }

  @Test
  void durationsAndMembers() throws Exception {
    assertEquals(Duration.ofMillis(250), Main.parseDuration("250ms", "x"));
    assertEquals(Duration.ofSeconds(3), Main.parseDuration("3s", "x"));
    assertEquals(Duration.ofMinutes(2), Main.parseDuration("2m", "x"));
    assertEquals(Duration.ofHours(1), Main.parseDuration("1h", "x"));
    assertThrows(Main.UsageException.class, () -> Main.parseDuration("3d", "x"));
    assertThrows(Main.UsageException.class, () -> Main.parseDuration("", "x"));
    assertEquals(List.of("a", "b"), Main.parseMembers("a@h:1@h:2, b@h:3@h:4").voterIds());
    assertThrows(Main.UsageException.class, () -> Main.parseMembers("a@h:1"));
    assertThrows(Main.UsageException.class, () -> Main.parseMembers("bad id@h:1@h:2"));
    assertThrows(Main.UsageException.class, () -> Main.parseMembers("a@h:1@h:2,a@h:3@h:4"));
    assertThrows(Main.UsageException.class, () -> Main.bind("nonsense", "x"));
  }

  private static KeelServer.Config server(String... flags) throws Exception {
    String[] argv = new String[flags.length + 1];
    argv[0] = "server";
    System.arraycopy(flags, 0, argv, 1, flags.length);
    return Main.serverConfig(
        new Main.Args(argv, 1, Map.of("KEEL_ID", "n1", "KEEL_SECRET", "sixteen bytes at least")));
  }

  /** Flags for a node that bootstraps on fixed loopback ports, with {@code extra} after them. */
  private static String[] boot(String... extra) {
    List<String> flags = new ArrayList<>(List.of(extra));
    flags.addAll(
        List.of("--bootstrap", "--peer-bind", "127.0.0.1:7000", "--http-bind", "127.0.0.1:8080"));
    return flags.toArray(String[]::new);
  }

  @Test
  void rateLimitFlags() throws Exception {
    assertEquals(RateLimiter.Limits.NONE, server(boot()).rateLimits());
    assertEquals(
        new RateLimiter.Limits(
            Optional.of(new RateLimiter.Rate(200, 200)), Optional.of(new RateLimiter.Rate(2.5, 7))),
        server(boot("--client-rate", "200", "--token-rate", "2.5", "--token-burst", "7"))
            .rateLimits());
    assertEquals(
        new RateLimiter.Limits(Optional.of(new RateLimiter.Rate(0.5, 1)), Optional.empty()),
        Main.serverConfig(
                new Main.Args(
                    boot("server"),
                    1,
                    Map.of(
                        "KEEL_ID", "n1",
                        "KEEL_SECRET", "sixteen bytes at least",
                        "KEEL_CLIENT_RATE", "0.5")))
            .rateLimits());
    for (String[] bad :
        new String[][] {
          {"--client-burst", "5"},
          {"--client-rate", "fast"},
          {"--client-rate", "0"},
          {"--client-rate", "NaN"},
          {"--token-rate", "10", "--token-burst", "0"},
          {"--token-rate", "10", "--token-burst", "many"},
        }) {
      Main.UsageException e = assertThrows(Main.UsageException.class, () -> server(boot(bad)));
      assertTrue(
          e.getMessage().contains("-rate") || e.getMessage().contains("-burst"), e.getMessage());
    }
  }

  @Test
  void diskMarkFlags() throws Exception {
    assertEquals(DiskWatermark.Marks.DEFAULTS, server(boot()).diskMarks());
    assertEquals(DiskWatermark.Marks.OFF, server(boot("--disk-high-mark", "off")).diskMarks());
    assertEquals(
        DiskWatermark.Marks.of(DiskWatermark.Mark.used(98), DiskWatermark.Mark.used(90)),
        server(boot("--disk-high-mark", "98%")).diskMarks());
    assertEquals(
        DiskWatermark.Marks.of(
            DiskWatermark.Mark.free(1L << 30), DiskWatermark.Mark.free(2L << 30)),
        server(boot("--disk-high-mark", "1g", "--disk-low-mark", "2GiB")).diskMarks());
    for (String[] bad :
        new String[][] {
          {"--disk-high-mark", "2g"},
          {"--disk-high-mark", "80%"},
          {"--disk-high-mark", "nearly full"},
          {"--disk-high-mark", "0%"},
          {"--disk-high-mark", "off", "--disk-low-mark", "90%"},
          {"--disk-high-mark", "2g", "--disk-low-mark", "1g"},
        }) {
      Main.UsageException e = assertThrows(Main.UsageException.class, () -> server(boot(bad)));
      assertTrue(e.getMessage().contains("disk"), e.getMessage());
    }
  }

  @Test
  void bootstrapAndJoinNeedNoMemberList() throws Exception {
    KeelServer.Config b =
        server("--bootstrap", "--peer-bind", "10.1.1.1:7000", "--advertise-client", "n1:8080");
    assertEquals(
        List.of(new io.github.laiwf94.keel.raft.Member("n1", "10.1.1.1:7000", "n1:8080", true)),
        b.initial().members());
    assertTrue(b.join().isEmpty());
    assertEquals(
        "[::1]:7000",
        server("--bootstrap", "--peer-bind", "[::1]:7000", "--http-bind", "127.0.0.1:8080")
            .initial()
            .members()
            .get(0)
            .peerAddress());

    TestPki ca = TestPki.ca(tmp.resolve("pki"), "join-ca");
    KeelServer.Join j =
        server(
                "--join",
                "https://a:8080, https://b:8080",
                "--admin-token",
                "admin",
                "--tls-cert",
                "n1.crt",
                "--tls-key",
                "n1.key",
                "--tls-ca",
                ca.caCert().toString(),
                "--advertise-peer",
                "n1:7000",
                "--advertise-client",
                "n1:8080")
            .join()
            .orElseThrow();
    assertEquals(
        List.of(URI.create("https://a:8080"), URI.create("https://b:8080")), j.endpoints());
    assertEquals(Optional.of(ca.caCert()), j.tlsCa(), "the CA is trusted for https:// endpoints");

    for (String[] bad :
        new String[][] {
          {},
          {"--bootstrap", "--members", "n1@h:1@h:2", "--advertise-peer", "h:1"},
          {"--bootstrap", "--join", "http://a:1"},
          // The default binds listen on every address, so there is nothing to advertise.
          {"--bootstrap"},
          {"--bootstrap", "--advertise-peer", "h:1"},
          {"--bootstrap", "--advertise-peer", "nonsense", "--advertise-client", "h:2"},
          {"--bootstrap", "--advertise-peer", "bad host:1", "--advertise-client", "h:2"},
          {"--join", "http://a:1", "--advertise-peer", "h:1", "--advertise-client", "h:2"},
          {"--join", "ftp://a:1", "--admin-token", "t", "--advertise-peer", "h:1"},
          {"--join", "a:1", "--admin-token", "t", "--advertise-peer", "h:1"},
          {"--join", "http://a b", "--admin-token", "t", "--advertise-peer", "h:1"},
          {"--join", "http://a:1,https://b:1", "--admin-token", "t", "--advertise-peer", "h:1"},
          {"--join"},
        }) {
      assertThrows(Main.UsageException.class, () -> server(bad), String.join(" ", bad));
    }
  }

  @Test
  void clientTlsTrustFromTheCaFile() throws Exception {
    TestPki ca = TestPki.ca(tmp.resolve("pki"), "client-ca");
    Map<String, String> env = Map.of("KEEL_TLS_CA", ca.caCert().toString());
    KeelClient.Options o =
        Main.clientOptions(
            new Main.Args(new String[] {"get", "--endpoints", "https://127.0.0.1:1"}, 1, env),
            Optional.empty());
    assertTrue(o.tls().isPresent());
    assertEquals("TLSv1.3", o.tls().get().getProtocol());
    KeelClient.Options plain =
        Main.clientOptions(
            new Main.Args(new String[] {"get", "--endpoints", "https://127.0.0.1:1"}, 1, Map.of()),
            Optional.empty());
    assertTrue(plain.tls().isEmpty(), "no --tls-ca: the JDK's default CAs");
    for (String[] bad :
        new String[][] {
          {"--endpoints", "http://127.0.0.1:1"},
          {"--endpoints", "https://127.0.0.1:1,http://127.0.0.1:2"},
          {"--endpoints", "ftp://127.0.0.1:1"},
        }) {
      assertThrows(
          Main.UsageException.class,
          () -> Main.clientOptions(new Main.Args(bad, 0, env), Optional.empty()),
          String.join(" ", bad));
    }
    java.io.IOException e =
        assertThrows(
            java.io.IOException.class,
            () ->
                Main.clientOptions(
                    new Main.Args(
                        new String[] {"--endpoints", "https://h:1", "--tls-ca", "missing.crt"},
                        0,
                        Map.of()),
                    Optional.empty()));
    assertTrue(e.getMessage().contains("--tls-ca"), e.getMessage());
    ByteArrayOutputStream err = new ByteArrayOutputStream();
    int code =
        Main.run(
            new String[] {
              "status", "--endpoints", "https://127.0.0.1:1", "--tls-ca", "missing.crt"
            },
            Map.of(),
            new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8),
            new PrintStream(err, true, StandardCharsets.UTF_8));
    assertEquals(1, code);
    assertTrue(err.toString(StandardCharsets.UTF_8).contains("cannot read --tls-ca"));
  }

  @Test
  void aServerWhoseDataBelongsToAnotherClusterExitsWithAnError() {
    Path data = tmp.resolve("bound");
    try (io.github.laiwf94.keel.storage.FileStorage s =
        new io.github.laiwf94.keel.storage.FileStorage(data)) {
      s.bindCluster("other");
    }
    Map<String, String> env = new HashMap<>();
    env.put("KEEL_SECRET", "sixteen bytes at least");
    env.put("KEEL_PEER_BIND", "127.0.0.1:0");
    env.put("KEEL_HTTP_BIND", "127.0.0.1:0");
    assertEquals(
        1,
        run(
            env,
            "server",
            "--id",
            "n1",
            "--members",
            "n1@127.0.0.1:7001@127.0.0.1:8081",
            "--data",
            data.toString(),
            "--cluster-id",
            "mine"));
    assertTrue(err().contains("belongs to cluster other, not mine"), err());
  }

  @Test
  void serverConfigFromFlagsAndEnvironment() throws Exception {
    Map<String, String> env = new HashMap<>();
    env.put("KEEL_ID", "n1");
    env.put("KEEL_MEMBERS", "n1@127.0.0.1:7001@127.0.0.1:8081,n2@127.0.0.1:7002@127.0.0.1:8082");
    env.put("KEEL_SECRET", "sixteen bytes at least");
    env.put("KEEL_DATA", tmp.resolve("d").toString());
    KeelServer.Config c = Main.serverConfig(new Main.Args(new String[] {"server"}, 1, env));
    assertEquals("n1", c.id());
    assertEquals(2, c.initial().voterIds().size());
    assertEquals(8080, c.httpBind().getPort());
    assertEquals(Duration.ofSeconds(5), c.requestTimeout());
    assertEquals(NodeLoop.Settings.DEFAULTS, c.loop());
    assertEquals(
        64,
        Main.serverConfig(
                new Main.Args(new String[] {"server", "--max-pending-writes", "64"}, 1, env))
            .loop()
            .maxPendingWrites());
    NodeLoop.Settings ready =
        Main.serverConfig(
                new Main.Args(
                    new String[] {
                      "server", "--slow-follower-after", "750ms", "--ready-max-apply-lag", "0"
                    },
                    1,
                    env))
            .loop();
    assertEquals(750, ready.slowFollowerMs());
    assertEquals(0, ready.readyMaxApplyLag());
    assertEquals(NodeLoop.Settings.DEFAULT_SLOW_FOLLOWER_MS, c.loop().slowFollowerMs());
    assertEquals(NodeLoop.Settings.DEFAULT_READY_MAX_APPLY_LAG, c.loop().readyMaxApplyLag());
    assertEquals(Feature.LATEST, c.maxFeatureVersion());
    assertEquals(
        1,
        Main.serverConfig(
                new Main.Args(new String[] {"server", "--max-feature-version", "1"}, 1, env))
            .maxFeatureVersion());

    Path secretFile = tmp.resolve("secret");
    Files.writeString(secretFile, "from a file, long enough\n");
    Map<String, String> joinEnv = new HashMap<>(env);
    joinEnv.remove("KEEL_SECRET");
    joinEnv.remove("KEEL_MEMBERS");
    joinEnv.put("KEEL_SECRET_FILE", secretFile.toString());
    KeelServer.Config j =
        Main.serverConfig(
            new Main.Args(
                new String[] {
                  "server",
                  "--join",
                  "http://10.0.0.1:8080,http://10.0.0.2:8080",
                  "--admin-token",
                  "admin",
                  "--advertise-peer",
                  "n1.internal:7000",
                  "--http-bind",
                  "127.0.0.1:9",
                  "--log-level",
                  "debug",
                  "--tick-ms",
                  "10"
                },
                1,
                joinEnv));
    assertTrue(j.initial().isEmpty());
    KeelServer.Join join = j.join().orElseThrow();
    assertEquals(
        List.of(URI.create("http://10.0.0.1:8080"), URI.create("http://10.0.0.2:8080")),
        join.endpoints());
    assertEquals("n1.internal:7000", join.peerAddress());
    assertEquals("127.0.0.1:9", join.clientAddress(), "the bind address when it names one");
    assertEquals("admin", join.adminToken());
    assertEquals(Optional.empty(), join.tlsCa());
    assertTrue(c.join().isEmpty(), "a founding node does not join");
    assertEquals("from a file, long enough", j.secret());
    assertTrue(c.nextSecret().isEmpty(), "no rotation unless asked for");
    KeelServer.Config rotating =
        Main.serverConfig(
            new Main.Args(
                new String[] {"server", "--next-secret", "the next one, long enough"}, 1, env));
    assertEquals("sixteen bytes at least", rotating.secret());
    assertEquals("the next one, long enough", rotating.nextSecret().orElseThrow());
    Path nextFile = tmp.resolve("next-secret");
    Files.writeString(nextFile, "next from a file, long enough\n");
    Map<String, String> nextEnv = new HashMap<>(env);
    nextEnv.put("KEEL_NEXT_SECRET_FILE", nextFile.toString());
    assertEquals(
        "next from a file, long enough",
        Main.serverConfig(new Main.Args(new String[] {"server"}, 1, nextEnv))
            .nextSecret()
            .orElseThrow());
    assertEquals(9, j.httpBind().getPort());
    assertTrue(c.peerTls().isEmpty());
    KeelServer.Config t =
        Main.serverConfig(
            new Main.Args(
                new String[] {
                  "server", "--tls-cert", "n1.crt", "--tls-key", "n1.key", "--tls-ca", "ca.crt"
                },
                1,
                env));
    assertEquals(
        new Tls.Files(Path.of("n1.crt"), Path.of("n1.key"), Path.of("ca.crt")),
        t.peerTls().orElseThrow());
    assertEquals(
        t.peerTls(), t.httpTls(), "the client API serves HTTPS with the node's certificate");
    assertEquals(Duration.ofSeconds(1), t.tlsReloadInterval(), "TLS files are polled every second");
    Tls.Files files = t.peerTls().orElseThrow();
    for (String[] scope :
        new String[][] {{"all", "both"}, {"peer", "peer"}, {"client", "client"}}) {
      KeelServer.Config s =
          Main.serverConfig(
              new Main.Args(
                  new String[] {
                    "server",
                    "--tls-cert",
                    "n1.crt",
                    "--tls-key",
                    "n1.key",
                    "--tls-ca",
                    "ca.crt",
                    "--tls-scope",
                    scope[0]
                  },
                  1,
                  env));
      assertEquals(
          scope[1].equals("client") ? Optional.empty() : Optional.of(files),
          s.peerTls(),
          "peers with --tls-scope " + scope[0]);
      assertEquals(
          scope[1].equals("peer") ? Optional.empty() : Optional.of(files),
          s.httpTls(),
          "the client API with --tls-scope " + scope[0]);
    }
    Map<String, String> scopeEnv = new HashMap<>(env);
    scopeEnv.put("KEEL_TLS_CERT", "n1.crt");
    scopeEnv.put("KEEL_TLS_KEY", "n1.key");
    scopeEnv.put("KEEL_TLS_CA", "ca.crt");
    scopeEnv.put("KEEL_TLS_SCOPE", "peer");
    KeelServer.Config fromEnv =
        Main.serverConfig(new Main.Args(new String[] {"server"}, 1, scopeEnv));
    assertEquals(Optional.of(files), fromEnv.peerTls());
    assertTrue(fromEnv.httpTls().isEmpty());
    KeelServer.Config sighupOnly =
        Main.serverConfig(
            new Main.Args(new String[] {"server", "--tls-reload-interval", "0s"}, 1, env));
    assertTrue(sighupOnly.tlsReloadInterval().isZero());
    assertTrue(c.httpTls().isEmpty());
    assertEquals("keel", c.clusterName());
    assertTrue(c.clusterId().isEmpty(), "the id is generated unless pinned");
    KeelServer.Config pinned =
        Main.serverConfig(
            new Main.Args(
                new String[] {"server", "--cluster-name", "prod", "--cluster-id", "0123abcd"},
                1,
                env));
    assertEquals("prod", pinned.clusterName());
    assertEquals(Optional.of("0123abcd"), pinned.clusterId());

    for (String[] bad :
        new String[][] {
          {"--id", "bad id"},
          {"--members", "n2@h:1@h:2"},
          {"--secret", "short"},
          {"--next-secret", "short"},
          {"--next-secret", "sixteen bytes at least"},
          {"--election-ticks", "1"},
          {"--tick-ms", "0"},
          {"--max-pending-writes", "0"},
          {"--slow-follower-after", "0s"},
          {"--slow-follower-after", "soon"},
          {"--ready-max-apply-lag", "-1"},
          {"--ready-max-apply-lag", "lots"},
          {"--max-feature-version", "0"},
          {"--max-feature-version", Integer.toString(Feature.LATEST + 1)},
          {"--max-feature-version", "latest"},
          {"--log-level", "loud"},
          {"--peer-bind", "x"},
          {"--tls-cert", "n1.crt"},
          {"--tls-cert", "n1.crt", "--tls-key", "n1.key"},
          {"--tls-ca", "ca.crt"},
          {"--tls-reload-interval", "-1s"},
          {"--tls-reload-interval", "soon"},
          {"--tls-scope", "peer"},
          {"--tls-cert", "n1.crt", "--tls-key", "n1.key", "--tls-ca", "ca.crt", "--tls-scope", "x"},
          {"--cluster-id", "not an id"},
          {"--cluster-id", "x".repeat(65)},
        }) {
      String[] argv = new String[bad.length + 1];
      argv[0] = "server";
      System.arraycopy(bad, 0, argv, 1, bad.length);
      assertThrows(
          Main.UsageException.class,
          () -> Main.serverConfig(new Main.Args(argv, 1, env)),
          String.join(" ", bad));
    }
  }

  /**
   * The admin commands against three nodes: list the members, move leadership with and without a
   * target, and back up from a follower into a file that checks, restores and is never replaced.
   */
  @Test
  void membersTransferAndBackupCommands() throws Exception {
    try (ClusterAccess c = new ClusterAccess(tmp.resolve("c"), 3).tokens("cli", "adm").startAll()) {
      String leader = c.leaderId();
      Map<String, String> env = Map.of("KEEL_ENDPOINTS", c.endpoints(), "KEEL_TOKEN", "cli");
      for (String[] list : new String[][] {{"members"}, {"members", "list"}}) {
        assertEquals(0, run(env, list), err());
        assertTrue(out().startsWith("{\"members\":["), out());
        for (String id : c.ids()) {
          assertTrue(out().contains("\"id\":\"" + id + "\""), out());
        }
        assertEquals(1, out().lines().count(), out());
      }
      assertEquals(1, run(Map.of("KEEL_ENDPOINTS", c.endpoints()), "members"));
      assertTrue(err().contains("token"), err());

      // Leadership moves to the node named, and naming the leader again changes nothing.
      String target = c.ids().stream().filter(id -> !id.equals(leader)).sorted().findFirst().get();
      Map<String, String> admin =
          Map.of("KEEL_ENDPOINTS", c.endpoints(), "KEEL_ADMIN_TOKEN", "adm");
      assertEquals(0, run(admin, "transfer", "--to", target), err());
      assertTrue(out().contains("\"leader\":\"" + target + "\""), out());
      assertTrue(out().contains("\"previous\":\"" + leader + "\""), out());
      assertEquals(target, c.leaderId());
      assertEquals(0, run(admin, "transfer", "--to", target), err());
      assertTrue(out().contains("\"leader\":\"" + target + "\""), out());
      // Without --to, the most caught-up voter takes over from it.
      assertEquals(0, run(admin, "transfer"), err());
      assertFalse(out().contains("\"leader\":\"" + target + "\""), out());
      assertTrue(out().contains("\"previous\":\"" + target + "\""), out());
      assertEquals(1, run(admin, "transfer", "--to", "n7"));
      assertTrue(err().contains("not a voter"), err());
      assertEquals(1, run(env, "transfer", "--admin-token", "wrong"));
      assertTrue(err().contains("invalid token"), err());
      assertEquals(2, run(admin, "transfer", "n2"));
      assertEquals(2, run(admin, "transfer", "--to", "no spaces"));

      for (int i = 0; i < 25; i++) {
        assertEquals(0, run(env, "put", "k" + i, "v" + i));
      }
      String newLeader = c.leaderId();
      String follower =
          c.ids().stream().filter(id -> !id.equals(newLeader)).sorted().findFirst().get();
      Path dir = tmp.resolve("backups");
      Path file = dir.resolve("keel.backup");
      Map<String, String> fromFollower =
          Map.of("KEEL_ENDPOINTS", c.url(follower), "KEEL_ADMIN_TOKEN", "adm");
      assertEquals(0, run(fromFollower, "backup", file.toString()), err());
      List<String> lines = out().lines().toList();
      assertEquals(2, lines.size(), out());
      assertTrue(lines.get(0).startsWith("backup of cluster "), out());
      assertTrue(lines.get(0).contains(" from " + follower + " at index "), out());
      assertEquals("wrote " + Files.size(file) + " bytes to " + file, lines.get(1));
      String sha = lines.get(0).substring(lines.get(0).lastIndexOf(' ') + 1);
      try (var in = Files.newInputStream(file)) {
        assertEquals(sha, io.github.laiwf94.keel.storage.Backup.verify(in).sha256());
      }
      assertEquals(List.of(file), listDir(dir), "no partial file is left behind");

      // The file restores into a node holding every key written before the backup.
      assertEquals(
          0,
          run(
              Map.of(),
              "restore",
              file.toString(),
              "--id",
              "r1",
              "--members",
              "r1@127.0.0.1:1@127.0.0.1:2",
              "--data",
              tmp.resolve("restored").toString()));
      assertTrue(out().contains("restored 25 keys"), out());

      // An existing file is never replaced, and a refused backup leaves nothing.
      byte[] before = Files.readAllBytes(file);
      assertEquals(1, run(fromFollower, "backup", file.toString()));
      assertTrue(err().contains("already exists"), err());
      assertArrayEquals(before, Files.readAllBytes(file));
      Path other = dir.resolve("other.backup");
      assertEquals(1, run(env, "backup", other.toString(), "--admin-token", "wrong"));
      assertTrue(err().contains("invalid token"), err());
      assertEquals(List.of(file), listDir(dir));
      assertEquals(2, run(fromFollower, "backup"));
      assertEquals(2, run(fromFollower, "backup", "a", "b"));
    }
  }

  /** A server that answers every request with a 200, the given body and Keel-Backup-Index. */
  static com.sun.net.httpserver.HttpServer fakeBackupServer(byte[] body, long index)
      throws IOException {
    var server =
        com.sun.net.httpserver.HttpServer.create(
            new java.net.InetSocketAddress(java.net.InetAddress.getLoopbackAddress(), 0), 0);
    server.createContext(
        "/",
        ex -> {
          ex.getResponseHeaders().set("Keel-Backup-Index", Long.toString(index));
          ex.sendResponseHeaders(200, body.length);
          try (var o = ex.getResponseBody()) {
            o.write(body);
          }
        });
    server.start();
    return server;
  }

  @Test
  void backupRefusesWhatDoesNotCheck() throws Exception {
    byte[] good = RestoreTest.backupBytes();
    byte[] flipped = good.clone();
    flipped[good.length / 2] ^= 1;
    Path dir = tmp.resolve("b");
    Files.createDirectories(dir);
    Object[][] cases = {
      {flipped, 40L, "does not check"},
      {java.util.Arrays.copyOf(good, good.length - 5), 40L, "does not check"},
      {good, 39L, "holds index 40 but was announced at 39"},
    };
    for (Object[] k : cases) {
      var server = fakeBackupServer((byte[]) k[0], (Long) k[1]);
      try {
        Map<String, String> env =
            Map.of("KEEL_ENDPOINTS", "http://127.0.0.1:" + server.getAddress().getPort());
        assertEquals(1, run(env, "backup", dir.resolve("x.backup").toString()), (String) k[2]);
        assertTrue(err().contains((String) k[2]), err());
        assertEquals(List.of(), listDir(dir), "nothing is left after a refused backup");
      } finally {
        server.stop(0);
      }
    }
    var server = fakeBackupServer(good, 40);
    try {
      Map<String, String> env =
          Map.of("KEEL_ENDPOINTS", "http://127.0.0.1:" + server.getAddress().getPort());
      Path nested = dir.resolve("new/dir/ok.backup");
      assertEquals(0, run(env, "backup", nested.toString()), err());
      assertTrue(out().startsWith("backup of cluster old from n2 at index 40 term 3, sha256 "));
      assertArrayEquals(good, Files.readAllBytes(nested));
    } finally {
      server.stop(0);
    }
  }

  static List<Path> listDir(Path dir) throws IOException {
    try (var s = Files.list(dir)) {
      return s.sorted().toList();
    }
  }

  @Test
  void restoreWritesADirectoryThatTheCommandItPrintsStarts() throws Exception {
    Path backup = tmp.resolve("old.backup");
    Files.write(backup, RestoreTest.backupBytes());
    int peer = freePort();
    int client = freePort();
    String members = "r1@127.0.0.1:" + peer + "@127.0.0.1:" + client;
    Path data = tmp.resolve("restored");
    Map<String, String> env = Map.of();
    assertEquals(
        0,
        run(
            env,
            "restore",
            backup.toString(),
            "--id",
            "r1",
            "--members",
            members,
            "--data",
            data.toString(),
            "--session-timeout",
            "1m",
            "--max-sessions",
            "1000"));
    List<String> lines = out().lines().toList();
    assertEquals(3, lines.size(), out());
    assertTrue(
        lines.get(0).startsWith("backup of cluster old from n2 at index 40 term 3, sha256 "));
    assertTrue(lines.get(1).startsWith("restored 36 keys into " + data + " for cluster "), out());
    String prefix = "start it with: keel server ";
    String suffix = " and the new cluster's --secret";
    assertTrue(lines.get(2).startsWith(prefix) && lines.get(2).endsWith(suffix), lines.get(2));
    String command =
        lines.get(2).substring(prefix.length(), lines.get(2).length() - suffix.length());

    // The printed command, with a secret and the bind addresses, starts a leader that serves the
    // backup's keys under the new cluster id.
    List<String> argv = new java.util.ArrayList<>(List.of("server"));
    argv.addAll(List.of(command.split(" ")));
    argv.addAll(
        List.of(
            "--secret",
            "a new secret of enough length",
            "--peer-bind",
            "127.0.0.1:" + peer,
            "--http-bind",
            "127.0.0.1:" + client));
    KeelServer.Config config =
        Main.serverConfig(new Main.Args(argv.toArray(String[]::new), 1, env));
    try (KeelServer s =
        KeelServer.start(
            config, new PrintStream(new ByteArrayOutputStream(), true, UTF_8), () -> {})) {
      long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
      while (s.loop().status().role() != RaftNode.Role.LEADER && System.nanoTime() < deadline) {
        Thread.sleep(10);
      }
      assertEquals(RaftNode.Role.LEADER, s.loop().status().role(), "a cluster of one leads");
      Map<String, String> clientEnv = Map.of("KEEL_ENDPOINTS", "http://127.0.0.1:" + client);
      assertEquals(0, run(clientEnv, "get", "k5"));
      assertEquals("w30\n", out());
      assertEquals(0, run(clientEnv, "get", "k19"));
      assertEquals("v19\n", out());
      assertEquals(0, run(clientEnv, "put", "after", "restore"));
      assertEquals(0, run(clientEnv, "status"));
      assertTrue(out().contains(config.clusterId().orElseThrow()), out());
      assertFalse(out().contains("\"old\""), out());
    }

    // Running it again on the same directory is refused and changes nothing.
    assertEquals(
        1,
        run(
            env,
            "restore",
            backup.toString(),
            "--id",
            "r1",
            "--members",
            members,
            "--data",
            data.toString()));
    assertTrue(err().contains("is not empty"), err());
  }

  @Test
  void checkBackupReportsWhatARestoreWouldTakeAndWritesNothing() throws Exception {
    Path dir = tmp.resolve("backups");
    Files.createDirectories(dir);
    Path backup = dir.resolve("fresh.backup");
    Files.write(backup, RestoreTest.backupBytes(System.currentTimeMillis()));
    Map<String, String> env = Map.of();

    assertEquals(0, run(env, "check-backup", backup.toString()));
    List<String> lines = out().lines().toList();
    assertEquals(4, lines.size(), out());
    assertTrue(
        lines.get(0).startsWith("backup of cluster old from n2 at index 40 term 3, sha256 "),
        out());
    String sha = lines.get(0).substring(lines.get(0).lastIndexOf(' ') + 1);
    assertEquals(64, sha.length(), sha);
    assertTrue(
        lines
            .get(1)
            .matches(
                "taken \\S+Z, \\d+s ago; snapshot at index 20 \\(\\d+ bytes\\) and 20"
                    + " log entries after it"),
        lines.get(1));
    assertEquals("members n1, n2", lines.get(2), "the configuration at the backup's index");
    assertEquals("holds 36 keys; keel restore will take it", lines.get(3));
    assertEquals(List.of(backup), listDir(dir), "a check writes nothing");

    // The checksum restore prints is the one check-backup prints and matches, in either case.
    Path data = tmp.resolve("restored");
    assertEquals(
        0,
        run(
            env,
            "restore",
            backup.toString(),
            "--id",
            "r1",
            "--members",
            "r1@127.0.0.1:1@127.0.0.1:2",
            "--data",
            data.toString()));
    assertTrue(out().startsWith("backup of cluster old from n2 at index 40 term 3, sha256 " + sha));
    assertEquals(
        0,
        run(
            env,
            "check-backup",
            backup.toString(),
            "--sha256",
            sha.toUpperCase(Locale.ROOT),
            "--max-age",
            "1h",
            "--session-timeout",
            "1m",
            "--max-sessions",
            "1000"));
    assertTrue(out().endsWith("holds 36 keys; keel restore will take it\n"), out());

    // Another checksum, or a backup older than --max-age, is refused after the facts are printed.
    String other = (sha.charAt(0) == '0' ? "1" : "0") + sha.substring(1);
    assertEquals(1, run(env, "check-backup", backup.toString(), "--sha256", other));
    assertTrue(out().startsWith("backup of cluster old"), out());
    assertFalse(out().contains("will take it"), out());
    assertTrue(err().contains("its SHA-256 is " + sha + ", not the expected " + other), err());
    Path old = tmp.resolve("old.backup");
    Files.write(old, RestoreTest.backupBytes());
    assertEquals(1, run(env, "check-backup", old.toString(), "--max-age", "26h"));
    assertTrue(out().contains("d ago; snapshot at index 20"), out());
    assertTrue(err().contains("more than --max-age 26h"), err());
    assertEquals(0, run(env, "check-backup", old.toString()));

    // A cut, a flipped bit, an empty backup or no file at all exits 1 without a verdict.
    byte[] good = Files.readAllBytes(backup);
    Path cut = tmp.resolve("cut.backup");
    Files.write(cut, java.util.Arrays.copyOf(good, good.length - 10));
    assertEquals(1, run(env, "check-backup", cut.toString()));
    assertTrue(err().startsWith("keel: refusing " + cut + ": "), err());
    assertEquals("", out());
    byte[] flipped = good.clone();
    flipped[good.length / 2] ^= 1;
    Path bad = tmp.resolve("flipped.backup");
    Files.write(bad, flipped);
    assertEquals(1, run(env, "check-backup", bad.toString()));
    assertTrue(err().startsWith("keel: refusing " + bad + ": "), err());
    Backup.Point empty =
        new Backup.Point(new SnapshotMeta(0, 0, Configuration.EMPTY), Optional.empty(), List.of());
    ByteArrayOutputStream e = new ByteArrayOutputStream();
    Backup.write(e, empty, empty.manifest("old", "n1", 1L));
    Path nothing = tmp.resolve("empty.backup");
    Files.write(nothing, e.toByteArray());
    assertEquals(1, run(env, "check-backup", nothing.toString()));
    assertTrue(err().contains("no committed entry"), err());
    assertEquals(1, run(env, "check-backup", tmp.resolve("missing").toString()));
    assertTrue(err().contains("no backup file"), err());

    // Learners are marked, and a backup with no snapshot counts its keys from the log alone.
    Configuration withLearner =
        new Configuration(
            List.of(
                new Member("n1", "127.0.0.1:7001", "127.0.0.1:8081", true),
                new Member("n4", "127.0.0.1:7004", "127.0.0.1:8084", false)));
    Backup.Point logOnly =
        new Backup.Point(
            new SnapshotMeta(0, 0, Configuration.EMPTY),
            Optional.empty(),
            List.of(
                new Entry(1, 1, EntryType.CONFIG, withLearner.encode()),
                RestoreTest.put(2, 1, "only", "one")));
    ByteArrayOutputStream l = new ByteArrayOutputStream();
    Backup.write(l, logOnly, logOnly.manifest("", "n1", System.currentTimeMillis()));
    Path learner = tmp.resolve("learner.backup");
    Files.write(learner, l.toByteArray());
    assertEquals(0, run(env, "check-backup", learner.toString()));
    lines = out().lines().toList();
    assertTrue(lines.get(0).startsWith("backup of cluster (unknown) from n1 at index 2 term 1"));
    assertTrue(lines.get(1).endsWith("; snapshot at index 0 (0 bytes) and 2 log entries after it"));
    assertEquals("members n1, n4 (learner)", lines.get(2));
    assertEquals("holds 1 keys; keel restore will take it", lines.get(3));
    assertEquals(1, run(env, "check-backup", tmp.resolve("missing").toString()));
    assertTrue(err().contains("no backup file"), err());

    for (String[] usage :
        new String[][] {
          {},
          {backup.toString(), backup.toString()},
          {backup.toString(), "--sha256", "abc"},
          {backup.toString(), "--sha256", sha.substring(1) + "g"},
          {backup.toString(), "--max-age", "0s"},
          {backup.toString(), "--max-age", "soon"},
          {backup.toString(), "--max-sessions", "0"},
        }) {
      String[] argv = new String[usage.length + 1];
      argv[0] = "check-backup";
      System.arraycopy(usage, 0, argv, 1, usage.length);
      assertEquals(2, run(env, argv), String.join(" ", usage));
      assertTrue(err().contains("usage: keel"), err());
    }
  }

  @Test
  void agesReadAsSecondsMinutesHoursOrDays() {
    assertEquals("0s", Main.age(Duration.ZERO));
    assertEquals("119s", Main.age(Duration.ofSeconds(119)));
    assertEquals("2m", Main.age(Duration.ofMinutes(2)));
    assertEquals("119m", Main.age(Duration.ofMinutes(119)));
    assertEquals("2h", Main.age(Duration.ofHours(2)));
    assertEquals("47h", Main.age(Duration.ofHours(47)));
    assertEquals("2d", Main.age(Duration.ofDays(2)));
  }

  @Test
  void restoreRefusesBadFilesAndArguments() throws Exception {
    byte[] good = RestoreTest.backupBytes();
    Path partial = tmp.resolve("partial.backup");
    Files.write(partial, java.util.Arrays.copyOf(good, good.length - 10));
    Path backup = tmp.resolve("good.backup");
    Files.write(backup, good);
    Map<String, String> env = Map.of();
    String one = "r1@127.0.0.1:1@127.0.0.1:2";
    Path data = tmp.resolve("d");

    assertEquals(
        1,
        run(
            env,
            "restore",
            partial.toString(),
            "--id",
            "r1",
            "--members",
            one,
            "--data",
            data.toString()));
    assertTrue(err().startsWith("keel: refusing " + partial + ": "), err());
    assertFalse(Files.exists(data));
    assertEquals(
        1, run(env, "restore", tmp.resolve("missing").toString(), "--id", "r1", "--members", one));
    assertTrue(err().contains("no backup file"), err());

    for (String[] bad :
        new String[][] {
          {},
          {backup.toString(), backup.toString(), "--id", "r1", "--members", one},
          {backup.toString(), "--members", one},
          {backup.toString(), "--id", "r1"},
          {backup.toString(), "--id", "r1", "--members", one + ",r2@127.0.0.1:3@127.0.0.1:4"},
          {backup.toString(), "--id", "r2", "--members", one},
          {backup.toString(), "--id", "r1", "--members", one, "--cluster-id", "no spaces"},
          {backup.toString(), "--id", "r1", "--members", one, "--max-sessions", "0"},
          {backup.toString(), "--id", "r1", "--members", one, "--session-timeout", "0s"},
        }) {
      String[] argv = new String[bad.length + 1];
      argv[0] = "restore";
      System.arraycopy(bad, 0, argv, 1, bad.length);
      assertEquals(2, run(env, argv), String.join(" ", bad));
      assertTrue(err().contains("usage: keel"), err());
    }
    assertFalse(Files.exists(data));

    assertEquals(
        0,
        run(
            env,
            "restore",
            backup.toString(),
            "--id",
            "r1",
            "--members",
            one,
            "--data",
            data.toString(),
            "--cluster-id",
            "pinned-id"));
    assertTrue(out().contains("for cluster pinned-id"), out());
    assertEquals(
        1,
        run(
            env,
            "restore",
            backup.toString(),
            "--id",
            "r1",
            "--members",
            one,
            "--data",
            tmp.resolve("e").toString(),
            "--cluster-id",
            "old"));
    assertTrue(err().contains("needs a new id"), err());
  }

  static int freePort() throws IOException {
    try (java.net.ServerSocket s = new java.net.ServerSocket(0)) {
      return s.getLocalPort();
    }
  }
}
