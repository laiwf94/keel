package io.github.laiwf94.keel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.client.KeelClient;
import io.github.laiwf94.keel.net.TestPki;
import io.github.laiwf94.keel.net.Tls;
import io.github.laiwf94.keel.server.ClusterAccess;
import io.github.laiwf94.keel.server.KeelServer;
import io.github.laiwf94.keel.server.NodeLoop;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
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
      assertEquals(2, run(env, "members"));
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
}
