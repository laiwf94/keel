package io.github.laiwf94.keel.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.net.ClusterId;
import io.github.laiwf94.keel.raft.Configuration;
import io.github.laiwf94.keel.raft.Member;
import io.github.laiwf94.keel.storage.FileStorage;
import java.io.IOException;
import java.io.PrintStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Cluster ids on real servers: generated at bootstrap, adopted on join, refused when foreign. */
class ClusterIdentityTest {
  @TempDir Path tmp;

  static final byte[] SECRET = LocalCluster.SECRET.getBytes(StandardCharsets.UTF_8);

  static void await(BooleanSupplier cond, String what) throws InterruptedException {
    long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
    while (!cond.getAsBoolean()) {
      if (System.nanoTime() > deadline) {
        throw new AssertionError("timed out waiting for " + what);
      }
      Thread.sleep(10);
    }
  }

  static String status(LocalCluster c, String id) throws IOException, InterruptedException {
    try (HttpClient http = HttpClient.newHttpClient()) {
      return http.send(
              HttpRequest.newBuilder(URI.create(c.url(id) + "/v1/status")).build(),
              HttpResponse.BodyHandlers.ofString())
          .body();
    }
  }

  /** Starts {@code id} as a node that will be added to a running cluster. */
  static KeelServer startJoiner(LocalCluster c, String id) throws IOException {
    KeelServer s =
        KeelServer.start(
            c.configFor(id, Configuration.EMPTY),
            new PrintStream(c.logs, true, StandardCharsets.UTF_8),
            () -> {});
    c.servers.put(id, s);
    return s;
  }

  static void copyTree(Path from, Path to) throws IOException {
    try (Stream<Path> files = Files.walk(from)) {
      for (Path f : files.toList()) {
        Path t = to.resolve(from.relativize(f).toString());
        if (Files.isDirectory(f)) {
          Files.createDirectories(t);
        } else {
          Files.copy(f, t);
        }
      }
    }
  }

  static void deleteTree(Path dir) throws IOException {
    try (Stream<Path> files = Files.walk(dir)) {
      for (Path f : files.sorted(Comparator.reverseOrder()).toList()) {
        Files.delete(f);
      }
    }
  }

  @Test
  void foundersShareTheGeneratedIdAndAJoinerAdoptsAndKeepsIt() throws Exception {
    try (LocalCluster c = new LocalCluster(tmp, 4)) {
      Member n4 = c.config.member("n4").orElseThrow();
      c.config = new Configuration(c.config.members().stream().filter(m -> !m.equals(n4)).toList());
      String expected = ClusterId.derive("test", c.config, SECRET);
      for (String id : List.of("n1", "n2", "n3")) {
        c.start(id);
      }
      KeelServer leader = c.awaitLeader();
      for (String id : List.of("n1", "n2", "n3")) {
        assertEquals(Optional.of(expected), c.servers.get(id).transport().clusterId(), id);
        assertTrue(status(c, id).contains("\"cluster_id\":\"" + expected + "\""), status(c, id));
      }

      KeelServer joiner = startJoiner(c, "n4");
      assertEquals(Optional.empty(), joiner.transport().clusterId());
      assertTrue(status(c, "n4").contains("\"cluster_id\":null"), status(c, "n4"));
      assertInstanceOf(
          io.github.laiwf94.keel.replica.Outcome.Applied.class,
          leader.loop().addServer(n4).get(15, TimeUnit.SECONDS));
      await(() -> joiner.transport().clusterId().equals(Optional.of(expected)), "n4 adopts the id");

      // The id was stored: after a restart n4 knows it before talking to anyone.
      c.stop("n4");
      KeelServer again = startJoiner(c, "n4");
      assertEquals(Optional.of(expected), again.transport().clusterId());
      for (KeelServer s : c.servers.values()) {
        assertEquals(0, s.transport().clusterMismatchCount());
      }
    }
  }

  @Test
  void aStartThatRetriesOnNewPortsStillGivesEveryNodeTheSameId() throws Exception {
    try (LocalCluster c = new LocalCluster(tmp, 3)) {
      // n2's peer port is taken, so n1 starts, n2 fails to bind, and the cluster starts again on
      // new ports. n1 must not keep the id it generated from the old member list.
      try (java.net.ServerSocket taken =
          new java.net.ServerSocket(c.ports.get("n2")[0], 1, LocalCluster.LOOPBACK)) {
        c.startAll();
        assertTrue(taken.isBound());
      }
      String expected = ClusterId.derive("test", c.config, SECRET);
      for (KeelServer s : c.servers.values()) {
        assertEquals(Optional.of(expected), s.transport().clusterId());
      }
      // Any two nodes form a quorum: kill the leader and the other two elect one.
      String old = c.leaderId();
      c.stop(old);
      assertNotEquals(old, c.leaderId());
    }
  }

  @Test
  void aFirstStartThatCannotBindItsPortsStoresNoId() throws Exception {
    try (LocalCluster c = new LocalCluster(tmp, 3)) {
      try (java.net.ServerSocket taken =
          new java.net.ServerSocket(c.ports.get("n1")[1], 1, LocalCluster.LOOPBACK)) {
        assertThrows(java.net.BindException.class, () -> c.start("n1"));
        assertTrue(taken.isBound());
      }
      try (FileStorage s = new FileStorage(c.root.resolve("n1"))) {
        assertEquals(Optional.empty(), s.clusterId());
      }
      // Started again with a corrected member list, it generates the id from that list.
      c.config =
          new Configuration(c.config.members().stream().filter(m -> !m.id().equals("n3")).toList());
      KeelServer n1 = c.start("n1");
      assertEquals(
          Optional.of(ClusterId.derive("test", c.config, SECRET)), n1.transport().clusterId());
      c.stop("n1");
      try (FileStorage s = new FileStorage(c.root.resolve("n1"))) {
        assertEquals(Optional.of(ClusterId.derive("test", c.config, SECRET)), s.clusterId());
      }
    }
  }

  @Test
  void aDataDirectoryCopiedFromAnotherClusterIsRefused() throws Exception {
    Path alphaRoot = tmp.resolve("alpha");
    String alphaId;
    try (LocalCluster alpha = new LocalCluster(alphaRoot, 3)) {
      alpha.clusterName = "alpha";
      alpha.startAll();
      alpha.awaitLeader();
      alphaId = alpha.servers.get("n3").transport().clusterId().orElseThrow();
    }

    try (LocalCluster beta = new LocalCluster(tmp.resolve("beta"), 3)) {
      beta.clusterName = "beta";
      beta.startAll();
      beta.awaitLeader();
      String betaId = beta.servers.get("n1").transport().clusterId().orElseThrow();
      assertNotEquals(alphaId, betaId);

      // n3's directory is replaced by alpha's n3, which has the same secret and node id.
      beta.stop("n3");
      Path dir = beta.root.resolve("n3");
      deleteTree(dir);
      copyTree(alphaRoot.resolve("n3"), dir);
      KeelServer copied = beta.start("n3");
      assertEquals(Optional.of(alphaId), copied.transport().clusterId());
      // Beta's leader keeps dialing n3, and n3 refuses every attempt.
      await(() -> copied.transport().clusterMismatchCount() >= 2, "n3 refuses beta's nodes");
      assertEquals(0, copied.transport().receivedCount());
      assertTrue(copied.loop().status().leader().isEmpty(), "n3 never hears from beta's leader");

      // Pinned to beta's id, the same directory is refused at startup.
      beta.stop("n3");
      beta.clusterIds.put("n3", betaId);
      FileStorage.ClusterMismatchException e =
          assertThrows(FileStorage.ClusterMismatchException.class, () -> beta.start("n3"));
      assertTrue(
          e.getMessage().contains("belongs to cluster " + alphaId + ", not " + betaId),
          e.getMessage());

      // A pinned id that matches starts normally, and the refused start released the directory.
      deleteTree(dir);
      beta.clusterIds.put("n3", betaId);
      KeelServer fresh = beta.start("n3");
      assertEquals(Optional.of(betaId), fresh.transport().clusterId());
      await(() -> fresh.transport().receivedCount() > 0, "the wiped n3 rejoins beta");
    }
  }
}
