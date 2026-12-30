package io.github.laiwf94.keel.server;

import io.github.laiwf94.keel.net.Tls;
import io.github.laiwf94.keel.obs.Log;
import io.github.laiwf94.keel.raft.Configuration;
import io.github.laiwf94.keel.raft.Feature;
import io.github.laiwf94.keel.raft.Member;
import io.github.laiwf94.keel.raft.RaftNode;
import io.github.laiwf94.keel.raft.RaftOptions;
import io.github.laiwf94.keel.storage.DiskWatermark;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Real keel servers in this JVM, on loopback ports, with data in a temporary directory. */
final class LocalCluster implements AutoCloseable {
  static final String SECRET = "a test secret of enough length";
  static final InetAddress LOOPBACK = InetAddress.getLoopbackAddress();

  final Path root;
  Configuration config;
  private final boolean proxied;
  final Map<String, KeelServer> servers = new LinkedHashMap<>();
  // Per node: peer port, HTTP port, and the proxy port peers dial when proxies are on.
  final Map<String, int[]> ports = new LinkedHashMap<>();
  final Map<String, PartitionProxy> proxies = new LinkedHashMap<>();
  final java.util.Set<String> isolated = java.util.concurrent.ConcurrentHashMap.newKeySet();
  final ByteArrayOutputStream logs = new ByteArrayOutputStream();
  Optional<String> clientToken = Optional.empty();
  Optional<String> adminToken = Optional.empty();
  Duration requestTimeout = Duration.ofSeconds(3);
  KeelServer.Watches watches = KeelServer.Watches.DEFAULTS;
  RateLimiter.Limits rateLimits = RateLimiter.Limits.NONE;
  DiskWatermark.Marks diskMarks = DiskWatermark.Marks.OFF;
  Log.Level logLevel = Log.Level.DEBUG;

  /** Per node: the certificate files for mutual TLS between peers; plain TCP for nodes not here. */
  final Map<String, Tls.Files> peerTls = new java.util.HashMap<>();

  /** Per node: the certificate files the client API serves HTTPS with; plain HTTP otherwise. */
  final Map<String, Tls.Files> httpTls = new java.util.HashMap<>();

  /** Per node: its current and next cluster secrets, when they differ from {@link #SECRET}. */
  final Map<String, List<String>> secrets = new java.util.HashMap<>();

  /** The cluster name founding nodes generate their cluster id from. */
  String clusterName = "test";

  /** Per node: the cluster id it is started with, when it is pinned. */
  final Map<String, String> clusterIds = new java.util.HashMap<>();

  /** Per node: how it joins the cluster, for a node started outside it. */
  final Map<String, KeelServer.Join> joins = new java.util.HashMap<>();

  // The highest feature version each node supports, where a test sets one other than the latest.
  final Map<String, Integer> maxFeatures = new java.util.HashMap<>();

  /** Writes a node lets wait for an answer before it refuses more with 503. */
  int maxPendingWrites = NodeLoop.Settings.DEFAULT_MAX_PENDING_WRITES;

  /** How long a leader lets a follower fall behind before it calls it slow. */
  long slowFollowerMs = NodeLoop.Settings.DEFAULT_SLOW_FOLLOWER_MS;

  // How often nodes check their TLS files for changes.
  Duration tlsReloadInterval = Duration.ofMillis(100);

  LocalCluster(Path root, int n) throws IOException {
    this(root, n, false);
  }

  /** With {@code proxied}, peers reach each node through a {@link PartitionProxy}. */
  LocalCluster(Path root, int n, boolean proxied) throws IOException {
    this.root = root;
    this.proxied = proxied;
    assignPorts(n);
  }

  /**
   * Picks free ports for every node. A port found free can be taken by another process before a
   * server binds it, so {@link #startAll()} picks again, wipes the nodes that had started, and
   * retries when a bind fails.
   */
  private void assignPorts(int n) throws IOException {
    proxies.values().forEach(PartitionProxy::close);
    proxies.clear();
    ports.clear();
    List<Member> ms = new ArrayList<>();
    for (int i = 1; i <= n; i++) {
      String id = "n" + i;
      int[] p = {freePort(), freePort(), freePort()};
      ports.put(id, p);
      int advertised = proxied ? p[2] : p[0];
      if (proxied) {
        proxies.put(id, new PartitionProxy(id, p[2], p[0], isolated));
      }
      ms.add(new Member(id, "127.0.0.1:" + advertised, "127.0.0.1:" + p[1], true));
    }
    this.config = new Configuration(ms);
  }

  /** Cuts every peer connection to and from {@code id}. */
  void isolate(String id) {
    isolated.add(id);
    proxies.values().forEach(PartitionProxy::enforce);
  }

  void heal() {
    isolated.clear();
  }

  static int freePort() throws IOException {
    try (ServerSocket s = new ServerSocket(0, 1, LOOPBACK)) {
      return s.getLocalPort();
    }
  }

  KeelServer.Config configFor(String id, Configuration initial) {
    int[] p = ports.get(id);
    return new KeelServer.Config(
        id,
        root.resolve(id),
        new InetSocketAddress(LOOPBACK, p[0]),
        new InetSocketAddress(LOOPBACK, p[1]),
        initial,
        clusterName,
        Optional.ofNullable(clusterIds.get(id)),
        secrets.getOrDefault(id, List.of(SECRET)).get(0),
        secrets.getOrDefault(id, List.of(SECRET)).stream().skip(1).findFirst(),
        Optional.ofNullable(peerTls.get(id)),
        Optional.ofNullable(httpTls.get(id)),
        tlsReloadInterval,
        clientToken,
        adminToken,
        RaftOptions.DEFAULTS,
        new NodeLoop.Settings(
            10,
            10_000,
            1024,
            maxPendingWrites,
            slowFollowerMs,
            NodeLoop.Settings.DEFAULT_READY_MAX_APPLY_LAG),
        50,
        requestTimeout,
        60_000,
        1_000,
        logLevel,
        watches,
        rateLimits,
        diskMarks,
        Optional.ofNullable(joins.get(id)),
        maxFeatures.getOrDefault(id, Feature.LATEST));
  }

  KeelServer start(String id) throws IOException {
    KeelServer s =
        KeelServer.start(
            configFor(id, config), new PrintStream(logs, true, StandardCharsets.UTF_8), () -> {});
    servers.put(id, s);
    return s;
  }

  LocalCluster startAll() throws IOException {
    for (int attempt = 1; ; attempt++) {
      try {
        for (String id : ports.keySet()) {
          start(id);
        }
        return this;
      } catch (java.net.BindException e) {
        if (attempt == 3) {
          throw e;
        }
        // The nodes that got as far as opening their directories bootstrapped a cluster on the
        // old ports, with a cluster id generated from the old member list, the one that failed
        // to bind included; wipe them all so they found the new cluster afresh.
        for (String id : new ArrayList<>(servers.keySet())) {
          stop(id);
        }
        for (String id : ports.keySet()) {
          deleteTree(root.resolve(id));
        }
        assignPorts(ports.size());
      }
    }
  }

  private static void deleteTree(Path dir) throws IOException {
    if (!java.nio.file.Files.exists(dir)) {
      return;
    }
    try (java.util.stream.Stream<Path> files = java.nio.file.Files.walk(dir)) {
      for (Path f : files.sorted(java.util.Comparator.reverseOrder()).toList()) {
        java.nio.file.Files.delete(f);
      }
    }
  }

  /** Stops a node at once, as a crash would, without handing off leadership. */
  void stop(String id) {
    KeelServer s = servers.remove(id);
    if (s != null) {
      s.closeWithoutHandoff();
    }
  }

  /** Stops a node gracefully: a leader hands off leadership first. */
  void shutdown(String id) {
    KeelServer s = servers.remove(id);
    if (s != null) {
      s.close();
    }
  }

  String url(String id) {
    return (httpTls.containsKey(id) ? "https" : "http") + "://127.0.0.1:" + ports.get(id)[1];
  }

  KeelServer awaitLeader() throws InterruptedException {
    long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
    while (System.nanoTime() < deadline) {
      for (KeelServer s : servers.values()) {
        if (s.loop().status().role() == RaftNode.Role.LEADER) {
          return s;
        }
      }
      Thread.sleep(10);
    }
    throw new AssertionError("no leader elected");
  }

  String leaderId() throws InterruptedException {
    return awaitLeader().loop().status().id();
  }

  @Override
  public void close() {
    for (String id : new ArrayList<>(servers.keySet())) {
      stop(id);
    }
    proxies.values().forEach(PartitionProxy::close);
  }
}
