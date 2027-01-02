package io.github.laiwf94.keel.server;

import io.github.laiwf94.keel.kv.KvMachine;
import io.github.laiwf94.keel.kv.WatchHub;
import io.github.laiwf94.keel.net.ClusterId;
import io.github.laiwf94.keel.net.PeerTransport;
import io.github.laiwf94.keel.net.Tls;
import io.github.laiwf94.keel.obs.Log;
import io.github.laiwf94.keel.obs.Metrics;
import io.github.laiwf94.keel.raft.Configuration;
import io.github.laiwf94.keel.raft.Feature;
import io.github.laiwf94.keel.raft.Member;
import io.github.laiwf94.keel.raft.RaftNode;
import io.github.laiwf94.keel.raft.RaftOptions;
import io.github.laiwf94.keel.storage.DataFiles;
import io.github.laiwf94.keel.storage.DiskWatermark;
import io.github.laiwf94.keel.storage.FileStorage;
import io.github.laiwf94.keel.storage.StorageException;
import java.io.IOException;
import java.io.PrintStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLContext;

/** One keel node: storage, peer transport, event loop and HTTP API wired together. */
public final class KeelServer implements AutoCloseable {
  /**
   * Everything a node needs to start.
   *
   * @param initial the cluster's first configuration, identical on every founding node; {@link
   *     Configuration#EMPTY} for a node that will be added to a running cluster
   * @param clusterName a founding node generates the cluster id from this name, the initial
   *     configuration and the secret when it first starts with an empty data directory
   * @param clusterId the cluster id the data directory must belong to. A directory bound to another
   *     cluster is refused at startup; an empty one is bound to this id. Empty to accept whatever
   *     the directory holds, or, for a node that joins, the id of its first peer.
   * @param secret shared by all nodes; peers prove they know it before any message is accepted
   * @param nextSecret the secret the cluster is rotating to, if a rotation is under way. The node
   *     accepts peers that know either secret and prefers the current one.
   * @param peerTls the certificate, key and CA for mutual TLS between peers; empty for plain TCP
   * @param httpTls the certificate and key the client API presents over HTTPS; empty for plain
   *     HTTP. Its CA file is not used: clients are not asked for certificates.
   * @param tlsReloadInterval how often the TLS files are checked for changes; zero to check only
   *     when {@link KeelServer#reloadTls()} is called
   * @param rateLimits requests a second allowed per client address and per token on the client API
   * @param diskMarks how full the data directory's volume may get before new writes are refused
   *     with 507, and how far it must drain before they are taken again
   * @param join for a node started outside the cluster, how it asks to be let in; empty for a
   *     founding node, or one an operator adds with {@code POST /v1/members}
   * @param maxFeatureVersion the highest {@linkplain Feature feature version} this node reports and
   *     accepts; {@link Feature#LATEST} unless the cluster is to be held at an older version
   */
  public record Config(
      String id,
      Path dataDir,
      InetSocketAddress peerBind,
      InetSocketAddress httpBind,
      Configuration initial,
      String clusterName,
      Optional<String> clusterId,
      String secret,
      Optional<String> nextSecret,
      Optional<Tls.Files> peerTls,
      Optional<Tls.Files> httpTls,
      Duration tlsReloadInterval,
      Optional<String> clientToken,
      Optional<String> adminToken,
      RaftOptions raft,
      NodeLoop.Settings loop,
      long snapshotEvery,
      Duration requestTimeout,
      long sessionTimeoutMs,
      int maxSessions,
      Log.Level logLevel,
      Watches watches,
      RateLimiter.Limits rateLimits,
      DiskWatermark.Marks diskMarks,
      Optional<Join> join,
      int maxFeatureVersion) {
    public Config {
      Feature.validate(maxFeatureVersion);
    }
  }

  /**
   * How a node that starts outside the cluster joins it through {@code POST /v1/join}.
   *
   * @param endpoints client API URLs of one or more nodes of the cluster; any of them will do
   * @param peerAddress host:port the cluster's nodes reach this node's peer port at
   * @param clientAddress host:port clients reach this node's API at
   * @param adminToken the cluster's admin token, which {@code POST /v1/join} needs
   * @param tlsCa the CA to trust for {@code https://} endpoints; empty for {@code http://}
   */
  public record Join(
      List<URI> endpoints,
      String peerAddress,
      String clientAddress,
      String adminToken,
      Optional<Path> tlsCa) {
    public Join {
      endpoints = List.copyOf(endpoints);
      if (endpoints.isEmpty()) {
        throw new IllegalArgumentException("a join needs at least one endpoint");
      }
    }
  }

  /**
   * Settings for watches.
   *
   * @param progress how long a watch stream goes without a line before it sends an empty one
   * @param historyChanges changes the watch history holds at most
   * @param historyBytes key and value bytes the watch history holds at most
   */
  public record Watches(Duration progress, int historyChanges, long historyBytes) {
    public static final Watches DEFAULTS =
        new Watches(
            HttpApi.DEFAULT_WATCH_PROGRESS,
            WatchHub.DEFAULT_MAX_CHANGES,
            WatchHub.DEFAULT_MAX_BYTES);
  }

  private final FileStorage storage;
  private final DataFiles values;
  private final PeerTransport transport;
  private final NodeLoop loop;
  private final HttpApi http;
  private final Optional<TlsReloader> tlsReloader;
  private final Optional<Joiner> joiner;
  private final TtlSweeper sweeper;
  private final FeatureGate featureGate;
  private final Log log;
  private final Duration handoffTimeout;
  private boolean closed;

  /**
   * The directory under the data directory that holds the state machine's values, in data files
   * that are rebuilt from the snapshot and the log on every start.
   */
  static final String VALUES_DIR = "values";

  /** How often a leader checks for keys whose TTL has run out. */
  static final Duration TTL_SWEEP_INTERVAL = Duration.ofMillis(100);

  /** How often a leader checks whether every member supports a higher feature version. */
  static final Duration FEATURE_CHECK_INTERVAL = Duration.ofMillis(500);

  private KeelServer(
      FileStorage storage,
      DataFiles values,
      PeerTransport transport,
      NodeLoop loop,
      HttpApi http,
      Optional<TlsReloader> tlsReloader,
      Optional<Joiner> joiner,
      TtlSweeper sweeper,
      FeatureGate featureGate,
      Log log,
      Duration handoffTimeout) {
    this.storage = storage;
    this.values = values;
    this.transport = transport;
    this.loop = loop;
    this.http = http;
    this.tlsReloader = tlsReloader;
    this.joiner = joiner;
    this.sweeper = sweeper;
    this.featureGate = featureGate;
    this.log = log;
    this.handoffTimeout = handoffTimeout;
  }

  /**
   * How long a leader that is shutting down waits for another voter to take over: the transfer
   * gives up after at most two election timeouts (one to catch the target up, one for its
   * election), and the new leader announces itself with its first heartbeat, so two of the longest
   * election timeouts is ample.
   */
  static Duration handoffTimeout(RaftOptions raft, NodeLoop.Settings loop) {
    return Duration.ofMillis(4L * raft.electionTicks() * loop.tickMs());
  }

  /** The node's cluster secrets as bytes: the current one, then the next one if there is one. */
  static List<byte[]> secrets(Config c) {
    List<byte[]> secrets = new ArrayList<>(2);
    secrets.add(c.secret().getBytes(StandardCharsets.UTF_8));
    c.nextSecret().ifPresent(n -> secrets.add(n.getBytes(StandardCharsets.UTF_8)));
    return secrets;
  }

  /**
   * The node's cluster id: the one in the data directory, else the configured one, else on a
   * founding node the one generated from the cluster name, the initial configuration and the
   * current secret. A node that joins with none of these is unbound until its first peer handshake,
   * which stores the peer's id in the directory.
   *
   * <p>A configured id is checked against the directory here, and bound to an empty directory. A
   * generated id is only returned: {@link #storeGenerated} stores it once the node has bound its
   * ports, so a first start that fails, say on a port in use, leaves no id behind that the next
   * start, perhaps with corrected members, would be stuck with.
   *
   * @throws FileStorage.ClusterMismatchException if the directory belongs to another cluster
   */
  static ClusterId clusterId(Config c, FileStorage storage) {
    c.clusterId().ifPresent(storage::bindCluster);
    Optional<String> id = storage.clusterId();
    if (id.isEmpty() && !c.initial().isEmpty()) {
      id = Optional.of(ClusterId.derive(c.clusterName(), c.initial(), secrets(c).get(0)));
    }
    return ClusterId.of(
        id,
        adopted -> {
          try {
            storage.bindCluster(adopted);
          } catch (StorageException e) {
            throw new IOException(e.getMessage(), e);
          }
        });
  }

  /** Stores a generated cluster id in a directory that has none; see {@link #clusterId}. */
  static void storeGenerated(ClusterId cluster, FileStorage storage) {
    if (storage.clusterId().isEmpty()) {
      cluster.get().ifPresent(storage::bindCluster);
    }
  }

  /** What the data directory holds and the space left on its volume, on {@code /metrics}. */
  static void storageMetrics(Metrics metrics, FileStorage storage, Path dir, Log log) {
    metrics.gauge(
        "keel_storage_log_segments", "Log segment files in use.", () -> storage.stats().segments());
    metrics.gauge(
        "keel_storage_log_bytes", "Bytes the log segments take.", () -> storage.stats().logBytes());
    metrics.counter(
        "keel_storage_segments_compacted_total",
        "Log segment files dropped by compaction since start.",
        () -> storage.stats().segmentsCompacted());
    metrics.gauge(
        "keel_storage_segments_pending_deletion",
        "Dropped segment files not yet deleted from disk.",
        storage::pendingDeletions);
    metrics.counter(
        "keel_storage_log_rewrites_total",
        "Times the log was replaced wholesale since start, after a snapshot it did not reach.",
        () -> storage.stats().logRewrites());
    metrics.counter(
        "keel_storage_fsyncs_total",
        "fsync calls on files and directories since start.",
        () -> storage.stats().fsyncs());
    FileStore volume;
    try {
      volume = Files.getFileStore(dir);
    } catch (IOException e) {
      log.warn("disk_metrics_unavailable", "dir", dir, "error", e.toString());
      return;
    }
    metrics.gauge(
        "keel_storage_disk_free_bytes",
        "Bytes this process may still write on the data directory's volume.",
        () -> diskSpace(volume, true, log));
    metrics.gauge(
        "keel_storage_disk_total_bytes",
        "Size of the data directory's volume.",
        () -> diskSpace(volume, false, log));
  }

  private static void dataFileMetrics(Metrics metrics, DataFiles values) {
    metrics.gauge(
        "keel_storage_data_files",
        "Data files holding the state machine's values.",
        values::fileCount);
    metrics.gauge(
        "keel_storage_data_file_bytes",
        "Bytes in the data files, live and dead.",
        values::diskBytes);
    metrics.gauge(
        "keel_storage_data_live_bytes",
        "Bytes of the records in the data files that hold current values.",
        values::liveBytes);
  }

  private static double diskSpace(FileStore volume, boolean usable, Log log) {
    try {
      return usable ? volume.getUsableSpace() : volume.getTotalSpace();
    } catch (IOException e) {
      log.warnLimited("disk_space", 60_000, "disk_space_unavailable", "error", e.toString());
      return Double.NaN;
    }
  }

  /** Opens storage, binds both ports and starts serving. */
  public static KeelServer start(Config c, PrintStream logOut, Runnable onFatal)
      throws IOException {
    Log log = new Log(c.id(), logOut, Clock.systemUTC(), c.logLevel());
    Metrics metrics = new Metrics();
    // Bad certificate files stop the node before it touches its data directory.
    Optional<Tls> peerTls =
        c.peerTls().isPresent() ? Optional.of(Tls.load(c.peerTls().get())) : Optional.empty();
    Optional<Tls> httpTls =
        c.httpTls().equals(c.peerTls())
            ? peerTls
            : c.httpTls().isPresent() ? Optional.of(Tls.load(c.httpTls().get())) : Optional.empty();
    List<Tls> identities = new ArrayList<>();
    peerTls.ifPresent(identities::add);
    httpTls.ifPresent(identities::add);
    Optional<TlsReloader> reloader =
        identities.isEmpty()
            ? Optional.empty()
            : Optional.of(
                new TlsReloader(
                    TlsReloader.distinct(identities),
                    c.tlsReloadInterval(),
                    log,
                    Clock.systemUTC()));
    reloader.ifPresent(
        r -> {
          metrics.counter(
              "keel_tls_reloads_total",
              "TLS identities switched to new certificate files.",
              r::reloads);
          metrics.counter(
              "keel_tls_reload_failures_total",
              "Checks that found TLS files that could not be used; the old ones stay in use.",
              r::failures);
          metrics.gauge(
              "keel_tls_cert_expiry_seconds",
              "Seconds until the first TLS certificate in use expires.",
              r::secondsToExpiry);
        });
    FileStorage storage = new FileStorage(c.dataDir());
    ClusterId cluster;
    try {
      cluster = clusterId(c, storage);
    } catch (RuntimeException e) {
      storage.close();
      throw e;
    }
    storageMetrics(metrics, storage, c.dataDir(), log);
    DataFiles values;
    try {
      values =
          DataFiles.open(
              c.dataDir().resolve(VALUES_DIR), DataFiles.Options.DEFAULTS, KvMachine.KEY_ORDER);
    } catch (RuntimeException e) {
      storage.close();
      throw e;
    }
    dataFileMetrics(metrics, values);
    AtomicReference<NodeLoop> loopRef = new AtomicReference<>();
    // Peer addresses a joining node learns from the cluster before its log holds a configuration.
    Map<String, String> peerHints = new ConcurrentHashMap<>();
    PeerTransport transport = null;
    NodeLoop loop = null;
    try {
      transport =
          new PeerTransport(
              c.id(),
              cluster,
              secrets(c),
              c.peerBind(),
              peer ->
                  loopRef
                      .get()
                      .status()
                      .config()
                      .member(peer)
                      .map(Member::peerAddress)
                      .or(() -> Optional.ofNullable(peerHints.get(peer)))
                      .map(KeelServer::address),
              m -> loopRef.get().receive(m),
              PeerTransport.Options.DEFAULTS,
              peerTls);
      PeerTransport t = transport;
      metrics.counter("keel_peer_sent_total", "Messages sent to peers.", t::sentCount);
      metrics.counter(
          "keel_peer_dropped_total", "Messages dropped on the way out.", t::droppedCount);
      metrics.counter(
          "keel_peer_received_total", "Messages received from peers.", t::receivedCount);
      metrics.counter(
          "keel_peer_rejected_total", "Peer connections or frames refused.", t::rejectedCount);
      metrics.counter(
          "keel_peer_next_secret_handshakes_total",
          "Peer handshakes keyed by the next cluster secret because the peer lacked the current one.",
          t::nextSecretSessionCount);
      metrics.counter(
          "keel_peer_cluster_mismatch_total",
          "Peer handshakes refused because the other node belongs to a different cluster.",
          t::clusterMismatchCount);
      metrics.gauges(
          "keel_peer_protocol_version",
          "Peer protocol version negotiated on this node's connection to each peer.",
          "peer",
          t::protocolVersions);
      KvMachine kv =
          new KvMachine(
              c.sessionTimeoutMs(),
              c.maxSessions(),
              new WatchHub(c.watches().historyChanges(), c.watches().historyBytes()),
              c.maxFeatureVersion(),
              values);
      loop =
          new NodeLoop(
              c.id(),
              c.initial(),
              c.raft(),
              storage,
              kv,
              t::send,
              c.snapshotEvery(),
              c.loop(),
              log,
              metrics,
              onFatal);
      loop.supportFeatures(c.maxFeatureVersion());
      loopRef.set(loop);
      HttpApi http =
          new HttpApi(
              c.httpBind(),
              httpTls,
              loop,
              t::clusterId,
              kv,
              metrics,
              log,
              new HttpApi.Options(
                  c.clientToken(),
                  c.adminToken(),
                  c.requestTimeout(),
                  handoffTimeout(c.raft(), c.loop()),
                  Clock.systemUTC(),
                  c.watches().progress(),
                  c.rateLimits(),
                  DiskWatermark.forDirectory(c.dataDir(), c.diskMarks(), log)));
      TtlSweeper sweeper =
          new TtlSweeper(loop, kv, Clock.systemUTC(), TTL_SWEEP_INTERVAL, log, metrics);
      FeatureGate featureGate =
          new FeatureGate(loop, kv, Clock.systemUTC(), FEATURE_CHECK_INTERVAL, log, metrics);
      if (storage.tornBytesDropped() > 0) {
        log.warn("torn_tail", "bytes_dropped", storage.tornBytesDropped());
      }
      Optional<Joiner> joiner = Optional.empty();
      if (c.join().isPresent()) {
        if (Joiner.needed(c.id(), loop.status().config())) {
          Join j = c.join().get();
          Optional<SSLContext> trust =
              j.tlsCa().isPresent() ? Optional.of(Tls.trusting(j.tlsCa().get())) : Optional.empty();
          joiner =
              Optional.of(
                  new Joiner(j, c.id(), c.maxFeatureVersion(), loop, log, trust, peerHints));
        } else if (loop.status().config().member(c.id()).isEmpty()) {
          log.warn("not_rejoining", "reason", "this node was removed from the cluster");
        }
      }
      // Both ports are bound and nothing has been sent or accepted yet.
      storeGenerated(cluster, storage);
      transport.start();
      loop.start();
      http.start();
      sweeper.start();
      featureGate.start();
      reloader.ifPresent(TlsReloader::start);
      joiner.ifPresent(Joiner::start);
      log.info(
          "listening",
          "peer_port",
          transport.port(),
          "http_port",
          http.port(),
          "http_scheme",
          http.scheme(),
          "members",
          loop.status().config().ids(),
          "cluster_id",
          cluster);
      return new KeelServer(
          storage,
          values,
          transport,
          loop,
          http,
          reloader,
          joiner,
          sweeper,
          featureGate,
          log,
          handoffTimeout(c.raft(), c.loop()));
    } catch (IOException | RuntimeException e) {
      if (loop != null) {
        loop.close();
      }
      if (transport != null) {
        transport.close();
      }
      values.close();
      storage.close();
      throw e;
    }
  }

  /** Parses {@code host:port} or {@code [v6]:port}. */
  static InetSocketAddress address(String hostPort) {
    int colon = hostPort.lastIndexOf(':');
    if (colon <= 0 || colon == hostPort.length() - 1) {
      throw new IllegalArgumentException("expected host:port, got " + hostPort);
    }
    String host = hostPort.substring(0, colon);
    if (host.startsWith("[") && host.endsWith("]")) {
      host = host.substring(1, host.length() - 1);
    }
    int port;
    try {
      port = Integer.parseInt(hostPort.substring(colon + 1));
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException("bad port in " + hostPort, e);
    }
    return new InetSocketAddress(host, port);
  }

  public int httpPort() {
    return http.port();
  }

  public int peerPort() {
    return transport.port();
  }

  public NodeLoop loop() {
    return loop;
  }

  /**
   * Asks for the TLS certificate, key and CA files to be read again now (the command line calls
   * this on SIGHUP). New connections use the new files if they are valid; open connections are
   * kept. Does nothing on a node without TLS.
   */
  public void reloadTls() {
    tlsReloader.ifPresent(TlsReloader::trigger);
  }

  /** The peer transport, for tests. */
  PeerTransport transport() {
    return transport;
  }

  /** The joiner, for tests: present while a node started with a join has not been let in. */
  Optional<Joiner> joiner() {
    return joiner;
  }

  /** The TLS reloader, for tests. */
  Optional<TlsReloader> tlsReloader() {
    return tlsReloader;
  }

  /**
   * Stops the node gracefully: a leader first hands leadership to the most caught-up voter, while
   * both ports stay open so the handoff can finish and clients are pointed at the new leader, then
   * everything closes. A leader that cannot hand off (it is the only voter, or no voter takes over
   * in time) closes anyway and the others elect a leader after an election timeout, as after a
   * crash.
   */
  @Override
  public synchronized void close() {
    if (!closed) {
      handOff();
    }
    closeWithoutHandoff();
  }

  /** Stops the node at once, leaving any leadership to be won in an election. */
  public synchronized void closeWithoutHandoff() {
    if (closed) {
      return;
    }
    closed = true;
    log.info("stopping");
    joiner.ifPresent(Joiner::close);
    tlsReloader.ifPresent(TlsReloader::close);
    sweeper.close();
    featureGate.close();
    http.close();
    transport.close();
    loop.close();
    values.close();
    storage.close();
  }

  /** Hands leadership to another voter if this node leads; returns how that went. */
  public Optional<TransferOutcome> handOff() {
    if (loop.status().role() != RaftNode.Role.LEADER) {
      return Optional.empty();
    }
    long start = System.nanoTime();
    TransferOutcome o;
    try {
      o =
          loop.transferLeadership(Optional.empty(), handoffTimeout)
              .get(handoffTimeout.toMillis() + 1_000, TimeUnit.MILLISECONDS);
    } catch (TimeoutException e) {
      o = new TransferOutcome.Failed("the event loop did not answer in time");
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      o = new TransferOutcome.Failed("interrupted");
    } catch (ExecutionException e) {
      o = new TransferOutcome.Failed(e.getCause().toString());
    }
    long ms = (System.nanoTime() - start) / 1_000_000;
    if (o instanceof TransferOutcome.Transferred t) {
      log.info("handoff", "leader", t.leader(), "term", t.term(), "ms", ms);
    } else {
      log.warn("handoff_failed", "outcome", o, "ms", ms);
    }
    return Optional.of(o);
  }
}
