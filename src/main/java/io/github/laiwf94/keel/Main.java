package io.github.laiwf94.keel;

import io.github.laiwf94.keel.client.KeelClient;
import io.github.laiwf94.keel.client.KeelException;
import io.github.laiwf94.keel.client.KeyValue;
import io.github.laiwf94.keel.client.Page;
import io.github.laiwf94.keel.client.Scan;
import io.github.laiwf94.keel.client.Txn;
import io.github.laiwf94.keel.client.TxnResult;
import io.github.laiwf94.keel.client.Watch;
import io.github.laiwf94.keel.codec.CodecException;
import io.github.laiwf94.keel.kv.KvMachine;
import io.github.laiwf94.keel.net.ClusterId;
import io.github.laiwf94.keel.net.Tls;
import io.github.laiwf94.keel.obs.Log;
import io.github.laiwf94.keel.raft.Configuration;
import io.github.laiwf94.keel.raft.Feature;
import io.github.laiwf94.keel.raft.Member;
import io.github.laiwf94.keel.raft.RaftOptions;
import io.github.laiwf94.keel.server.KeelServer;
import io.github.laiwf94.keel.server.NodeLoop;
import io.github.laiwf94.keel.server.RateLimiter;
import io.github.laiwf94.keel.server.Restore;
import io.github.laiwf94.keel.storage.Backup;
import io.github.laiwf94.keel.storage.DiskWatermark;
import io.github.laiwf94.keel.storage.StorageException;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import javax.net.ssl.SSLContext;

/** The {@code keel} command line: run a node, or talk to a cluster. */
public final class Main {
  static final String USAGE =
      """
      usage: keel <command> [options]

        server                     run a node (options or KEEL_* environment variables):
                                   --members id@peer@client,... on every founding node, or
                                   --bootstrap for a cluster of this node alone, or
                                   --join http://h:p,... --admin-token T to join a running one
                                   (--advertise-peer, --advertise-client: where others reach it)
                                   --client-rate N, --token-rate N: requests a second allowed
                                   per client address and per token, 429 beyond them
                                   (--client-burst, --token-burst: one second's worth by default)
                                   --slow-follower-after 2s: when a leader calls a follower slow
                                   --ready-max-apply-lag 1000: unapplied entries /readyz allows
                                   --disk-high-mark 95%, --disk-low-mark 90%: refuse puts with
                                   507 once the data volume is past the high mark, until it is
                                   under the low one; a share in use or bytes left (2g); off
                                   --max-feature-version N: hold the cluster at feature version
                                   N or below, to keep a rollback to an older release possible
        put <key> <value>          write a value (--ttl 30s to make it expire)
        get <key>                  read a value (--consistency linearizable|lease|stale)
        delete <key>               delete a key
        scan                       list keys in order, one "key<TAB>value" line each
                                   (--prefix P, --start K, --end K, --limit N, --keys-only,
                                   --consistency)
        txn <clause>...            apply writes together if every condition holds; clauses:
                                     if <key> version|value =|!=|<|> <operand>
                                     put <key> <value>    put-ttl <key> <value> <ttl>
                                     delete <key>
        watch <key> | watch --prefix P
                                   print changes as "version put|delete key [value]" lines,
                                   resuming after a lost node (--from VERSION, --count N)
        status                     show the node's view of the cluster as JSON
        members [list]             list the members as JSON
        members add <id> <peer> <client> | members remove <id>
                                   add a server as a learner, or remove a member
        transfer                   hand leadership to --to ID, or to the most caught-up voter
        backup <file>              stream a backup of the live cluster from any node into a new
                                   file, written only once it is whole and its SHA-256 checks
        check-backup <file>        check a backup as restore would take it, writing nothing:
                                   its SHA-256, manifest and the keys it holds (--sha256 HEX
                                   to match a recorded checksum, --max-age D to refuse an old
                                   one, --session-timeout, --max-sessions)
        restore <backup-file>      write a data directory for a new single-node cluster from a
                                   backup (--id, --members with this one node, --data, optional
                                   --cluster-id, --session-timeout, --max-sessions)
        load                       write unique keys and record every acknowledged write
                                   (--duration, --clients, --out, --prefix, --stop-file)
        verify                     read back every write recorded by load
        bench                      measure throughput and latency (--workloads write,read-linearizable,read-lease)
                                   (--clients, --keys, --value-size, --warmup, --duration, --json FILE,
                                   --spread to start client i at endpoint i modulo their number)
        bench-baseline <run.json>  the medians over the rounds of a bench/linux/run.sh run, as a
                                   baseline (--out FILE, --note TEXT)
        bench-compare <baseline.json> <run.json>
                                   flag every number more than --threshold percent (5) worse than
                                   the baseline; exit 1 if any is (--ignore-setup to compare runs
                                   from another machine or with other settings)

      client options: --endpoints http://h:p,...  --token T  (or KEEL_ENDPOINTS, KEEL_TOKEN)
                      --admin-token T  for members add|remove, transfer and backup
                                       (KEEL_ADMIN_TOKEN)
                      --tls-ca ca.crt  trust only this CA for https:// endpoints (KEEL_TLS_CA)
                      --timeout D, --retry-for D  per attempt and in all (2s and 10s; 30s and
                                       60s for transfer and backup)
      """;

  /** Command-line problems: printed with the usage and exit code 2. */
  static final class UsageException extends Exception {
    private static final long serialVersionUID = 1L;

    UsageException(String message) {
      super(message);
    }
  }

  /** Parsed {@code --flag value} options with environment fallbacks. */
  static final class Args {
    final List<String> positional = new ArrayList<>();
    final Map<String, String> flags = new HashMap<>();
    final Map<String, String> env;

    Args(String[] argv, int from, Map<String, String> env) throws UsageException {
      this.env = env;
      for (int i = from; i < argv.length; i++) {
        String a = argv[i];
        if (a.startsWith("--")) {
          String name = a.substring(2);
          if (name.equals("bootstrap")
              || name.equals("keys-only")
              || name.equals("ignore-setup")
              || name.equals("spread")) {
            flags.put(name, "true");
            continue;
          }
          if (i + 1 >= argv.length) {
            throw new UsageException("--" + name + " needs a value");
          }
          flags.put(name, argv[++i]);
        } else {
          positional.add(a);
        }
      }
    }

    Optional<String> get(String flag) {
      String v = flags.get(flag);
      if (v == null) {
        v = env.get("KEEL_" + flag.toUpperCase(Locale.ROOT).replace('-', '_'));
      }
      return Optional.ofNullable(v).filter(s -> !s.isEmpty());
    }

    String get(String flag, String fallback) {
      return get(flag).orElse(fallback);
    }

    String require(String flag) throws UsageException {
      return get(flag).orElseThrow(() -> new UsageException("--" + flag + " is required"));
    }

    int integer(String flag, int fallback) throws UsageException {
      String v = get(flag, Integer.toString(fallback));
      try {
        return Integer.parseInt(v);
      } catch (NumberFormatException e) {
        throw new UsageException("--" + flag + " must be an integer");
      }
    }

    Duration duration(String flag, String fallback) throws UsageException {
      return parseDuration(get(flag, fallback), flag);
    }
  }

  private Main() {}

  public static void main(String[] argv) {
    int code = run(argv, System.getenv(), System.out, System.err);
    if (code != 0) {
      System.exit(code);
    }
  }

  static int run(String[] argv, Map<String, String> env, PrintStream out, PrintStream err) {
    if (argv.length == 0) {
      err.print(USAGE);
      return 2;
    }
    try {
      Args a = new Args(argv, 1, env);
      return switch (argv[0]) {
        case "server" -> server(a, out);
        case "put", "get", "delete", "status", "members", "scan", "txn", "watch", "transfer" ->
            client(argv[0], a, out, err);
        case "backup" -> backup(a, out);
        case "restore" -> restore(a, out);
        case "check-backup" -> checkBackup(a, out);
        case "load" -> Workloads.load(a, out);
        case "verify" -> Workloads.verify(a, out);
        case "bench" -> Workloads.bench(a, out);
        case "bench-baseline" -> Workloads.benchBaseline(a, out);
        case "bench-compare" -> Workloads.benchCompare(a, out, err);
        default -> throw new UsageException("unknown command " + argv[0]);
      };
    } catch (UsageException e) {
      err.println("keel: " + e.getMessage());
      err.print(USAGE);
      return 2;
    } catch (StorageException e) {
      // A data directory that is in use, corrupt or bound to another cluster.
      err.println("keel: " + e.getMessage());
      return 1;
    } catch (KeelException e) {
      err.println("keel: " + e.getMessage() + (e.outcomeUnknown() ? " (outcome unknown)" : ""));
      return 1;
    } catch (IOException e) {
      err.println("keel: " + e.getMessage());
      return 1;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return 130;
    }
  }

  static Duration parseDuration(String s, String flag) throws UsageException {
    try {
      if (s.endsWith("ms")) {
        return Duration.ofMillis(Long.parseLong(s.substring(0, s.length() - 2)));
      }
      long n = Long.parseLong(s.substring(0, s.length() - 1));
      return switch (s.charAt(s.length() - 1)) {
        case 's' -> Duration.ofSeconds(n);
        case 'm' -> Duration.ofMinutes(n);
        case 'h' -> Duration.ofHours(n);
        default -> throw new NumberFormatException();
      };
    } catch (NumberFormatException | StringIndexOutOfBoundsException e) {
      throw new UsageException("--" + flag + " must look like 500ms, 10s, 5m or 1h");
    }
  }

  /** Parses {@code id@peerHost:port@clientHost:port,...} into a configuration of voters. */
  static Configuration parseMembers(String spec) throws UsageException {
    List<Member> ms = new ArrayList<>();
    for (String part : spec.split(",", -1)) {
      String[] f = part.trim().split("@", -1);
      if (f.length != 3) {
        throw new UsageException("member must be id@peer-host:port@client-host:port: " + part);
      }
      try {
        ms.add(new Member(f[0], f[1], f[2], true));
      } catch (IllegalArgumentException e) {
        throw new UsageException(e.getMessage());
      }
    }
    try {
      return new Configuration(ms);
    } catch (IllegalArgumentException e) {
      throw new UsageException(e.getMessage());
    }
  }

  static InetSocketAddress bind(String hostPort, String flag) throws UsageException {
    int colon = hostPort.lastIndexOf(':');
    try {
      return new InetSocketAddress(
          hostPort.substring(0, colon), Integer.parseInt(hostPort.substring(colon + 1)));
    } catch (RuntimeException e) {
      throw new UsageException("--" + flag + " must be host:port");
    }
  }

  static KeelServer.Config serverConfig(Args a) throws UsageException, IOException {
    String id = a.require("id");
    try {
      Member.validateId(id);
    } catch (IllegalArgumentException e) {
      throw new UsageException(e.getMessage());
    }
    boolean bootstrap = Boolean.parseBoolean(a.get("bootstrap", "false"));
    Optional<String> joinSpec = a.get("join");
    Optional<String> membersSpec = a.get("members");
    if ((bootstrap ? 1 : 0) + (joinSpec.isPresent() ? 1 : 0) + (membersSpec.isPresent() ? 1 : 0)
        != 1) {
      throw new UsageException(
          "give exactly one of --members (every founding node), --bootstrap (a cluster of this"
              + " node alone) or --join URL,... (join a running cluster)");
    }
    InetSocketAddress peerBind = bind(a.get("peer-bind", "0.0.0.0:7000"), "peer-bind");
    InetSocketAddress httpBind = bind(a.get("http-bind", "0.0.0.0:8080"), "http-bind");
    Configuration initial = Configuration.EMPTY;
    Optional<KeelServer.Join> join = Optional.empty();
    if (membersSpec.isPresent()) {
      initial = parseMembers(membersSpec.get());
      if (!initial.contains(id)) {
        throw new UsageException("--members must include this node (" + id + ")");
      }
    } else {
      String peer = advertised(a, "advertise-peer", "peer-bind", "0.0.0.0:7000");
      String client = advertised(a, "advertise-client", "http-bind", "0.0.0.0:8080");
      Member self;
      try {
        self = new Member(id, peer, client, true);
      } catch (IllegalArgumentException e) {
        throw new UsageException(e.getMessage());
      }
      if (bootstrap) {
        initial = new Configuration(List.of(self));
      } else {
        List<URI> endpoints = endpoints(joinSpec.get(), "join");
        Optional<String> adminToken = a.get("admin-token");
        if (adminToken.isEmpty()) {
          throw new UsageException("--join needs --admin-token, the cluster's admin token");
        }
        boolean https = "https".equals(endpoints.get(0).getScheme());
        join =
            Optional.of(
                new KeelServer.Join(
                    endpoints,
                    peer,
                    client,
                    adminToken.get(),
                    https ? a.get("tls-ca").map(Path::of) : Optional.empty()));
      }
    }
    String secret = a.get("secret").orElse(null);
    if (secret == null && a.get("secret-file").isPresent()) {
      secret = Files.readString(Path.of(a.get("secret-file").get()), StandardCharsets.UTF_8).trim();
    }
    if (secret == null || secret.getBytes(StandardCharsets.UTF_8).length < 16) {
      throw new UsageException("--secret (or --secret-file) of at least 16 bytes is required");
    }
    Optional<String> nextSecret = a.get("next-secret");
    if (nextSecret.isEmpty() && a.get("next-secret-file").isPresent()) {
      nextSecret =
          Optional.of(
              Files.readString(Path.of(a.get("next-secret-file").get()), StandardCharsets.UTF_8)
                  .trim());
    }
    if (nextSecret.isPresent() && nextSecret.get().getBytes(StandardCharsets.UTF_8).length < 16) {
      throw new UsageException("--next-secret (or --next-secret-file) must be at least 16 bytes");
    }
    if (nextSecret.isPresent() && nextSecret.get().equals(secret)) {
      throw new UsageException("--next-secret must differ from --secret");
    }
    Optional<String> clusterId = a.get("cluster-id");
    if (clusterId.isPresent()) {
      try {
        ClusterId.validate(clusterId.get());
      } catch (IllegalArgumentException e) {
        throw new UsageException("--cluster-id: " + e.getMessage());
      }
    }
    Optional<Tls.Files> tls = tlsFiles(a);
    String tlsScope = a.get("tls-scope", "all");
    if (!List.of("all", "peer", "client").contains(tlsScope)) {
      throw new UsageException("--tls-scope must be all, peer or client");
    }
    if (tls.isEmpty() && a.get("tls-scope").isPresent()) {
      throw new UsageException("--tls-scope needs --tls-cert, --tls-key and --tls-ca");
    }
    Optional<Tls.Files> peerTls = tlsScope.equals("client") ? Optional.empty() : tls;
    Optional<Tls.Files> httpTls = tlsScope.equals("peer") ? Optional.empty() : tls;
    Duration tlsReloadInterval = a.duration("tls-reload-interval", "1s");
    if (tlsReloadInterval.isNegative()) {
      throw new UsageException("--tls-reload-interval must not be negative");
    }
    int tickMs = a.integer("tick-ms", 25);
    int electionTicks = a.integer("election-ticks", 10);
    int heartbeatTicks = a.integer("heartbeat-ticks", 2);
    RaftOptions raft;
    try {
      raft = new RaftOptions(electionTicks, heartbeatTicks, 512, 1 << 20, 8192, 2);
    } catch (IllegalArgumentException e) {
      throw new UsageException(e.getMessage());
    }
    if (tickMs < 1) {
      throw new UsageException("--tick-ms must be positive");
    }
    Log.Level level;
    try {
      level = Log.Level.valueOf(a.get("log-level", "info").toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException e) {
      throw new UsageException("--log-level must be debug, info, warn or error");
    }
    return new KeelServer.Config(
        id,
        Path.of(a.get("data", "data/" + id)),
        peerBind,
        httpBind,
        initial,
        a.get("cluster-name", "keel"),
        clusterId,
        secret,
        nextSecret,
        peerTls,
        httpTls,
        tlsReloadInterval,
        a.get("client-token"),
        a.get("admin-token"),
        raft,
        loopSettings(
            tickMs,
            a.integer("max-pending-writes", NodeLoop.Settings.DEFAULT_MAX_PENDING_WRITES),
            a.duration("slow-follower-after", NodeLoop.Settings.DEFAULT_SLOW_FOLLOWER_MS + "ms"),
            a.integer("ready-max-apply-lag", (int) NodeLoop.Settings.DEFAULT_READY_MAX_APPLY_LAG)),
        a.integer("snapshot-every", 10_000),
        a.duration("request-timeout", "5s"),
        a.duration("session-timeout", "10m").toMillis(),
        a.integer("max-sessions", 100_000),
        level,
        KeelServer.Watches.DEFAULTS,
        new RateLimiter.Limits(rate(a, "client"), rate(a, "token")),
        diskMarks(a),
        join,
        maxFeatureVersion(a));
  }

  /**
   * {@code --max-feature-version}: the highest cluster feature version this node reports. Set on
   * any node, it holds the whole cluster at that version, which keeps a rollback to the release
   * that wrote it possible.
   */
  static int maxFeatureVersion(Args a) throws UsageException {
    int v = a.integer("max-feature-version", Feature.LATEST);
    if (v < Feature.BASE.version() || v > Feature.LATEST) {
      throw new UsageException(
          "--max-feature-version must be "
              + Feature.BASE.version()
              + " to "
              + Feature.LATEST
              + " in this release");
    }
    return v;
  }

  /**
   * The address other nodes or clients reach a bound port at: {@code --advertise-peer} or {@code
   * --advertise-client}, else the bind address itself unless it listens on every address.
   */
  static String advertised(Args a, String flag, String bindFlag, String bindDefault)
      throws UsageException {
    Optional<String> v = a.get(flag);
    if (v.isPresent()) {
      bind(v.get(), flag);
      return v.get();
    }
    String spec = a.get(bindFlag, bindDefault);
    InetSocketAddress bound = bind(spec, bindFlag);
    if (bound.getAddress() == null || bound.getAddress().isAnyLocalAddress()) {
      throw new UsageException(
          "--" + flag + " is needed: --" + bindFlag + " does not name one address to advertise");
    }
    return spec;
  }

  /** Parses a comma-separated list of {@code http://} or {@code https://} base URLs. */
  static List<URI> endpoints(String spec, String flag) throws UsageException {
    List<URI> out = new ArrayList<>();
    for (String part : spec.split(",", -1)) {
      URI u;
      try {
        u = URI.create(part.trim());
      } catch (IllegalArgumentException e) {
        throw new UsageException("--" + flag + ": not a URL: " + part);
      }
      if (!("http".equals(u.getScheme()) || "https".equals(u.getScheme()))
          || u.getRawAuthority() == null) {
        throw new UsageException("--" + flag + ": expected http://host:port, got " + part);
      }
      out.add(u);
    }
    if (out.stream().map(URI::getScheme).distinct().count() != 1) {
      throw new UsageException("--" + flag + ": endpoints must be all http:// or all https://");
    }
    return out;
  }

  /**
   * {@code --disk-high-mark} and {@code --disk-low-mark}: each a share of the volume in use such as
   * {@code 95%} or space left such as {@code 2g}, 95% and 90% by default. A high mark of {@code
   * off} takes writes whatever the space left.
   */
  static DiskWatermark.Marks diskMarks(Args a) throws UsageException {
    Optional<String> high = a.get("disk-high-mark");
    Optional<String> low = a.get("disk-low-mark");
    if (high.isPresent() && high.get().equalsIgnoreCase("off")) {
      if (low.isPresent()) {
        throw new UsageException("--disk-low-mark needs a --disk-high-mark other than off");
      }
      return DiskWatermark.Marks.OFF;
    }
    try {
      return DiskWatermark.Marks.of(
          high.map(DiskWatermark.Mark::parse).orElse(DiskWatermark.Marks.DEFAULTS.high()),
          low.map(DiskWatermark.Mark::parse).orElse(DiskWatermark.Marks.DEFAULTS.low()));
    } catch (IllegalArgumentException e) {
      throw new UsageException("--disk-high-mark, --disk-low-mark: " + e.getMessage());
    }
  }

  /**
   * {@code --<scope>-rate} requests a second, with bursts of {@code --<scope>-burst} or one
   * second's worth; empty without a rate.
   */
  static Optional<RateLimiter.Rate> rate(Args a, String scope) throws UsageException {
    Optional<String> rate = a.get(scope + "-rate");
    if (rate.isEmpty()) {
      if (a.get(scope + "-burst").isPresent()) {
        throw new UsageException("--" + scope + "-burst needs --" + scope + "-rate");
      }
      return Optional.empty();
    }
    double perSecond;
    try {
      perSecond = Double.parseDouble(rate.get());
    } catch (NumberFormatException e) {
      throw new UsageException("--" + scope + "-rate must be a number of requests a second");
    }
    try {
      if (a.get(scope + "-burst").isEmpty()) {
        return Optional.of(RateLimiter.Rate.perSecond(perSecond));
      }
      return Optional.of(new RateLimiter.Rate(perSecond, a.integer(scope + "-burst", 1)));
    } catch (IllegalArgumentException e) {
      throw new UsageException("--" + scope + "-rate: " + e.getMessage());
    }
  }

  private static NodeLoop.Settings loopSettings(
      int tickMs, int maxPendingWrites, Duration slowFollowerAfter, int readyMaxApplyLag)
      throws UsageException {
    if (maxPendingWrites < 1) {
      throw new UsageException("--max-pending-writes must be positive");
    }
    if (slowFollowerAfter.toMillis() < 1) {
      throw new UsageException("--slow-follower-after must be at least 1ms");
    }
    if (readyMaxApplyLag < 0) {
      throw new UsageException("--ready-max-apply-lag must not be negative");
    }
    return new NodeLoop.Settings(
        tickMs, 100_000, 4096, maxPendingWrites, slowFollowerAfter.toMillis(), readyMaxApplyLag);
  }

  /** {@code --tls-cert}, {@code --tls-key} and {@code --tls-ca}: all three, or none. */
  static Optional<Tls.Files> tlsFiles(Args a) throws UsageException {
    Optional<String> cert = a.get("tls-cert");
    Optional<String> key = a.get("tls-key");
    Optional<String> ca = a.get("tls-ca");
    if (cert.isEmpty() && key.isEmpty() && ca.isEmpty()) {
      return Optional.empty();
    }
    if (cert.isEmpty() || key.isEmpty() || ca.isEmpty()) {
      throw new UsageException("--tls-cert, --tls-key and --tls-ca must be given together");
    }
    return Optional.of(new Tls.Files(Path.of(cert.get()), Path.of(key.get()), Path.of(ca.get())));
  }

  private static int server(Args a, PrintStream out) throws UsageException, IOException {
    KeelServer.Config c = serverConfig(a);
    // Peer addresses are host names that can move (containers, rescheduled pods). The JVM caches
    // successful lookups for 30 s by default; keep that short so a moved peer is found again.
    java.security.Security.setProperty("networkaddress.cache.ttl", "5");
    CountDownLatch stopped = new CountDownLatch(1);
    // A node that cannot write to disk must stop at once rather than keep talking to peers.
    KeelServer s = KeelServer.start(c, out, () -> Runtime.getRuntime().halt(70));
    // SIGHUP rereads the TLS files at once instead of stopping the JVM, as it would by default.
    if ((c.peerTls().isPresent() || c.httpTls().isPresent()) && !Signals.onHangup(s::reloadTls)) {
      new Log(c.id(), out, java.time.Clock.systemUTC(), c.logLevel())
          .warn("sighup_unavailable", "tls_reload_interval", c.tlsReloadInterval());
    }
    Runtime.getRuntime()
        .addShutdownHook(
            new Thread(
                () -> {
                  s.close();
                  stopped.countDown();
                }));
    try {
      stopped.await();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    return 0;
  }

  /**
   * {@code keel restore <backup>}: checks a backup and writes a data directory from it for a new
   * cluster whose only member is this node, with a new cluster id. The node is then started with
   * {@code keel server} and the same {@code --id}, {@code --members} and {@code --data}.
   */
  private static int restore(Args a, PrintStream out) throws UsageException, IOException {
    if (a.positional.size() != 1) {
      throw new UsageException(
          "usage: keel restore <backup-file> --id ID --members ID@PEER@CLIENT");
    }
    Path backup = Path.of(a.positional.get(0));
    if (!Files.isRegularFile(backup)) {
      throw new IOException("no backup file " + backup);
    }
    String id = a.require("id");
    Configuration members = parseMembers(a.require("members"));
    if (members.members().size() != 1 || !members.contains(id)) {
      throw new UsageException(
          "--members must be this node ("
              + id
              + ") alone: a restore makes a single-node cluster,"
              + " and the others join it");
    }
    Optional<String> clusterId = a.get("cluster-id");
    if (clusterId.isPresent()) {
      try {
        ClusterId.validate(clusterId.get());
      } catch (IllegalArgumentException e) {
        throw new UsageException("--cluster-id: " + e.getMessage());
      }
    }
    KvMachine machine = restoreMachine(a);
    Path data = Path.of(a.get("data", "data/" + id));
    Restore.Result r;
    try {
      r = Restore.restore(backup, data, members.members().get(0), clusterId, machine);
    } catch (CodecException e) {
      throw new IOException("refusing " + backup + ": " + e.getMessage(), e);
    }
    Backup.Manifest m = r.source();
    out.println(
        "backup of cluster "
            + (m.clusterId().isEmpty() ? "(unknown)" : m.clusterId())
            + " from "
            + m.node()
            + " at index "
            + m.index()
            + " term "
            + m.term()
            + ", sha256 "
            + r.sha256());
    out.println(
        "restored "
            + machine.size()
            + " keys into "
            + data
            + " for cluster "
            + r.clusterId()
            + " with the single member "
            + id);
    out.println(
        "start it with: keel server --id "
            + id
            + " --members "
            + a.require("members")
            + " --data "
            + data
            + " --cluster-id "
            + r.clusterId()
            + " and the new cluster's --secret");
    return 0;
  }

  /**
   * An empty state machine for replaying a backup, with the session limits the backed-up cluster
   * ran with ({@code --session-timeout}, {@code --max-sessions}).
   */
  private static KvMachine restoreMachine(Args a) throws UsageException {
    long sessionTimeoutMs = a.duration("session-timeout", "10m").toMillis();
    int maxSessions = a.integer("max-sessions", 100_000);
    if (sessionTimeoutMs < 1 || maxSessions < 1) {
      throw new UsageException("--session-timeout and --max-sessions must be positive");
    }
    return new KvMachine(sessionTimeoutMs, maxSessions);
  }

  /**
   * {@code keel check-backup <file>}: reads a backup whole and replays it in memory as {@code keel
   * restore} would, writing nothing, and prints what it holds. Exits 1 if the file is cut short,
   * damaged or empty, if {@code --sha256} names another checksum, or if it was taken longer than
   * {@code --max-age} ago.
   */
  private static int checkBackup(Args a, PrintStream out) throws UsageException, IOException {
    if (a.positional.size() != 1) {
      throw new UsageException("usage: keel check-backup <file> [--sha256 HEX] [--max-age D]");
    }
    Path backup = Path.of(a.positional.get(0));
    if (!Files.isRegularFile(backup)) {
      throw new IOException("no backup file " + backup);
    }
    Optional<String> expected = a.get("sha256").map(h -> h.toLowerCase(Locale.ROOT));
    if (expected.isPresent() && !expected.get().matches("[0-9a-f]{64}")) {
      throw new UsageException("--sha256 must be 64 hex digits");
    }
    Optional<Duration> maxAge =
        a.get("max-age").isPresent() ? Optional.of(a.duration("max-age", "0s")) : Optional.empty();
    if (maxAge.isPresent() && !maxAge.get().isPositive()) {
      throw new UsageException("--max-age must be positive");
    }
    KvMachine machine = restoreMachine(a);
    Backup.Verified v;
    try {
      v = Restore.check(backup, machine);
    } catch (CodecException e) {
      throw new IOException("refusing " + backup + ": " + e.getMessage(), e);
    }
    Backup.Manifest m = v.manifest();
    long ageMs = Math.max(0, System.currentTimeMillis() - m.createdAtMs());
    out.println(
        "backup of cluster "
            + (m.clusterId().isEmpty() ? "(unknown)" : m.clusterId())
            + " from "
            + m.node()
            + " at index "
            + m.index()
            + " term "
            + m.term()
            + ", sha256 "
            + v.sha256());
    out.println(
        "taken "
            + java.time.Instant.ofEpochMilli(m.createdAtMs())
            + ", "
            + age(Duration.ofMillis(ageMs))
            + " ago; snapshot at index "
            + m.snapshotIndex()
            + " ("
            + m.snapshotBytes()
            + " bytes) and "
            + m.entries()
            + " log entries after it");
    List<String> members = new ArrayList<>();
    for (Member member : m.config().members()) {
      members.add(member.id() + (member.voter() ? "" : " (learner)"));
    }
    out.println("members " + String.join(", ", members));
    if (expected.isPresent() && !expected.get().equals(v.sha256())) {
      throw new IOException(
          "refusing "
              + backup
              + ": its SHA-256 is "
              + v.sha256()
              + ", not the expected "
              + expected.get());
    }
    if (maxAge.isPresent() && ageMs > maxAge.get().toMillis()) {
      throw new IOException(
          "refusing "
              + backup
              + ": it was taken "
              + age(Duration.ofMillis(ageMs))
              + " ago, more than --max-age "
              + a.get("max-age").orElseThrow());
    }
    out.println("holds " + machine.size() + " keys; keel restore will take it");
    return 0;
  }

  /** A rough age for people: 42s, 17m, 5h or 3d. */
  static String age(Duration d) {
    long s = d.toSeconds();
    if (s < 120) {
      return s + "s";
    }
    if (s < 120 * 60) {
      return d.toMinutes() + "m";
    }
    if (s < 48 * 3600) {
      return d.toHours() + "h";
    }
    return d.toDays() + "d";
  }

  static KeelClient client(Args a, Optional<String> token) throws UsageException, IOException {
    return new KeelClient(clientOptions(a, token));
  }

  /**
   * {@code keel backup <file>}: streams a backup from any node into a temporary file beside {@code
   * file}, checks it whole against its manifest and SHA-256, syncs it and renames it into place, so
   * {@code file} appears only once it holds a complete backup that checks. An existing file is
   * never written over.
   */
  private static int backup(Args a, PrintStream out)
      throws UsageException, KeelException, InterruptedException, IOException {
    if (a.positional.size() != 1) {
      throw new UsageException("usage: keel backup <file> --admin-token T");
    }
    Path target = Path.of(a.positional.get(0));
    if (Files.exists(target, LinkOption.NOFOLLOW_LINKS)) {
      throw new IOException(target + " already exists; a backup never replaces a file");
    }
    Path parent = target.toAbsolutePath().getParent();
    try (KeelClient c =
        new KeelClient(clientOptions(a, a.get("admin-token"), LONG_TIMEOUT, LONG_RETRY))) {
      Files.createDirectories(parent);
      Path partial = Files.createTempFile(parent, "." + target.getFileName() + ".", ".partial");
      boolean placed = false;
      try {
        long index = c.backup(partial);
        Backup.Verified v;
        try (InputStream in = Files.newInputStream(partial)) {
          v = Backup.verify(in);
        } catch (CodecException e) {
          throw new IOException(
              "the backup from " + c.current() + " does not check: " + e.getMessage(), e);
        }
        Backup.Manifest m = v.manifest();
        if (m.index() != index) {
          throw new IOException(
              "the backup holds index " + m.index() + " but was announced at " + index);
        }
        try (FileChannel ch = FileChannel.open(partial, StandardOpenOption.WRITE)) {
          ch.force(true);
        }
        if (Files.exists(target, LinkOption.NOFOLLOW_LINKS)) {
          throw new IOException(target + " appeared meanwhile; a backup never replaces a file");
        }
        Files.move(partial, target, StandardCopyOption.ATOMIC_MOVE);
        placed = true;
        try (FileChannel ch = FileChannel.open(parent, StandardOpenOption.READ)) {
          ch.force(true);
        }
        out.println(
            "backup of cluster "
                + (m.clusterId().isEmpty() ? "(unknown)" : m.clusterId())
                + " from "
                + m.node()
                + " at index "
                + m.index()
                + " term "
                + m.term()
                + ", sha256 "
                + v.sha256());
        out.println("wrote " + Files.size(target) + " bytes to " + target);
        return 0;
      } finally {
        if (!placed) {
          Files.deleteIfExists(partial);
        }
      }
    }
  }

  /** Per-attempt and overall deadlines for commands that wait on the cluster: transfer, backup. */
  private static final String LONG_TIMEOUT = "30s";

  private static final String LONG_RETRY = "60s";

  /**
   * Client settings from the flags. With {@code --tls-ca}, {@code https://} endpoints are trusted
   * only if their certificate comes from that CA; without it, from the JDK's default CAs.
   */
  static KeelClient.Options clientOptions(Args a, Optional<String> token)
      throws UsageException, IOException {
    return clientOptions(a, token, "2s", "10s");
  }

  /** {@link #clientOptions(Args, Optional)} with other defaults for the two deadlines. */
  static KeelClient.Options clientOptions(
      Args a, Optional<String> token, String timeout, String retryFor)
      throws UsageException, IOException {
    List<URI> endpoints = new ArrayList<>();
    for (String e : a.get("endpoints", "http://127.0.0.1:8080").split(",", -1)) {
      try {
        URI u = URI.create(e.trim());
        if (u.getScheme() == null || u.getRawAuthority() == null) {
          throw new IllegalArgumentException();
        }
        endpoints.add(u);
      } catch (IllegalArgumentException ex) {
        throw new UsageException("bad endpoint " + e);
      }
    }
    Optional<SSLContext> tls =
        a.get("tls-ca").isPresent()
            ? Optional.of(Tls.trusting(Path.of(a.get("tls-ca").get())))
            : Optional.empty();
    try {
      return new KeelClient.Options(
          endpoints, token, a.duration("timeout", timeout), a.duration("retry-for", retryFor), tls);
    } catch (IllegalArgumentException e) {
      throw new UsageException(e.getMessage());
    }
  }

  private static int client(String cmd, Args a, PrintStream out, PrintStream err)
      throws UsageException, KeelException, InterruptedException, IOException {
    List<String> p = a.positional;
    boolean admin =
        cmd.equals("transfer")
            || (cmd.equals("members") && !p.isEmpty() && !p.get(0).equals("list"));
    Optional<String> token = admin ? a.get("admin-token") : a.get("token");
    KeelClient.Options options =
        cmd.equals("transfer")
            ? clientOptions(a, token, LONG_TIMEOUT, LONG_RETRY)
            : clientOptions(a, token);
    try (KeelClient c = new KeelClient(options)) {
      switch (cmd) {
        case "put" -> {
          need(p, 2, "put <key> <value>");
          byte[] value = p.get(1).getBytes(StandardCharsets.UTF_8);
          Optional<String> ttl = a.get("ttl");
          long version =
              ttl.isEmpty()
                  ? c.put(p.get(0), value)
                  : c.put(p.get(0), value, positive(parseDuration(ttl.get(), "ttl"), "ttl"));
          out.println("version " + version);
        }
        case "scan" -> scan(c, a, out);
        case "txn" -> {
          TxnResult r = c.txn(parseTxn(p));
          if (!r.succeeded()) {
            err.println(
                "condition "
                    + r.failedCompare()
                    + r.failedKey().map(k -> " on " + k).orElse("")
                    + " failed; nothing was written");
            return 1;
          }
          out.println("version " + r.version());
        }
        case "watch" -> watch(c, a, out);
        case "get" -> {
          need(p, 1, "get <key>");
          var v = c.get(p.get(0), a.get("consistency", "linearizable"));
          if (v.isEmpty()) {
            err.println("not found");
            return 1;
          }
          out.println(v.get().text());
        }
        case "delete" -> {
          need(p, 1, "delete <key>");
          out.println("deleted version " + c.delete(p.get(0)));
        }
        case "status" -> out.println(c.status().trim());
        case "transfer" -> {
          if (!p.isEmpty()) {
            throw new UsageException("usage: keel transfer [--to ID]");
          }
          Optional<String> to = Optional.ofNullable(a.flags.get("to"));
          if (to.isPresent()) {
            try {
              Member.validateId(to.get());
            } catch (IllegalArgumentException e) {
              throw new UsageException("--to: " + e.getMessage());
            }
          }
          out.println(c.transferLeader(to).trim());
        }
        default -> {
          if (p.isEmpty() || (p.get(0).equals("list") && p.size() == 1)) {
            out.println(c.members().trim());
            return 0;
          }
          switch (p.get(0)) {
            case "add" -> {
              need(p, 4, "members add <id> <peer-host:port> <client-host:port>");
              out.println(c.addMember(p.get(1), p.get(2), p.get(3)).trim());
            }
            case "remove" -> {
              need(p, 2, "members remove <id>");
              out.println(c.removeMember(p.get(1)).trim());
            }
            default ->
                throw new UsageException("usage: keel members [list] | add ... | remove ...");
          }
        }
      }
    }
    return 0;
  }

  private static Duration positive(Duration d, String flag) throws UsageException {
    if (d.toMillis() < 1) {
      throw new UsageException("--" + flag + " must be at least 1ms");
    }
    return d;
  }

  /** Prints the keys of a scan, reading page after page, up to {@code --limit} keys. */
  private static void scan(KeelClient c, Args a, PrintStream out)
      throws UsageException, KeelException, InterruptedException {
    if (!a.positional.isEmpty()) {
      throw new UsageException("usage: keel scan [--prefix P] [--start K] [--end K]");
    }
    long limit = a.integer("limit", Integer.MAX_VALUE);
    if (limit < 1) {
      throw new UsageException("--limit must be positive");
    }
    boolean keysOnly = a.flags.containsKey("keys-only");
    Scan scan;
    try {
      scan =
          new Scan(
              a.flags.getOrDefault("prefix", ""),
              a.flags.getOrDefault("start", ""),
              a.get("end"),
              (int) Math.min(limit, Scan.DEFAULT_LIMIT),
              keysOnly,
              a.get("consistency", "linearizable"));
    } catch (IllegalArgumentException e) {
      throw new UsageException(e.getMessage());
    }
    long printed = 0;
    Optional<String> token = Optional.empty();
    do {
      Page page = c.scan(scan, token);
      for (KeyValue kv : page.kvs()) {
        if (printed++ == limit) {
          return;
        }
        out.println(keysOnly ? kv.key() : kv.key() + "\t" + kv.text());
      }
      token = page.nextPageToken();
    } while (token.isPresent() && printed < limit);
  }

  /** Parses the clauses of {@code keel txn}; each keyword takes a fixed number of words. */
  static Txn parseTxn(List<String> words) throws UsageException {
    if (words.isEmpty()) {
      throw new UsageException("usage: keel txn <clause>...");
    }
    Txn t = Txn.create();
    int i = 0;
    try {
      while (i < words.size()) {
        String w = words.get(i);
        switch (w) {
          case "if" -> {
            clause(words, i, 5, "if <key> version|value <op> <operand>");
            String key = words.get(i + 1);
            Txn.Relation rel = relation(words.get(i + 3));
            String operand = words.get(i + 4);
            switch (words.get(i + 2)) {
              case "version" -> {
                long v;
                try {
                  v = Long.parseLong(operand);
                } catch (NumberFormatException e) {
                  throw new UsageException("version must be an integer: " + operand);
                }
                t.ifVersion(key, rel, v);
              }
              case "value" -> t.ifValue(key, rel, operand.getBytes(StandardCharsets.UTF_8));
              default -> throw new UsageException("if compares version or value");
            }
            i += 5;
          }
          case "put" -> {
            clause(words, i, 3, "put <key> <value>");
            t.put(words.get(i + 1), words.get(i + 2).getBytes(StandardCharsets.UTF_8));
            i += 3;
          }
          case "put-ttl" -> {
            clause(words, i, 4, "put-ttl <key> <value> <ttl>");
            t.put(
                words.get(i + 1),
                words.get(i + 2).getBytes(StandardCharsets.UTF_8),
                positive(parseDuration(words.get(i + 3), "ttl"), "ttl"));
            i += 4;
          }
          case "delete" -> {
            clause(words, i, 2, "delete <key>");
            t.delete(words.get(i + 1));
            i += 2;
          }
          default -> throw new UsageException("unknown transaction clause " + w);
        }
      }
    } catch (IllegalArgumentException e) {
      throw new UsageException(e.getMessage());
    }
    return t;
  }

  private static void clause(List<String> words, int at, int n, String usage)
      throws UsageException {
    if (words.size() - at < n) {
      throw new UsageException("usage: " + usage);
    }
  }

  private static Txn.Relation relation(String op) throws UsageException {
    return switch (op) {
      case "=", "==", "eq" -> Txn.Relation.EQUAL;
      case "!=", "ne" -> Txn.Relation.NOT_EQUAL;
      case "<", "lt" -> Txn.Relation.LESS;
      case ">", "gt" -> Txn.Relation.GREATER;
      default -> throw new UsageException("comparison must be =, !=, < or >: " + op);
    };
  }

  /** Prints changes until interrupted, or until {@code --count} events have been printed. */
  private static void watch(KeelClient c, Args a, PrintStream out)
      throws UsageException, KeelException, InterruptedException {
    List<String> p = a.positional;
    boolean prefix = a.flags.containsKey("prefix");
    if (prefix == (p.size() == 1) || p.size() > 1) {
      throw new UsageException("usage: keel watch <key> | keel watch --prefix P");
    }
    long from = 0;
    if (a.get("from").isPresent()) {
      try {
        from = Long.parseLong(a.get("from").get());
      } catch (NumberFormatException e) {
        from = -1;
      }
      if (from < 1) {
        throw new UsageException("--from must be a positive version");
      }
    }
    long count = a.integer("count", Integer.MAX_VALUE);
    if (count < 1) {
      throw new UsageException("--count must be positive");
    }
    Watch.Target target;
    try {
      target = prefix ? Watch.Target.prefix(a.flags.get("prefix")) : Watch.Target.key(p.get(0));
    } catch (IllegalArgumentException e) {
      throw new UsageException(e.getMessage());
    }
    long printed = 0;
    try (Watch w = c.watch(target, from, Watch.DEFAULT_IDLE_TIMEOUT)) {
      while (printed < count) {
        Watch.Batch b = w.next();
        for (Watch.Event e : b.events()) {
          out.println(
              b.version()
                  + (e.deleted() ? " delete " + e.key() : " put " + e.key() + " " + e.text()));
          if (++printed == count) {
            break;
          }
        }
        out.flush();
      }
    }
  }

  static void need(List<String> p, int n, String usage) throws UsageException {
    if (p.size() < n) {
      throw new UsageException("usage: keel " + usage);
    }
  }

  /** Helpers shared by the workload commands. */
  static String randomValue() {
    byte[] b = new byte[16];
    ThreadLocalRandom.current().nextBytes(b);
    return HexFormat.of().formatHex(b);
  }

  private static final ReentrantLock APPEND = new ReentrantLock();

  /** Appends one line for a load worker; a lock, not synchronized, so virtual threads unmount. */
  static void appendLine(BufferedWriter w, String line, AtomicLong count) throws IOException {
    APPEND.lock();
    try {
      w.write(line);
      w.newLine();
      w.flush();
    } finally {
      APPEND.unlock();
    }
    count.incrementAndGet();
  }
}
