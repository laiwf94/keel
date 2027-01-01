package io.github.laiwf94.keel.server;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsServer;
import io.github.laiwf94.keel.codec.CodecException;
import io.github.laiwf94.keel.codec.JsonReader;
import io.github.laiwf94.keel.kv.Command;
import io.github.laiwf94.keel.kv.KvMachine;
import io.github.laiwf94.keel.kv.Result;
import io.github.laiwf94.keel.net.Tls;
import io.github.laiwf94.keel.obs.Json;
import io.github.laiwf94.keel.obs.Log;
import io.github.laiwf94.keel.obs.Metrics;
import io.github.laiwf94.keel.raft.Feature;
import io.github.laiwf94.keel.raft.Member;
import io.github.laiwf94.keel.raft.RaftNode;
import io.github.laiwf94.keel.replica.Outcome;
import io.github.laiwf94.keel.replica.Trace;
import io.github.laiwf94.keel.storage.Backup;
import io.github.laiwf94.keel.storage.DiskWatermark;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/**
 * The client HTTP API, served by the JDK's built-in server on virtual threads, over HTTPS (TLS 1.3)
 * when the node has a certificate and over plain HTTP otherwise.
 *
 * <pre>
 * GET    /v1/kv/{key}[?consistency=linearizable|lease|stale]
 * GET    /v1/kv?prefix=|start=&amp;end=[&amp;limit=&amp;page_token=&amp;keys_only=true&amp;consistency=]
 * PUT    /v1/kv/{key}        body = value; If-Match: "version" | If-None-Match: *
 * DELETE /v1/kv/{key}        If-Match: "version"
 * POST   /v1/txn             JSON body of compares, puts and deletes, applied all or none
 * GET    /v1/watch?key=|prefix=[&amp;from=]   streams changes as JSON lines from version {@code from}
 * POST   /v1/sessions        returns a client id for Keel-Client / Keel-Seq [/ Keel-Acked] headers
 * GET    /v1/status
 * GET    /v1/members         POST /v1/members?id=&amp;peer=&amp;client=   DELETE /v1/members/{id}
 * POST   /v1/join?id=&amp;peer=&amp;client=&amp;max_feature_version=   adds a server as a learner and answers once it votes
 * POST   /v1/leader[?to=id]  hands leadership to {@code id}, or to the most caught-up voter
 * GET    /v1/backup          streams a backup at a ReadIndex-confirmed index (admin token)
 * GET    /metrics            GET /healthz            GET /readyz
 * </pre>
 *
 * Every input is checked before anything is proposed: key length and characters, value size against
 * Content-Length before the body is read, header formats and tokens.
 *
 * <p>{@code /healthz} answers 200 while the node's event loop runs. {@code /readyz} answers 200
 * when the node should be sent client traffic and 503 when not, with a JSON body that gives the
 * reasons, the node's apply lag and, on a leader, every follower's lag and delay with the slow ones
 * listed (see {@link NodeLoop#readiness()}). Neither needs a token.
 *
 * <p>With {@link Options#rateLimits()} set, every request but the health checks and {@code
 * /metrics} is first charged to its client address and to the token it carries (see {@link
 * RateLimiter}), and one over either limit is answered with 429, {@code Retry-After} in seconds and
 * {@code Keel-Retry-After-Ms}, before anything else is read or proposed.
 *
 * <p>With {@link Options#disk()} enabled, a put, or a transaction with a put, is answered with 507
 * and nothing is proposed while this node's data volume is above its high disk mark (see {@link
 * DiskWatermark}). Deletes, sessions and reads are still taken, so space can be freed.
 *
 * <p>Every request has an id: the client's {@code X-Request-Id} if it is 1 to 64 letters, digits,
 * dots, dashes or underscores, or a new UUID, sent back in the response. At debug level, and at
 * info level for a request that carries {@code Keel-Trace: true}, the id is logged at every stage
 * of the request: {@code span} lines for a write's proposal, the leader's fsync, each follower's
 * acknowledgement, the commit, the apply and the outcome, or for the point a read was served, and
 * the closing {@code http} line.
 */
public final class HttpApi implements AutoCloseable {
  /**
   * Settings for the API: tokens, timeouts and the clock used to stamp commands.
   *
   * @param transferTimeout how long POST /v1/leader waits for the new leader to be known
   * @param rateLimits request rates allowed per client address and per token
   * @param disk decides when this node's data volume is too full to take new writes
   */
  public record Options(
      Optional<String> clientToken,
      Optional<String> adminToken,
      Duration requestTimeout,
      Duration transferTimeout,
      Clock clock,
      Duration watchProgress,
      RateLimiter.Limits rateLimits,
      DiskWatermark disk) {
    /** Options with no disk watermark. */
    public Options(
        Optional<String> clientToken,
        Optional<String> adminToken,
        Duration requestTimeout,
        Duration transferTimeout,
        Clock clock,
        Duration watchProgress,
        RateLimiter.Limits rateLimits) {
      this(
          clientToken,
          adminToken,
          requestTimeout,
          transferTimeout,
          clock,
          watchProgress,
          rateLimits,
          DiskWatermark.off());
    }

    /** Options with no rate limits and no disk watermark. */
    public Options(
        Optional<String> clientToken,
        Optional<String> adminToken,
        Duration requestTimeout,
        Duration transferTimeout,
        Clock clock,
        Duration watchProgress) {
      this(
          clientToken,
          adminToken,
          requestTimeout,
          transferTimeout,
          clock,
          watchProgress,
          RateLimiter.Limits.NONE);
    }

    /** Options with watch progress lines every {@link #DEFAULT_WATCH_PROGRESS}. */
    public Options(
        Optional<String> clientToken,
        Optional<String> adminToken,
        Duration requestTimeout,
        Duration transferTimeout,
        Clock clock) {
      this(clientToken, adminToken, requestTimeout, transferTimeout, clock, DEFAULT_WATCH_PROGRESS);
    }
  }

  /**
   * How long a watch stream goes without a line before it sends one with no events, which tells the
   * client how far the node has looked and shows that the connection is alive.
   */
  public static final Duration DEFAULT_WATCH_PROGRESS = Duration.ofSeconds(5);

  /** Watch streams one node serves at once. Each costs a virtual thread and a connection. */
  static final int MAX_WATCHES = 4096;

  /**
   * Changes and key and value bytes a watch stream takes from the history before writing them out,
   * which bounds its buffer: at most this plus one transaction.
   */
  static final int WATCH_BATCH_CHANGES = 1000;

  static final long WATCH_BATCH_BYTES = 1L << 20;

  private static final Set<String> WATCH_PARAMS = Set.of("key", "prefix", "from");

  /**
   * The JDK server leaves Nagle's algorithm on unless this property is set when its configuration
   * class loads, and it writes a response's headers and body separately. On Linux the body then
   * waits for the client's delayed ACK of the headers, about 40 ms on every request. Set it here,
   * before any server is created through {@link #newServer}, unless the operator set it already.
   */
  static final String NO_DELAY_PROPERTY = "sun.net.httpserver.nodelay";

  /**
   * The JDK server keeps at most this many idle keep-alive connections, 200 by default. When a
   * response would leave one more idle, it closes that connection without saying so in the
   * response, and a client that sends its next request on it gets no answer: for a write, an
   * outcome it cannot know. A client with more than 200 requests in flight, such as four sessions
   * with full windows, hit this whenever they went idle at once. Idle connections are still closed
   * after the server's idle interval, so this bounds file descriptors, not their lifetime.
   */
  static final String MAX_IDLE_CONNECTIONS_PROPERTY = "sun.net.httpserver.maxIdleConnections";

  static final int MAX_IDLE_CONNECTIONS = 16_384;

  static {
    if (System.getProperty(NO_DELAY_PROPERTY) == null) {
      System.setProperty(NO_DELAY_PROPERTY, "true");
    }
    if (System.getProperty(MAX_IDLE_CONNECTIONS_PROPERTY) == null) {
      System.setProperty(MAX_IDLE_CONNECTIONS_PROPERTY, String.valueOf(MAX_IDLE_CONNECTIONS));
    }
  }

  /** Entries per scan page when the request does not say. */
  static final int DEFAULT_SCAN_LIMIT = 1000;

  static final int MAX_SCAN_LIMIT = 10_000;

  /**
   * Key and value bytes per scan page. One page holds at most one value beyond it, so a response
   * stays under about 7 MiB of JSON even with base64.
   */
  static final long SCAN_PAGE_BYTES = 4L << 20;

  private static final Set<String> SCAN_PARAMS =
      Set.of("prefix", "start", "end", "limit", "page_token", "keys_only", "consistency");

  /**
   * The largest body POST /v1/txn accepts. A transaction carries at most 2 MiB of values, about 2.7
   * MiB in base64, and at most 384 keys of 1 KiB, which take 6 bytes a byte when written as {@code
   * \\u} escapes: about 4.3 MiB with the field names, rounded up for whitespace.
   */
  static final int MAX_TXN_BODY_BYTES = 5 << 20;

  /** The most of an unread request body thrown away so that its response is not reset. */
  static final long DRAIN_BYTES = 4L * MAX_TXN_BODY_BYTES;

  /** A transaction body nests an object, its arrays and their objects: three levels. */
  private static final int TXN_JSON_DEPTH = 3;

  /**
   * Values in a transaction body: one object, three arrays, five values for each of 128 compares
   * and at most four for each of 128 writes is 1,156. This bound caps the objects a body can make
   * the reader build, whatever its size.
   */
  private static final int TXN_JSON_VALUES = 2048;

  private static final Set<String> TXN_FIELDS = Set.of("compares", "puts", "deletes");
  private static final Set<String> COMPARE_FIELDS = Set.of("key", "relation", "version", "value");
  private static final Set<String> PUT_FIELDS = Set.of("key", "value", "ttl_ms");
  private static final Set<String> DELETE_FIELDS = Set.of("key");

  private static final Pattern REQUEST_ID = Pattern.compile("[A-Za-z0-9._-]{1,64}");

  private static final Pattern VERSION = Pattern.compile("\"?(\\d{1,18})\"?");

  private final NodeLoop loop;
  private final Supplier<Optional<String>> clusterId;
  private final KvMachine kv;
  private final Metrics metrics;
  private final Log log;
  private final Options opts;
  private final HttpServer server;
  private final String scheme;
  private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
  private final byte[] clientTokenHash;
  private final byte[] adminTokenHash;
  // The trace of each traced request in progress. Not an exchange attribute: the JDK server keeps
  // those in the context, so every request on the context would share one value (#99).
  private final Map<HttpExchange, Trace> traces = new ConcurrentHashMap<>();
  private final RateLimiter limiter;
  private final Metrics.CounterFamily rateLimited;
  private final Metrics.Counter requests;
  private final Metrics.Counter errors;
  private final Metrics.Counter watchesCompacted;
  private final Metrics.Counter backups;
  private final Metrics.Counter backupBytes;
  private final java.util.concurrent.atomic.AtomicInteger watching =
      new java.util.concurrent.atomic.AtomicInteger();

  /**
   * Serves plain HTTP when {@code tls} is empty. With {@code tls}, the API is served over HTTPS
   * with that certificate, and redirects to the leader use {@code https://}; every node of a
   * cluster must then serve HTTPS.
   *
   * @param clusterId the node's cluster id for {@code GET /v1/status}; empty until a joining node
   *     learns it
   */
  public HttpApi(
      InetSocketAddress bind,
      Optional<Tls> tls,
      NodeLoop loop,
      Supplier<Optional<String>> clusterId,
      KvMachine kv,
      Metrics metrics,
      Log log,
      Options opts)
      throws IOException {
    this.loop = loop;
    this.clusterId = clusterId;
    this.kv = kv;
    this.metrics = metrics;
    this.log = log;
    this.opts = opts;
    this.clientTokenHash = opts.clientToken().map(HttpApi::sha256).orElse(null);
    this.adminTokenHash = opts.adminToken().map(HttpApi::sha256).orElse(null);
    this.limiter = new RateLimiter(opts.rateLimits());
    this.rateLimited =
        metrics.counters(
            "keel_http_rate_limited_total",
            "Requests refused with 429 by the per-client or per-token rate limit.",
            "scope");
    if (limiter.enabled()) {
      metrics.gauges(
          "keel_rate_limit_keys",
          "Client addresses and tokens the rate limiter holds state for.",
          "scope",
          () ->
              Map.of(
                  "client", limiter.keys(RateLimiter.Scope.CLIENT),
                  "token", limiter.keys(RateLimiter.Scope.TOKEN)));
      metrics.counter(
          "keel_rate_limit_overflow_total",
          "Requests from new clients or tokens counted in the shared bucket of a full table.",
          limiter::overflowed);
    }
    DiskWatermark disk = opts.disk();
    if (disk.enabled()) {
      metrics.gauge(
          "keel_storage_disk_above_high_mark",
          "1 while the data volume is above the high disk mark and new writes are refused, else 0.",
          () -> disk.state().refusing() ? 1 : 0);
      metrics.counter(
          "keel_storage_disk_refused_writes_total",
          "Writes refused with 507 because the data volume was above the high disk mark.",
          disk::refused);
      metrics.gauge(
          "keel_storage_disk_high_mark_free_bytes",
          "Bytes left on the data volume below which new writes are refused.",
          disk::highMarkFreeBytes);
      metrics.gauge(
          "keel_storage_disk_low_mark_free_bytes",
          "Bytes left on the data volume above which refused writes are taken again.",
          disk::lowMarkFreeBytes);
    }
    this.requests = metrics.counter("keel_http_requests_total", "HTTP requests handled.");
    this.errors = metrics.counter("keel_http_errors_total", "HTTP responses with status 5xx.");
    this.watchesCompacted =
        metrics.counter(
            "keel_watch_compacted_total",
            "Watches refused or ended because the history they needed was dropped.");
    metrics.gauge("keel_watch_streams", "Watch streams open.", watching::get);
    this.backups = metrics.counter("keel_backups_total", "Backups streamed in full.");
    this.backupBytes = metrics.counter("keel_backup_bytes_total", "Bytes of backups streamed.");
    metrics.gauge(
        "keel_watch_history_changes",
        "Changes held in the watch history.",
        () -> kv.watches().changes());
    metrics.gauge(
        "keel_watch_history_bytes",
        "Key and value bytes held in the watch history.",
        () -> kv.watches().bytes());
    this.server = newServer(bind, tls, 1024);
    this.scheme = tls.isPresent() ? "https" : "http";
    server.setExecutor(executor);
    server.createContext("/", this::handle);
  }

  /**
   * An unstarted JDK server on {@code bind}: HTTPS with {@code tls}'s certificate, or plain HTTP.
   * Its connections have Nagle's algorithm off.
   */
  static HttpServer newServer(InetSocketAddress bind, Optional<Tls> tls, int backlog)
      throws IOException {
    if (tls.isEmpty()) {
      return HttpServer.create(bind, backlog);
    }
    HttpsServer https = HttpsServer.create(bind, backlog);
    https.setHttpsConfigurator(tls.get().httpsConfigurator());
    return https;
  }

  public void start() {
    server.start();
  }

  public int port() {
    return server.getAddress().getPort();
  }

  /** {@code https} or {@code http}. */
  public String scheme() {
    return scheme;
  }

  /** A response ready to send. */
  private static final class Response {
    private final int status;
    private final Map<String, String> headers;
    private final String contentType;
    private final byte[] body;

    Response(int status, Map<String, String> headers, String contentType, byte[] body) {
      this.status = status;
      this.headers = headers;
      this.contentType = contentType;
      this.body = body;
    }

    int status() {
      return status;
    }

    Map<String, String> headers() {
      return headers;
    }

    String contentType() {
      return contentType;
    }

    byte[] body() {
      return body;
    }

    static Response json(int status, Object body) {
      return new Response(
          status,
          Map.of(),
          "application/json",
          (Json.toJson(body) + "\n").getBytes(StandardCharsets.UTF_8));
    }

    static Response error(int status, String message) {
      return json(status, Map.of("error", message));
    }

    Response with(String header, String value) {
      Map<String, String> h = new LinkedHashMap<>(headers);
      h.put(header, value);
      return new Response(status, h, contentType, body);
    }
  }

  /** Thrown inside handlers to answer with a 4xx. */
  private static final class BadRequest extends Exception {
    private static final long serialVersionUID = 1L;
    final transient Response response;

    BadRequest(int status, String message) {
      super(message, null, false, false);
      this.response = Response.error(status, message);
    }
  }

  private void handle(HttpExchange ex) {
    try {
      serve(ex);
    } finally {
      traces.remove(ex);
    }
  }

  private void serve(HttpExchange ex) {
    long start = System.nanoTime();
    requests.inc();
    String requestId = ex.getRequestHeaders().getFirst("X-Request-Id");
    if (requestId == null || !REQUEST_ID.matcher(requestId).matches()) {
      requestId = UUID.randomUUID().toString();
    }
    // Set here too because a watch stream sends its headers itself.
    ex.getResponseHeaders().set("X-Request-Id", requestId);
    boolean forced = "true".equals(ex.getRequestHeaders().getFirst("Keel-Trace"));
    if (forced || log.enabled(Log.Level.DEBUG)) {
      traces.put(ex, new Trace(requestId, start, forced));
    }
    Log.Level done = forced ? Log.Level.INFO : Log.Level.DEBUG;
    Response r;
    try {
      r = limit(ex);
      if (r == null) {
        r = route(ex);
      }
      if (r == null) {
        // A watch or backup stream, already answered and ended.
        log.log(
            done,
            "http",
            "request_id",
            requestId,
            "path",
            ex.getRequestURI().getRawPath(),
            "status",
            200);
        ex.close();
        return;
      }
    } catch (BadRequest e) {
      r = e.response;
    } catch (RuntimeException e) {
      log.error("http_error", "request_id", requestId, "error", e.toString());
      r = Response.error(500, "internal error");
    }
    r = r.with("X-Request-Id", requestId);
    // A 503 from /readyz is the answer to the probe, not a failure: a node that is not ready is
    // probed every few seconds, and counting each as an error would bury the real ones.
    if (r.status() >= 500 && !ex.getRequestURI().getRawPath().equals("/readyz")) {
      errors.inc();
      log.warn(
          "http",
          "request_id",
          requestId,
          "method",
          ex.getRequestMethod(),
          "path",
          ex.getRequestURI().getRawPath(),
          "status",
          r.status(),
          "ms",
          (System.nanoTime() - start) / 1_000_000);
    } else {
      log.log(
          done,
          "http",
          "request_id",
          requestId,
          "method",
          ex.getRequestMethod(),
          "path",
          ex.getRequestURI().getRawPath(),
          "status",
          r.status(),
          "ms",
          (System.nanoTime() - start) / 1_000_000);
    }
    send(ex, r);
  }

  /**
   * Charges the request to its client address and, when it carries the client or admin token, to
   * that token; null when both admit it, else a 429 with {@code Retry-After} in whole seconds and
   * {@code Keel-Retry-After-Ms} in milliseconds. Health checks and scrapes are never limited, so a
   * busy client cannot make a node look down.
   */
  private Response limit(HttpExchange ex) {
    if (!limiter.enabled()) {
      return null;
    }
    String path = ex.getRequestURI().getRawPath();
    if (path.equals("/healthz") || path.equals("/readyz") || path.equals("/metrics")) {
      return null;
    }
    RateLimiter.Decision d = limiter.acquire(ex.getRemoteAddress().getAddress(), tokenKey(ex));
    if (d.admitted()) {
      return null;
    }
    rateLimited.get(d.scope().label()).inc();
    return Response.error(
            429,
            "rate limit exceeded for this "
                + (d.scope() == RateLimiter.Scope.CLIENT ? "client address" : "token"))
        .with("Retry-After", Long.toString(d.retryAfterSeconds()))
        .with("Keel-Retry-After-Ms", Long.toString(d.retryAfterMillis()));
  }

  /**
   * Which configured token the request carries, as the rate limiter's key: {@code client} or {@code
   * admin}. A missing or wrong token has no key, so made-up tokens cannot fill the table; the
   * client address limit still counts those requests.
   */
  private Optional<String> tokenKey(HttpExchange ex) {
    if (clientTokenHash == null && adminTokenHash == null) {
      return Optional.empty();
    }
    String h = ex.getRequestHeaders().getFirst("Authorization");
    if (h == null || !h.startsWith("Bearer ")) {
      return Optional.empty();
    }
    byte[] presented = sha256(h.substring(7));
    if (clientTokenHash != null && MessageDigest.isEqual(presented, clientTokenHash)) {
      return Optional.of("client");
    }
    if (adminTokenHash != null && MessageDigest.isEqual(presented, adminTokenHash)) {
      return Optional.of("admin");
    }
    return Optional.empty();
  }

  private static void send(HttpExchange ex, Response r) {
    // A request refused before its body was read, such as a 429, a 507 or a shed write, may leave
    // most of the body unread. The JDK server drains only 64 KiB of it when the exchange closes and
    // then closes the connection, which resets it with the response unread by the client. So the
    // rest is read and thrown away first, up to the most any endpoint takes; a body larger than
    // that has already been answered 413 by readBody, which drains it the same way.
    discard(ex, DRAIN_BYTES);
    try (ex) {
      Headers h = ex.getResponseHeaders();
      h.set("Content-Type", r.contentType());
      h.set("Cache-Control", "no-store");
      h.set("X-Content-Type-Options", "nosniff");
      r.headers().forEach(h::set);
      boolean noBody = "HEAD".equals(ex.getRequestMethod()) || r.status() == 204;
      ex.sendResponseHeaders(r.status(), noBody ? -1 : r.body().length);
      if (!noBody) {
        try (OutputStream out = ex.getResponseBody()) {
          out.write(r.body());
        }
      }
    } catch (IOException e) {
      // The client went away; nothing to tell it.
    }
  }

  private Response route(HttpExchange ex) throws BadRequest {
    String path = ex.getRequestURI().getRawPath();
    String method = ex.getRequestMethod();
    if (path.equals("/healthz")) {
      requireMethod(method, "GET");
      return loop.isRunning()
          ? new Response(200, Map.of(), "text/plain", "ok\n".getBytes(StandardCharsets.UTF_8))
          : Response.error(503, "event loop stopped");
    }
    if (path.equals("/readyz")) {
      requireMethod(method, "GET");
      NodeLoop.Readiness r = loop.readiness();
      return Response.json(r.ready() ? 200 : 503, readinessJson(r, opts.disk()));
    }
    if (path.equals("/metrics")) {
      requireMethod(method, "GET");
      return new Response(
          200,
          Map.of(),
          "text/plain; version=0.0.4",
          metrics.render().getBytes(StandardCharsets.UTF_8));
    }
    if (path.equals("/v1/kv")) {
      authorize(ex, clientTokenHash);
      requireMethod(method, "GET");
      return scan(ex);
    }
    if (path.startsWith("/v1/kv/")) {
      authorize(ex, clientTokenHash);
      String key = decodeKey(path.substring("/v1/kv/".length()));
      return switch (method) {
        case "GET", "HEAD" -> get(ex, key);
        case "PUT" -> put(ex, key);
        case "DELETE" -> delete(ex, key);
        default -> notAllowed("GET, HEAD, PUT, DELETE");
      };
    }
    if (path.equals("/v1/txn")) {
      authorize(ex, clientTokenHash);
      requireMethod(method, "POST");
      return txn(ex);
    }
    if (path.equals("/v1/watch")) {
      authorize(ex, clientTokenHash);
      requireMethod(method, "GET");
      return watch(ex);
    }
    if (path.equals("/v1/sessions")) {
      authorize(ex, clientTokenHash);
      requireMethod(method, "POST");
      return register(ex);
    }
    if (path.equals("/v1/status")) {
      authorize(ex, clientTokenHash);
      requireMethod(method, "GET");
      return Response.json(200, statusJson());
    }
    if (path.equals("/v1/members")) {
      if (method.equals("GET")) {
        authorize(ex, clientTokenHash);
        return Response.json(200, Map.of("members", membersJson()));
      }
      requireMethod(method, "POST");
      authorizeAdmin(ex);
      return addMember(ex);
    }
    if (path.equals("/v1/join")) {
      requireMethod(method, "POST");
      authorizeAdmin(ex);
      return join(ex);
    }
    if (path.startsWith("/v1/members/")) {
      requireMethod(method, "DELETE");
      authorizeAdmin(ex);
      String id = path.substring("/v1/members/".length());
      try {
        Member.validateId(id);
      } catch (IllegalArgumentException e) {
        throw new BadRequest(400, "invalid member id");
      }
      return membershipOutcome(ex, await(loop.removeServer(id)));
    }
    if (path.equals("/v1/leader")) {
      requireMethod(method, "POST");
      authorizeAdmin(ex);
      return transferLeader(ex);
    }
    if (path.equals("/v1/backup")) {
      requireMethod(method, "GET");
      authorizeAdmin(ex);
      return backup(ex);
    }
    return Response.error(404, "no such endpoint");
  }

  /**
   * Streams a backup of the cluster at one index (see {@link Backup}). The index is confirmed with
   * ReadIndex like a linearizable read, so the backup holds every write acknowledged before the
   * request, and any node serves it: a follower confirms the index with its leader and sends its
   * own snapshot and log. The response has the exact length of the backup and the index in {@code
   * Keel-Backup-Index}; the SHA-256 is the last 32 bytes of the body.
   *
   * <p>Returns null once the stream has been sent.
   */
  private Response backup(HttpExchange ex) throws BadRequest {
    Map<String, String> params = rawQuery(ex);
    if (!params.isEmpty()) {
      throw new BadRequest(400, "unknown parameter " + params.keySet().iterator().next());
    }
    CompletableFuture<ReadResult<Optional<Backup.Point>>> f = loop.backupPoint();
    ReadResult<Optional<Backup.Point>> r;
    try {
      r = f.get(opts.requestTimeout().toMillis(), TimeUnit.MILLISECONDS);
    } catch (TimeoutException | InterruptedException e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      // The point may still arrive; its snapshot reference must not leak.
      var unused = f.thenAccept(HttpApi::release);
      return Response.error(503, "timed out confirming the backup index").with("Retry-After", "1");
    } catch (ExecutionException e) {
      throw new IllegalStateException(e.getCause());
    }
    return switch (r) {
      case ReadResult.NotLeader<Optional<Backup.Point>> n -> redirect(ex, n.leaderHint());
      case ReadResult.Failed<Optional<Backup.Point>> x ->
          Response.error(503, x.reason()).with("Retry-After", "1");
      case ReadResult.Value<Optional<Backup.Point>> v ->
          v.value().isEmpty()
              ? Response.error(503, "this node is installing a snapshot; retry")
                  .with("Retry-After", "1")
              : streamBackup(ex, v.value().get());
    };
  }

  private static void release(ReadResult<Optional<Backup.Point>> r) {
    if (r instanceof ReadResult.Value<Optional<Backup.Point>> v) {
      v.value().ifPresent(Backup.Point::release);
    }
  }

  private Response streamBackup(HttpExchange ex, Backup.Point point) {
    try {
      Backup.Manifest m =
          point.manifest(clusterId.get().orElse(""), loop.status().id(), opts.clock().millis());
      long size = Backup.size(point, m);
      Headers h = ex.getResponseHeaders();
      h.set("Content-Type", "application/octet-stream");
      h.set("Cache-Control", "no-store");
      h.set("X-Content-Type-Options", "nosniff");
      h.set("Content-Disposition", "attachment; filename=\"keel-" + m.index() + ".backup\"");
      h.set("Keel-Backup-Index", Long.toString(m.index()));
      h.set("Keel-Backup-Term", Long.toString(m.term()));
      h.set("Keel-Snapshot-Index", Long.toString(m.snapshotIndex()));
      long start = System.nanoTime();
      ex.sendResponseHeaders(200, size);
      try (OutputStream out = new BufferedOutputStream(ex.getResponseBody(), 64 << 10)) {
        String sha = Backup.write(out, point, m);
        backups.inc();
        backupBytes.add(size);
        log.info(
            "backup",
            "index",
            m.index(),
            "snapshot_index",
            m.snapshotIndex(),
            "entries",
            m.entries(),
            "bytes",
            size,
            "sha256",
            sha,
            "ms",
            (System.nanoTime() - start) / 1_000_000);
      }
    } catch (IOException e) {
      // The client went away, or the snapshot could not be read; the client sees a short body.
      log.warn("backup_aborted", "error", e.toString());
    } finally {
      point.release();
    }
    return null;
  }

  /** A JSON object whose fields keep the order given, so responses read the same every time. */
  private static Map<String, Object> fields(Object... kv) {
    Map<String, Object> m = new LinkedHashMap<>();
    for (int i = 0; i < kv.length; i += 2) {
      m.put((String) kv[i], kv[i + 1]);
    }
    return m;
  }

  private static void requireMethod(String method, String allowed) throws BadRequest {
    if (!method.equals(allowed)) {
      throw new BadRequest(405, "method not allowed; use " + allowed);
    }
  }

  private static Response notAllowed(String allow) {
    return Response.error(405, "method not allowed").with("Allow", allow);
  }

  private static byte[] sha256(String s) {
    try {
      return MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 is unavailable", e);
    }
  }

  /** Checks a bearer token by comparing hashes in constant time; no token configured = open. */
  private static void authorize(HttpExchange ex, byte[] expected) throws BadRequest {
    if (expected == null) {
      return;
    }
    String h = ex.getRequestHeaders().getFirst("Authorization");
    if (h == null || !h.startsWith("Bearer ")) {
      throw new BadRequest(401, "missing bearer token");
    }
    if (!MessageDigest.isEqual(sha256(h.substring(7)), expected)) {
      throw new BadRequest(401, "invalid token");
    }
  }

  private void authorizeAdmin(HttpExchange ex) throws BadRequest {
    if (adminTokenHash == null) {
      throw new BadRequest(403, "admin endpoints are disabled: no admin token is configured");
    }
    authorize(ex, adminTokenHash);
  }

  /** Strict percent-decoding of a path segment into a valid UTF-8 key. */
  private static String decodeKey(String raw) throws BadRequest {
    if (raw.isEmpty()) {
      throw new BadRequest(400, "key must be 1 to " + Command.MAX_KEY_BYTES + " bytes");
    }
    return decodeKeyText(raw, "key");
  }

  /**
   * Strict percent-decoding into valid UTF-8 that would make a valid key, or the empty string.
   * Unlike form decoding, {@code +} stays a plus sign, as in a key's path.
   */
  private static String decodeKeyText(String raw, String what) throws BadRequest {
    if (raw.isEmpty()) {
      return raw;
    }
    if (raw.length() > Command.MAX_KEY_BYTES * 3) {
      throw new BadRequest(400, what + " must be 1 to " + Command.MAX_KEY_BYTES + " bytes");
    }
    ByteArrayOutputStream out = new ByteArrayOutputStream(raw.length());
    for (int i = 0; i < raw.length(); i++) {
      char c = raw.charAt(i);
      if (c == '%') {
        if (i + 2 >= raw.length()) {
          throw new BadRequest(400, "bad percent-encoding in " + what);
        }
        int hi = Character.digit(raw.charAt(i + 1), 16);
        int lo = Character.digit(raw.charAt(i + 2), 16);
        if (hi < 0 || lo < 0) {
          throw new BadRequest(400, "bad percent-encoding in " + what);
        }
        out.write(hi * 16 + lo);
        i += 2;
      } else if (c > 0x7f) {
        throw new BadRequest(400, what + " must be percent-encoded");
      } else {
        out.write(c);
      }
    }
    return validKey(out.toByteArray(), what);
  }

  private static String validKey(byte[] utf8, String what) throws BadRequest {
    String key;
    try {
      key =
          StandardCharsets.UTF_8
              .newDecoder()
              .onMalformedInput(CodingErrorAction.REPORT)
              .onUnmappableCharacter(CodingErrorAction.REPORT)
              .decode(ByteBuffer.wrap(utf8))
              .toString();
    } catch (CharacterCodingException e) {
      throw new BadRequest(400, what + " is not valid UTF-8");
    }
    try {
      return Command.validateKey(key);
    } catch (IllegalArgumentException e) {
      throw new BadRequest(400, what.equals("key") ? e.getMessage() : what + ": " + e.getMessage());
    }
  }

  /** The query parameters, form-decoded. */
  private static Map<String, String> query(HttpExchange ex) throws BadRequest {
    Map<String, String> q = new LinkedHashMap<>();
    for (Map.Entry<String, String> e : rawQuery(ex).entrySet()) {
      try {
        q.put(e.getKey(), java.net.URLDecoder.decode(e.getValue(), StandardCharsets.UTF_8));
      } catch (IllegalArgumentException x) {
        throw new BadRequest(400, "bad percent-encoding in " + e.getKey());
      }
    }
    return q;
  }

  /** The query parameters with their values still percent-encoded. */
  private static Map<String, String> rawQuery(HttpExchange ex) throws BadRequest {
    Map<String, String> q = new LinkedHashMap<>();
    String raw = ex.getRequestURI().getRawQuery();
    if (raw == null || raw.isEmpty()) {
      return q;
    }
    if (raw.length() > 2048) {
      throw new BadRequest(414, "query too long");
    }
    for (String part : raw.split("&", -1)) {
      int eq = part.indexOf('=');
      String k = eq < 0 ? part : part.substring(0, eq);
      String v = eq < 0 ? "" : part.substring(eq + 1);
      q.put(k, v);
    }
    return q;
  }

  private static Consistency consistency(Map<String, String> query) throws BadRequest {
    return Consistency.parse(query.getOrDefault("consistency", "linearizable"))
        .orElseThrow(() -> new BadRequest(400, "consistency must be linearizable, lease or stale"));
  }

  private Response get(HttpExchange ex, String key) throws BadRequest {
    Consistency consistency = consistency(query(ex));
    ReadResult<Optional<KvMachine.Value>> r =
        await(loop.read(consistency, () -> kv.get(key), trace(ex)));
    return switch (r) {
      case ReadResult.Value<Optional<KvMachine.Value>> v -> {
        if (v.value().isEmpty()) {
          yield Response.error(404, "no such key")
              .with("Keel-Applied-Index", "" + v.appliedIndex());
        }
        KvMachine.Value value = v.value().get();
        yield new Response(200, Map.of(), "application/octet-stream", value.bytes())
            .with("ETag", "\"" + value.version() + "\"")
            .with("Keel-Version", Long.toString(value.version()))
            .with("Keel-Applied-Index", Long.toString(v.appliedIndex()));
      }
      case ReadResult.NotLeader<Optional<KvMachine.Value>> n -> redirect(ex, n.leaderHint());
      case ReadResult.Failed<Optional<KvMachine.Value>> f ->
          Response.error(503, f.reason()).with("Retry-After", "1");
    };
  }

  /**
   * Reads a range of keys in order: those beginning with {@code prefix}, those from {@code start}
   * inclusive to {@code end} exclusive, or both at once. A page ends after {@code limit} entries or
   * about {@link #SCAN_PAGE_BYTES}; {@code next_page_token} then continues it when sent back with
   * the same range. Values are base64. Every page is a read at the requested consistency on its
   * own, so a key written between two pages shows up if it sorts after the token.
   */
  private Response scan(HttpExchange ex) throws BadRequest {
    Map<String, String> raw = rawQuery(ex);
    for (String name : raw.keySet()) {
      if (!SCAN_PARAMS.contains(name)) {
        throw new BadRequest(400, "unknown parameter " + name);
      }
    }
    Consistency consistency = consistency(query(ex));
    String prefix = decodeKeyText(raw.getOrDefault("prefix", ""), "prefix");
    String start = decodeKeyText(raw.getOrDefault("start", ""), "start");
    String end = decodeKeyText(raw.getOrDefault("end", ""), "end");
    KvMachine.Range range =
        new KvMachine.Range(start, end.isEmpty() ? Optional.empty() : Optional.of(end), prefix);
    int limit = DEFAULT_SCAN_LIMIT;
    if (raw.containsKey("limit")) {
      try {
        limit = Integer.parseInt(raw.get("limit"));
      } catch (NumberFormatException e) {
        limit = 0;
      }
      if (limit < 1 || limit > MAX_SCAN_LIMIT) {
        throw new BadRequest(400, "limit must be 1 to " + MAX_SCAN_LIMIT);
      }
    }
    Optional<String> after = Optional.empty();
    if (raw.containsKey("page_token")) {
      byte[] token;
      try {
        token = Base64.getUrlDecoder().decode(raw.get("page_token"));
      } catch (IllegalArgumentException e) {
        throw new BadRequest(400, "invalid page_token");
      }
      if (token.length == 0) {
        throw new BadRequest(400, "invalid page_token");
      }
      after = Optional.of(validKey(token, "page_token"));
    }
    String keysOnlyParam = raw.getOrDefault("keys_only", "false");
    if (!keysOnlyParam.equals("true") && !keysOnlyParam.equals("false")) {
      throw new BadRequest(400, "keys_only must be true or false");
    }
    boolean keysOnly = keysOnlyParam.equals("true");
    int pageLimit = limit;
    Optional<String> from = after;
    ReadResult<KvMachine.Page> r =
        await(
            loop.read(
                consistency,
                () -> kv.scan(range, from, pageLimit, SCAN_PAGE_BYTES, keysOnly),
                trace(ex)));
    return switch (r) {
      case ReadResult.Value<KvMachine.Page> v ->
          scanResponse(v.value(), keysOnly)
              .with("Keel-Applied-Index", Long.toString(v.appliedIndex()));
      case ReadResult.NotLeader<KvMachine.Page> n -> redirect(ex, n.leaderHint());
      case ReadResult.Failed<KvMachine.Page> f ->
          Response.error(503, f.reason()).with("Retry-After", "1");
    };
  }

  private static Response scanResponse(KvMachine.Page page, boolean keysOnly) {
    Base64.Encoder base64 = Base64.getEncoder();
    List<Map<String, Object>> kvs = new ArrayList<>(page.entries().size());
    for (KvMachine.Entry e : page.entries()) {
      Map<String, Object> m = new LinkedHashMap<>();
      m.put("key", e.key());
      if (!keysOnly) {
        m.put("value", base64.encodeToString(e.value().bytes()));
      }
      m.put("version", e.value().version());
      kvs.add(m);
    }
    Map<String, Object> body = fields("kvs", kvs, "more", page.more());
    if (page.more()) {
      String last = page.entries().get(page.entries().size() - 1).key();
      body.put(
          "next_page_token",
          Base64.getUrlEncoder()
              .withoutPadding()
              .encodeToString(last.getBytes(StandardCharsets.UTF_8)));
    }
    return Response.json(200, body);
  }

  /**
   * Streams the changes to one key or to the keys with a prefix, as one JSON line per log entry:
   *
   * <pre>
   * {"version":42,"events":[{"type":"put","key":"a","value":"base64"},{"type":"delete","key":"b"}]}
   * </pre>
   *
   * The stream starts at version {@code from}, or after the node's applied index without it, which
   * the {@code Keel-Applied-Index} header gives. Every change at a version a line names, and every
   * earlier one since the start, has been sent; a line with no events only says that. A client that
   * is cut off resumes with {@code from} one past the last version it read. A transaction's changes
   * come in one line, so a resumed stream never repeats or skips part of one. The changes come from
   * this node's history, which holds the most recent changes up to a bound: asking for a version it
   * no longer holds is answered with 410, and a stream that falls that far behind ends with a line
   * {@code {"error":"compacted","oldest_version":N}}. The client then reads the keys again and
   * watches from the index of that read plus one. Any node serves watches, followers included: the
   * changes are those of committed entries, the same on every node, but a follower's stream is as
   * late as the follower.
   *
   * <p>Returns null once a stream has been sent and ended.
   */
  private Response watch(HttpExchange ex) throws BadRequest {
    Map<String, String> raw = rawQuery(ex);
    for (String name : raw.keySet()) {
      if (!WATCH_PARAMS.contains(name)) {
        throw new BadRequest(400, "unknown parameter " + name);
      }
    }
    if (raw.containsKey("key") == raw.containsKey("prefix")) {
      throw new BadRequest(400, "watch needs exactly one of key and prefix");
    }
    java.util.function.Predicate<String> filter;
    if (raw.containsKey("key")) {
      String key = decodeKey(raw.get("key"));
      filter = key::equals;
    } else {
      String prefix = decodeKeyText(raw.get("prefix"), "prefix");
      filter = k -> k.startsWith(prefix);
    }
    io.github.laiwf94.keel.kv.WatchHub hub = kv.watches();
    long from;
    if (raw.containsKey("from")) {
      try {
        from = Long.parseLong(raw.get("from"));
      } catch (NumberFormatException e) {
        from = 0;
      }
      if (from < 1 || !raw.get("from").equals(Long.toString(from))) {
        throw new BadRequest(400, "from must be a positive integer");
      }
    } else {
      from = hub.applied() + 1;
    }
    long horizon = hub.horizon();
    if (from < horizon) {
      watchesCompacted.inc();
      return Response.json(
              410,
              fields("error", "compacted", "oldest_version", horizon, "version", hub.applied()))
          .with("Keel-Applied-Index", Long.toString(hub.applied()));
    }
    if (watching.incrementAndGet() > MAX_WATCHES) {
      watching.decrementAndGet();
      return Response.error(503, "too many watches on this node").with("Retry-After", "1");
    }
    try {
      stream(ex, hub, from, filter);
    } finally {
      watching.decrementAndGet();
    }
    return null;
  }

  private void stream(
      HttpExchange ex,
      io.github.laiwf94.keel.kv.WatchHub hub,
      long from,
      java.util.function.Predicate<String> filter) {
    Headers h = ex.getResponseHeaders();
    h.set("Content-Type", "application/x-ndjson");
    h.set("Cache-Control", "no-store");
    h.set("X-Content-Type-Options", "nosniff");
    h.set("Keel-Applied-Index", Long.toString(from - 1));
    Base64.Encoder base64 = Base64.getEncoder();
    Duration progress = opts.watchProgress();
    try {
      ex.sendResponseHeaders(200, 0);
      OutputStream out = ex.getResponseBody();
      long next = from;
      long reported = from - 1;
      long lastLine = System.nanoTime();
      while (true) {
        io.github.laiwf94.keel.kv.WatchHub.Poll p =
            hub.poll(next, filter, WATCH_BATCH_CHANGES, WATCH_BATCH_BYTES, progress);
        StringBuilder sb = new StringBuilder();
        switch (p) {
          case io.github.laiwf94.keel.kv.WatchHub.Closed c -> {
            out.close();
            return;
          }
          case io.github.laiwf94.keel.kv.WatchHub.Compacted c -> {
            watchesCompacted.inc();
            Json.value(sb, fields("error", "compacted", "oldest_version", c.horizon()));
            sb.append('\n');
            out.write(sb.toString().getBytes(StandardCharsets.UTF_8));
            out.close();
            return;
          }
          case io.github.laiwf94.keel.kv.WatchHub.Changes c -> {
            for (io.github.laiwf94.keel.kv.WatchHub.Batch b : c.batches()) {
              List<Map<String, Object>> events = new ArrayList<>(b.changes().size());
              for (io.github.laiwf94.keel.kv.WatchHub.Change ch : b.changes()) {
                events.add(
                    ch.deleted()
                        ? fields("type", "delete", "key", ch.key())
                        : fields(
                            "type",
                            "put",
                            "key",
                            ch.key(),
                            "value",
                            base64.encodeToString(ch.value())));
              }
              Json.value(sb, fields("version", b.version(), "events", events));
              sb.append('\n');
            }
            next = c.next();
            if (!c.batches().isEmpty()) {
              reported = c.batches().get(c.batches().size() - 1).version();
            }
            if (sb.isEmpty() && System.nanoTime() - lastLine >= progress.toNanos()) {
              // Nothing to send for a while: say how far this node has looked. The write also
              // notices a client that went away.
              reported = next - 1;
              Json.value(sb, fields("version", reported, "events", List.of()));
              sb.append('\n');
            }
          }
        }
        if (!sb.isEmpty()) {
          out.write(sb.toString().getBytes(StandardCharsets.UTF_8));
          out.flush();
          lastLine = System.nanoTime();
        }
      }
    } catch (IOException e) {
      // The client went away; it resumes from the last version it read.
    }
  }

  private Response put(HttpExchange ex, String key) throws BadRequest {
    long ttlMs = ttl(query(ex));
    byte[] value = readBody(ex, Command.MAX_VALUE_BYTES, "value");
    if (opts.disk().refuse()) {
      return insufficientStorage();
    }
    Session s = session(ex);
    long expected = expectedVersion(ex, true);
    Command c =
        s.acknowledging(
            ttlMs == 0
                ? Command.put(now(), s.client(), s.seq(), key, value, expected)
                : Command.putWithTtl(now(), s.client(), s.seq(), key, value, expected, ttlMs));
    return writeOutcome(ex, await(loop.propose(c.encode(), trace(ex))), "version");
  }

  /** The {@code ttl_ms} parameter of a put, or 0 without one; nothing else is accepted. */
  private static long ttl(Map<String, String> query) throws BadRequest {
    for (String name : query.keySet()) {
      if (!name.equals("ttl_ms")) {
        throw new BadRequest(400, "unknown parameter " + name);
      }
    }
    String raw = query.get("ttl_ms");
    if (raw == null) {
      return 0;
    }
    try {
      long ttl = Long.parseLong(raw);
      if (ttl >= 1 && ttl <= Command.MAX_TTL_MS && raw.equals(Long.toString(ttl))) {
        return ttl;
      }
    } catch (NumberFormatException e) {
      // Reported below.
    }
    throw new BadRequest(400, "ttl_ms must be 1 to " + Command.MAX_TTL_MS);
  }

  private Response delete(HttpExchange ex, String key) throws BadRequest {
    Session s = session(ex);
    long expected = expectedVersion(ex, false);
    Command c = s.acknowledging(Command.delete(now(), s.client(), s.seq(), key, expected));
    return writeOutcome(ex, await(loop.propose(c.encode(), trace(ex))), "deleted_version");
  }

  /**
   * Applies a transaction: every write in {@code puts} and {@code deletes} if every clause in
   * {@code compares} holds, all at one log index, and nothing otherwise.
   *
   * <pre>
   * {"compares": [{"key": "a", "version": 12},
   *               {"key": "b", "relation": "not_equal", "value": "base64"}],
   *  "puts":     [{"key": "a", "value": "base64", "ttl_ms": 5000}],
   *  "deletes":  [{"key": "b"}]}
   * </pre>
   *
   * A clause compares the key's version when it has {@code version} and its value when it has
   * {@code value}; {@code relation} is {@code equal} (the default), {@code not_equal}, {@code less}
   * or {@code greater}. Every list is optional. The answer is 200 with the log index the writes
   * applied at, which is the new version of every key put, or 412 naming the first clause that
   * failed. Sessions work as for single writes.
   */
  private Response txn(HttpExchange ex) throws BadRequest {
    Map<String, String> q = rawQuery(ex);
    if (!q.isEmpty()) {
      throw new BadRequest(400, "unknown parameter " + q.keySet().iterator().next());
    }
    byte[] body = readBody(ex, MAX_TXN_BODY_BYTES, "transaction");
    Session s = session(ex);
    Object json;
    try {
      json = JsonReader.parse(body, TXN_JSON_DEPTH, TXN_JSON_VALUES);
    } catch (CodecException e) {
      throw new BadRequest(400, e.getMessage());
    }
    Map<String, Object> top = object(json, "the body", TXN_FIELDS);
    List<Command.Compare> compares = new ArrayList<>();
    for (Object o : array(top.get("compares"), "compares")) {
      compares.add(compareClause(o, "compares[" + compares.size() + "]"));
    }
    List<Command.Mutation> mutations = new ArrayList<>();
    List<Object> puts = array(top.get("puts"), "puts");
    for (int i = 0; i < puts.size(); i++) {
      String at = "puts[" + i + "]";
      Map<String, Object> p = object(puts.get(i), at, PUT_FIELDS);
      String key = jsonKey(p, at);
      byte[] value = base64(p.get("value"), at + ".value");
      long ttl = 0;
      if (p.containsKey("ttl_ms")) {
        ttl = integer(p.get("ttl_ms"), at + ".ttl_ms", 1, Command.MAX_TTL_MS);
      }
      try {
        mutations.add(new Command.Mutation(key, false, value, ttl));
      } catch (IllegalArgumentException e) {
        throw new BadRequest(400, at + ": " + e.getMessage());
      }
    }
    List<Object> deletes = array(top.get("deletes"), "deletes");
    for (int i = 0; i < deletes.size(); i++) {
      String at = "deletes[" + i + "]";
      mutations.add(
          Command.Mutation.delete(jsonKey(object(deletes.get(i), at, DELETE_FIELDS), at)));
    }
    if (!puts.isEmpty() && opts.disk().refuse()) {
      return insufficientStorage();
    }
    Command c;
    try {
      c = s.acknowledging(Command.txn(now(), s.client(), s.seq(), compares, mutations));
    } catch (IllegalArgumentException e) {
      throw new BadRequest(400, e.getMessage());
    }
    Outcome o = await(loop.propose(c.encode(), trace(ex)));
    if (!(o instanceof Outcome.Applied a)) {
      return failedWrite(ex, o);
    }
    Result r = Result.decode(a.result());
    return switch (r.status()) {
      case OK -> Response.json(200, Map.of("version", r.version()));
      case COMPARE_FAILED -> {
        Map<String, Object> m = fields("error", "compare failed", "failed_compare", r.version());
        // A retry under a session returns the first result; name the key only if this body has
        // the clause the number points at.
        if (r.version() < compares.size()) {
          m.put("key", compares.get((int) r.version()).key());
        }
        yield Response.json(412, m);
      }
      default -> writeOutcome(ex, o, "version");
    };
  }

  private static Command.Compare compareClause(Object o, String at) throws BadRequest {
    Map<String, Object> m = object(o, at, COMPARE_FIELDS);
    String key = jsonKey(m, at);
    Command.Relation relation = Command.Relation.EQUAL;
    if (m.containsKey("relation")) {
      String name = string(m.get("relation"), at + ".relation");
      relation =
          switch (name) {
            case "equal" -> Command.Relation.EQUAL;
            case "not_equal" -> Command.Relation.NOT_EQUAL;
            case "less" -> Command.Relation.LESS;
            case "greater" -> Command.Relation.GREATER;
            default ->
                throw new BadRequest(
                    400, at + ".relation must be equal, not_equal, less or greater");
          };
    }
    boolean hasVersion = m.containsKey("version");
    if (hasVersion == m.containsKey("value")) {
      throw new BadRequest(400, at + " needs exactly one of version and value");
    }
    if (hasVersion) {
      return Command.Compare.version(
          key, relation, integer(m.get("version"), at + ".version", 0, Long.MAX_VALUE));
    }
    try {
      return Command.Compare.value(key, relation, base64(m.get("value"), at + ".value"));
    } catch (IllegalArgumentException e) {
      throw new BadRequest(400, at + ": " + e.getMessage());
    }
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> object(Object o, String at, Set<String> allowed)
      throws BadRequest {
    if (!(o instanceof Map<?, ?> m)) {
      throw new BadRequest(400, at + " must be an object");
    }
    for (Object name : m.keySet()) {
      if (!allowed.contains(name)) {
        throw new BadRequest(400, at + " has unknown field " + name);
      }
    }
    return (Map<String, Object>) m;
  }

  /** A list that may be left out; {@code null} is not accepted in its place. */
  @SuppressWarnings("unchecked")
  private static List<Object> array(Object o, String at) throws BadRequest {
    if (o == null) {
      return List.of();
    }
    if (!(o instanceof List<?> l)) {
      throw new BadRequest(400, at + " must be an array");
    }
    return (List<Object>) l;
  }

  private static String string(Object o, String at) throws BadRequest {
    if (!(o instanceof String s)) {
      throw new BadRequest(400, at + " must be a string");
    }
    return s;
  }

  private static String jsonKey(Map<String, Object> m, String at) throws BadRequest {
    if (!m.containsKey("key")) {
      throw new BadRequest(400, at + " needs a key");
    }
    try {
      return Command.validateKey(string(m.get("key"), at + ".key"));
    } catch (IllegalArgumentException e) {
      throw new BadRequest(400, at + ".key: " + e.getMessage());
    }
  }

  private static long integer(Object o, String at, long min, long max) throws BadRequest {
    if (!(o instanceof Long v) || v < min || v > max) {
      throw new BadRequest(400, at + " must be an integer from " + min + " to " + max);
    }
    return v;
  }

  private static byte[] base64(Object o, String at) throws BadRequest {
    if (o == null) {
      throw new BadRequest(400, at + " is required");
    }
    try {
      return Base64.getDecoder().decode(string(o, at));
    } catch (IllegalArgumentException e) {
      throw new BadRequest(400, at + " must be base64");
    }
  }

  private Response register(HttpExchange ex) throws BadRequest {
    Outcome o = await(loop.propose(Command.register(now()).encode(), trace(ex)));
    if (o instanceof Outcome.Applied a) {
      return Response.json(201, Map.of("client_id", Result.decode(a.result()).version()));
    }
    return failedWrite(ex, o);
  }

  private long now() {
    return opts.clock().millis();
  }

  /** The request's trace, if it is traced. */
  private Optional<Trace> trace(HttpExchange ex) {
    return Optional.ofNullable(traces.get(ex));
  }

  /**
   * The session headers of a write. {@code acked} is the {@code Keel-Acked} header, the number up
   * to which the client has the answer to every request of its session, or -1 without it, which
   * means {@code seq - 1}: one request in flight at a time.
   */
  private record Session(long client, long seq, long acked) {
    /** {@code c} saying what the client has acknowledged, when the request says it. */
    Command acknowledging(Command c) {
      return acked < 0 ? c : c.withAcked(acked);
    }
  }

  private static Session session(HttpExchange ex) throws BadRequest {
    String client = ex.getRequestHeaders().getFirst("Keel-Client");
    String seq = ex.getRequestHeaders().getFirst("Keel-Seq");
    String acked = ex.getRequestHeaders().getFirst("Keel-Acked");
    if (client == null && seq == null) {
      if (acked != null) {
        throw new BadRequest(400, "Keel-Acked needs Keel-Client and Keel-Seq");
      }
      return new Session(0, 0, -1);
    }
    if (client == null || seq == null) {
      throw new BadRequest(400, "Keel-Client and Keel-Seq go together");
    }
    long c = positive(client, "Keel-Client");
    long s = positive(seq, "Keel-Seq");
    if (acked == null) {
      return new Session(c, s, -1);
    }
    long a = acked.trim().equals("0") ? 0 : positive(acked, "Keel-Acked");
    if (a >= s) {
      throw new BadRequest(400, "Keel-Acked must be below Keel-Seq");
    }
    return new Session(c, s, a);
  }

  private static long positive(String s, String name) throws BadRequest {
    try {
      long v = Long.parseLong(s.trim());
      if (v < 1) {
        throw new NumberFormatException();
      }
      return v;
    } catch (NumberFormatException e) {
      throw new BadRequest(400, name + " must be a positive integer");
    }
  }

  private static long expectedVersion(HttpExchange ex, boolean allowCreateOnly) throws BadRequest {
    String ifMatch = ex.getRequestHeaders().getFirst("If-Match");
    String ifNoneMatch = ex.getRequestHeaders().getFirst("If-None-Match");
    if (ifMatch != null && ifNoneMatch != null) {
      throw new BadRequest(400, "use either If-Match or If-None-Match");
    }
    if (ifNoneMatch != null) {
      if (!allowCreateOnly || !ifNoneMatch.trim().equals("*")) {
        throw new BadRequest(400, "only If-None-Match: * is supported, on PUT");
      }
      return Command.ABSENT;
    }
    if (ifMatch == null) {
      return Command.ANY_VERSION;
    }
    var m = VERSION.matcher(ifMatch.trim());
    if (!m.matches()) {
      throw new BadRequest(400, "If-Match must be a version number");
    }
    return Long.parseLong(m.group(1));
  }

  /** Reads the body, refusing it from the declared length alone if it is too large. */
  private static byte[] readBody(HttpExchange ex, int max, String what) throws BadRequest {
    String len = ex.getRequestHeaders().getFirst("Content-Length");
    if (len == null) {
      throw new BadRequest(411, "Content-Length is required");
    }
    long n;
    try {
      n = Long.parseLong(len.trim());
    } catch (NumberFormatException e) {
      throw new BadRequest(400, "bad Content-Length");
    }
    if (n < 0) {
      throw new BadRequest(400, "bad Content-Length");
    }
    if (n > max) {
      // Refused from the declared length, without buffering it. The body is read and thrown away
      // (up to a limit) only so that closing the connection does not reset it before the client
      // has read the 413.
      discard(ex, Math.min(n, 4L * max));
      throw new BadRequest(413, what + " larger than " + max + " bytes");
    }
    try (InputStream in = ex.getRequestBody()) {
      byte[] body = in.readNBytes((int) n);
      if (body.length != n) {
        throw new BadRequest(400, "body shorter than Content-Length");
      }
      return body;
    } catch (IOException e) {
      throw new BadRequest(400, "could not read the body");
    }
  }

  private static void discard(HttpExchange ex, long n) {
    try (InputStream in = ex.getRequestBody()) {
      byte[] buf = new byte[8192];
      long left = n;
      int r;
      while (left > 0 && (r = in.read(buf, 0, (int) Math.min(buf.length, left))) > 0) {
        left -= r;
      }
    } catch (IOException e) {
      // The client gave up, or the body was read and closed already.
    }
  }

  private <T> T await(CompletableFuture<T> f) throws BadRequest {
    try {
      return f.get(opts.requestTimeout().toMillis(), TimeUnit.MILLISECONDS);
    } catch (TimeoutException e) {
      throw new BadRequest(
          504, "timed out; the outcome is unknown, retry with the same Keel-Seq to be safe");
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new BadRequest(503, "interrupted");
    } catch (ExecutionException e) {
      throw new IllegalStateException(e.getCause());
    }
  }

  /**
   * A write refused because this node's data volume is above its high disk mark. Nothing was
   * proposed, so the write may be sent again under the same session number once space is freed.
   */
  private Response insufficientStorage() {
    return Response.error(507, opts.disk().reason());
  }

  private Response writeOutcome(HttpExchange ex, Outcome o, String versionField) {
    if (!(o instanceof Outcome.Applied a)) {
      return failedWrite(ex, o);
    }
    Result r = Result.decode(a.result());
    return switch (r.status()) {
      case OK ->
          Response.json(200, Map.of(versionField, r.version()))
              .with("ETag", "\"" + r.version() + "\"");
      case CONFLICT ->
          Response.json(412, fields("error", "version conflict", "current_version", r.version()));
      case SESSION_EXPIRED -> Response.error(410, "session expired; register a new one");
      case STALE -> Response.error(409, "request is older than one this session already completed");
      case INVALID -> Response.error(400, "invalid command");
      case COMPARE_FAILED ->
          Response.json(412, fields("error", "compare failed", "failed_compare", r.version()));
    };
  }

  private Response failedWrite(HttpExchange ex, Outcome o) {
    return switch (o) {
      case Outcome.NotLeader n -> redirect(ex, n.leaderHint());
      case Outcome.Unknown u ->
          Response.json(
                  503,
                  fields(
                      "error",
                      u.reason() + "; retry with the same Keel-Seq to be safe",
                      "outcome",
                      "unknown"))
              .with("Retry-After", "1");
      case Outcome.Rejected rj -> Response.error(503, rj.reason()).with("Retry-After", "1");
      case Outcome.Applied a -> throw new IllegalStateException("not a failure");
    };
  }

  private Response membershipOutcome(HttpExchange ex, Outcome o) {
    return switch (o) {
      case Outcome.Applied a ->
          Response.json(200, fields("index", a.index(), "members", membersJson()));
      case Outcome.Rejected r -> Response.error(409, r.reason());
      default -> failedWrite(ex, o);
    };
  }

  /** Points the client at the leader, keeping the path and query. */
  private Response redirect(HttpExchange ex, Optional<String> leader) {
    Optional<Member> m = leader.flatMap(id -> loop.status().config().member(id));
    if (m.isEmpty()) {
      return Response.error(503, "no leader is known yet").with("Retry-After", "1");
    }
    String target = scheme + "://" + m.get().clientAddress() + ex.getRequestURI().getRawPath();
    if (ex.getRequestURI().getRawQuery() != null) {
      target += "?" + ex.getRequestURI().getRawQuery();
    }
    return Response.json(307, fields("error", "not the leader", "leader", m.get().id()))
        .with("Location", target)
        .with("Keel-Leader", m.get().id());
  }

  private Response transferLeader(HttpExchange ex) throws BadRequest {
    String to = query(ex).get("to");
    Optional<String> target = Optional.empty();
    if (to != null) {
      try {
        target = Optional.of(Member.validateId(to));
      } catch (IllegalArgumentException e) {
        throw new BadRequest(400, "invalid member id in to");
      }
    }
    String from = loop.status().id();
    TransferOutcome o;
    try {
      o =
          loop.transferLeadership(target, opts.transferTimeout())
              .get(opts.transferTimeout().toMillis() + 1_000, TimeUnit.MILLISECONDS);
    } catch (TimeoutException e) {
      throw new BadRequest(504, "timed out; leadership may or may not have moved");
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new BadRequest(503, "interrupted");
    } catch (ExecutionException e) {
      throw new IllegalStateException(e.getCause());
    }
    return switch (o) {
      case TransferOutcome.Transferred t ->
          Response.json(200, fields("leader", t.leader(), "term", t.term(), "previous", from));
      case TransferOutcome.NotLeader n -> redirect(ex, n.leaderHint());
      case TransferOutcome.Rejected r -> Response.error(409, r.reason());
      case TransferOutcome.Failed f -> Response.error(503, f.reason()).with("Retry-After", "1");
    };
  }

  private Response addMember(HttpExchange ex) throws BadRequest {
    return membershipOutcome(ex, await(loop.addServer(learnerFromQuery(ex))));
  }

  /** The {@code max_feature_version} of a join, or {@link Feature#BASE} when it has none. */
  private static int joinerFeatureVersion(HttpExchange ex) throws BadRequest {
    String v = query(ex).get("max_feature_version");
    if (v == null) {
      return Feature.BASE.version();
    }
    try {
      return Feature.validate(Integer.parseInt(v));
    } catch (IllegalArgumentException e) {
      throw new BadRequest(400, "max_feature_version must be a whole number of 1 or more");
    }
  }

  private static Member learnerFromQuery(HttpExchange ex) throws BadRequest {
    Map<String, String> q = query(ex);
    try {
      return new Member(
          q.getOrDefault("id", ""),
          q.getOrDefault("peer", ""),
          q.getOrDefault("client", ""),
          false);
    } catch (IllegalArgumentException e) {
      throw new BadRequest(400, e.getMessage());
    }
  }

  /** How often {@code POST /v1/join} looks again while it waits for the server to be promoted. */
  static final long JOIN_POLL_MS = 10;

  /**
   * {@code POST /v1/join}: makes a server a voter, adding it as a learner first if it is not a
   * member. Unlike {@code POST /v1/members} it may be repeated: a server already in the
   * configuration with the same addresses is not added again. Adding it is answered with 202 as
   * soon as the change commits, since a new node finds its peers in the answer's member list; a
   * repeat is answered once the server is a voter in a committed configuration (200), or after the
   * request timeout with what it still waits for (202), so the caller asks again. Changes another
   * server's join or a leadership transfer has in progress are waited out the same way. An id that
   * is a member at other addresses gets 409: it belongs to another server, and the caller must pick
   * a new one.
   *
   * <p>{@code max_feature_version} is the highest cluster feature version the joining server
   * supports; a server that leaves it out is of a release from before feature versions and counts
   * as {@link Feature#BASE}. The leader refuses with 409 to add a server whose version is below the
   * cluster's, since it would be handed entries and snapshots it cannot read. A server that is
   * already a member is not checked again.
   */
  private Response join(HttpExchange ex) throws BadRequest {
    Member m = learnerFromQuery(ex);
    int supports = joinerFeatureVersion(ex);
    long deadline = System.nanoTime() + opts.requestTimeout().toNanos();
    while (true) {
      NodeStatus s = loop.status();
      if (s.role() != RaftNode.Role.LEADER) {
        return redirect(ex, s.leader().isEmpty() ? Optional.empty() : Optional.of(s.leader()));
      }
      String waiting;
      Optional<Member> current = s.config().member(m.id());
      if (current.isPresent()) {
        Member c = current.get();
        if (!c.peerAddress().equals(m.peerAddress())
            || !c.clientAddress().equals(m.clientAddress())) {
          return Response.error(
              409,
              m.id()
                  + " is already a member with peer "
                  + c.peerAddress()
                  + " and client "
                  + c.clientAddress()
                  + "; a new server needs a new id");
        }
        if (c.voter() && s.commitIndex() >= s.configIndex()) {
          return Response.json(200, joinJson(s, m.id(), true, null));
        }
        waiting = c.voter() ? "its promotion to commit" : "it to catch up and be promoted";
      } else {
        int cluster = kv.featureVersion();
        if (supports < cluster) {
          return Response.error(
              409,
              "the cluster is at feature version "
                  + cluster
                  + " and "
                  + m.id()
                  + " supports versions up to "
                  + supports
                  + "; start it with a release that supports version "
                  + cluster);
        }
        long leftMs = Math.max(1, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime()));
        Outcome o;
        try {
          o = loop.addServer(m).get(leftMs, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
          return Response.json(202, joinJson(s, m.id(), false, "its addition to commit"))
              .with("Retry-After", "1");
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new BadRequest(503, "interrupted");
        } catch (ExecutionException e) {
          throw new IllegalStateException(e.getCause());
        }
        if (o instanceof Outcome.Applied) {
          // Answer at once: a node with an empty directory finds its peers in this member list,
          // and cannot catch up, so cannot be promoted, before it has it.
          return Response.json(
                  202, joinJson(loop.status(), m.id(), false, "it to catch up and be promoted"))
              .with("Retry-After", "1");
        }
        if (!(o instanceof Outcome.Rejected r)) {
          return failedWrite(ex, o);
        }
        // Another change, or a leadership transfer, is under way; it ends on its own.
        waiting = r.reason();
      }
      if (System.nanoTime() >= deadline) {
        return Response.json(202, joinJson(s, m.id(), false, waiting)).with("Retry-After", "1");
      }
      try {
        Thread.sleep(JOIN_POLL_MS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new BadRequest(503, "interrupted");
      }
    }
  }

  private Map<String, Object> joinJson(NodeStatus s, String id, boolean voter, String waiting) {
    Map<String, Object> m = fields("id", id, "voter", voter);
    if (waiting != null) {
      m.put("waiting_for", waiting);
    }
    m.put("cluster_id", clusterId.get().orElse(null));
    m.put("config_index", s.configIndex());
    m.put("members", membersJson(s));
    return m;
  }

  private Map<String, Object> statusJson() {
    NodeStatus s = loop.status();
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("id", s.id());
    m.put("cluster_id", clusterId.get().orElse(null));
    m.put("role", s.role().name().toLowerCase(Locale.ROOT));
    m.put("term", s.term());
    m.put("leader", s.leader().isEmpty() ? null : s.leader());
    m.put("commit_index", s.commitIndex());
    m.put("applied_index", s.appliedIndex());
    m.put("last_index", s.lastIndex());
    m.put("snapshot_index", s.snapshotIndex());
    m.put("feature_version", kv.featureVersion());
    m.put("max_feature_version", kv.maxFeatureVersion());
    m.put("members", membersJson());
    return m;
  }

  private static Map<String, Object> readinessJson(NodeLoop.Readiness r, DiskWatermark disk) {
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("ready", r.ready());
    m.put("reasons", r.reasons());
    m.put("role", r.role().name().toLowerCase(Locale.ROOT));
    m.put("leader", r.leader().isEmpty() ? null : r.leader());
    m.put("apply_lag", r.applyLag());
    m.put("max_apply_lag", r.maxApplyLag());
    m.put("slow_follower_ms", r.slowFollowerMs());
    m.put("slow_followers", r.slowFollowers().stream().map(FollowerTracker.Health::id).toList());
    m.put(
        "followers",
        r.followers().stream()
            .map(
                f -> {
                  Map<String, Object> fm = new LinkedHashMap<>();
                  fm.put("id", f.id());
                  fm.put("match_index", f.match());
                  fm.put("lag", f.lag());
                  fm.put("delay_ms", f.delayMillis());
                  fm.put("snapshot", f.snapshot());
                  fm.put("slow", f.slow());
                  return fm;
                })
            .toList());
    if (disk.enabled()) {
      // A node refusing writes for space still serves reads and deletes, so it stays ready; the
      // probe says why its writes fail.
      DiskWatermark.State d = disk.state();
      Map<String, Object> dm = new LinkedHashMap<>();
      dm.put("writes_refused", d.refusing());
      dm.put("usable_bytes", d.usable());
      dm.put("total_bytes", d.total());
      dm.put("high_mark", disk.marks().high().toString());
      dm.put("low_mark", disk.marks().low().toString());
      m.put("disk", dm);
    }
    return m;
  }

  private List<Map<String, Object>> membersJson() {
    return membersJson(loop.status());
  }

  private static List<Map<String, Object>> membersJson(NodeStatus s) {
    return s.config().members().stream()
        .map(
            mem -> {
              Map<String, Object> m = new LinkedHashMap<>();
              m.put("id", mem.id());
              m.put("peer", mem.peerAddress());
              m.put("client", mem.clientAddress());
              m.put("voter", mem.voter());
              return m;
            })
        .toList();
  }

  @Override
  public void close() {
    kv.watches().close();
    server.stop(0);
    executor.shutdownNow();
  }
}
