package io.github.laiwf94.keel.client;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;

/**
 * A client for one keel cluster. It finds the leader by following redirects, retries on leader
 * changes and timeouts, and keeps a session so that a retried write applies at most once.
 *
 * <p>A client is safe to share between threads, and calls from different threads run at the same
 * time. Up to {@link #WINDOW} writes of its session are in flight at once: each takes the next
 * sequence number, and each tells the cluster, in {@code Keel-Acked}, the number up to which the
 * client has every answer, so the cluster keeps the result of every request still in flight and a
 * retry of any of them returns its own first result. A further write waits until it fits in the
 * window, which runs from the oldest write still in flight, so one slow write holds back the rest
 * rather than being forgotten. Writes in flight together may apply in any order; a thread that
 * needs one write to follow another waits for the first answer. {@link #putAsync} and {@link
 * #deleteAsync} start a write on a virtual thread, so one caller can keep many in flight.
 */
public final class KeelClient implements AutoCloseable {
  /**
   * Client settings.
   *
   * @param endpoints base URLs of some or all nodes: all {@code https://} or all {@code http://}
   * @param retryFor how long one call keeps retrying before giving up
   * @param tls the trust for {@code https://} endpoints, usually {@code Tls.trusting(caFile)} to
   *     pin the cluster's CA; empty to trust the JDK's default CAs. The server certificate is
   *     always verified, including that it names the host dialled.
   */
  public record Options(
      List<URI> endpoints,
      Optional<String> token,
      Duration requestTimeout,
      Duration retryFor,
      Optional<SSLContext> tls) {
    public Options {
      if (endpoints.isEmpty()) {
        throw new IllegalArgumentException("at least one endpoint is needed");
      }
      endpoints = List.copyOf(endpoints);
      long https = endpoints.stream().filter(u -> "https".equals(u.getScheme())).count();
      for (URI u : endpoints) {
        if (!"https".equals(u.getScheme()) && !"http".equals(u.getScheme())) {
          throw new IllegalArgumentException("endpoint must be http:// or https://: " + u);
        }
      }
      if (https != 0 && https != endpoints.size()) {
        throw new IllegalArgumentException("endpoints must be all https:// or all http://");
      }
      if (tls.isPresent() && https == 0) {
        throw new IllegalArgumentException("a TLS trust is given but no endpoint is https://");
      }
    }

    /** Plain settings with the JDK's default trust for any {@code https://} endpoint. */
    public Options(
        List<URI> endpoints, Optional<String> token, Duration requestTimeout, Duration retryFor) {
      this(endpoints, token, requestTimeout, retryFor, Optional.empty());
    }
  }

  /** A value and its version. */
  public static final class Versioned {
    private final byte[] value;
    private final long version;

    Versioned(byte[] value, long version) {
      this.value = value;
      this.version = version;
    }

    public byte[] value() {
      return value.clone();
    }

    public String text() {
      return new String(value, StandardCharsets.UTF_8);
    }

    public long version() {
      return version;
    }
  }

  /**
   * Writes of one session in flight at once: the window the cluster keeps results for. A write
   * numbered more than this above the client's acknowledged floor would make the cluster forget the
   * oldest one in flight.
   */
  public static final int WINDOW = 64;

  private static final Pattern NUMBER_FIELD = Pattern.compile("\"(\\w+)\":(-?\\d+)");

  private final Options opts;
  private final HttpClient http;
  // Guards current and next, the node requests go to.
  private final Object route = new Object();
  private URI current;
  private int next;
  // Guards the session: its id, the last number given out and the numbers still in flight.
  private final ReentrantLock session = new ReentrantLock();
  private final Condition windowMoved = session.newCondition();
  private final TreeSet<Long> inFlight = new TreeSet<>();
  private long clientId;
  private long seq;
  private final ExecutorService async = Executors.newVirtualThreadPerTaskExecutor();
  // Every attempt's outcome by HTTP status, 0 for an attempt that got no response.
  private final ConcurrentHashMap<Integer, LongAdder> responses = new ConcurrentHashMap<>();

  public KeelClient(Options opts) {
    this.opts = opts;
    HttpClient.Builder b =
        HttpClient.newBuilder()
            .connectTimeout(opts.requestTimeout())
            .version(HttpClient.Version.HTTP_1_1)
            .followRedirects(HttpClient.Redirect.NEVER);
    opts.tls().ifPresent(b::sslContext);
    SSLParameters tls13 = new SSLParameters();
    tls13.setProtocols(new String[] {"TLSv1.3"});
    this.http = b.sslParameters(tls13).build();
    this.current = opts.endpoints().get(0);
  }

  /** The node the client is talking to now; after a write this is usually the leader. */
  public URI current() {
    synchronized (route) {
      return current;
    }
  }

  private void moveTo(URI to) {
    synchronized (route) {
      current = to;
    }
  }

  /**
   * Moves to the next endpoint, unless another call already moved away from {@code from}, so that
   * calls failing together on one node skip it once rather than once each.
   */
  private void rotate(URI from) {
    synchronized (route) {
      if (current.equals(from)) {
        next = (next + 1) % opts.endpoints().size();
        current = opts.endpoints().get(next);
      }
    }
  }

  /**
   * Registers a session; later writes from this client are applied at most once. It waits for the
   * writes of the previous session still in flight to finish first.
   */
  public long openSession() throws KeelException, InterruptedException {
    session.lockInterruptibly();
    try {
      while (!inFlight.isEmpty()) {
        windowMoved.await();
      }
      HttpResponse<byte[]> r = call("POST", "/v1/sessions", null, List.of(), 0);
      clientId = field(r, "client_id");
      seq = 0;
      return clientId;
    } finally {
      session.unlock();
    }
  }

  /**
   * How many responses of each HTTP status this client has received since it was made, counting
   * every attempt, retries and redirects included; status 0 counts attempts that got no response
   * because they timed out or the connection failed. It shows what a caller's successful calls hid,
   * such as how often an overloaded node asked the client to wait. Watch streams are not counted.
   */
  public SortedMap<Integer, Long> responses() {
    SortedMap<Integer, Long> out = new TreeMap<>();
    for (Map.Entry<Integer, LongAdder> e : responses.entrySet()) {
      out.put(e.getKey(), e.getValue().sum());
    }
    return out;
  }

  private void count(int status) {
    responses.computeIfAbsent(status, k -> new LongAdder()).increment();
  }

  /** Writes in flight on this client's session now. */
  public int inFlight() {
    session.lock();
    try {
      return inFlight.size();
    } finally {
      session.unlock();
    }
  }

  public long put(String key, byte[] value) throws KeelException, InterruptedException {
    return write("PUT", key, "", value, List.of(), "version");
  }

  /**
   * Starts {@link #put(String, byte[])} on a virtual thread. The future fails with a {@link
   * java.util.concurrent.CompletionException} around the {@link KeelException} the call threw.
   */
  public CompletableFuture<Long> putAsync(String key, byte[] value) {
    return async(() -> put(key, value));
  }

  /** Starts {@link #delete(String)} on a virtual thread, as {@link #putAsync} does. */
  public CompletableFuture<Long> deleteAsync(String key) {
    return async(() -> delete(key));
  }

  @FunctionalInterface
  private interface Call<T> {
    T run() throws KeelException, InterruptedException;
  }

  private <T> CompletableFuture<T> async(Call<T> c) {
    CompletableFuture<T> f = new CompletableFuture<>();
    try {
      async.execute(
          () -> {
            try {
              f.complete(c.run());
            } catch (KeelException | RuntimeException e) {
              f.completeExceptionally(e);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              f.completeExceptionally(e);
            }
          });
    } catch (RejectedExecutionException e) {
      f.completeExceptionally(new IllegalStateException("the client is closed", e));
    }
    return f;
  }

  /**
   * Writes a value that expires {@code ttl} after the leader applies the write, by the leader's
   * clock as recorded in the log, so every node drops it at the same point. Writing the key again
   * without a TTL keeps it for good.
   */
  public long put(String key, byte[] value, Duration ttl)
      throws KeelException, InterruptedException {
    return write("PUT", key, ttlQuery(ttl), value, List.of(), "version");
  }

  /** Writes only if the key's version is {@code expected} (0 means "only if absent"). */
  public long putIf(String key, byte[] value, long expected)
      throws KeelException, InterruptedException {
    return write("PUT", key, "", value, ifVersion(expected), "version");
  }

  /**
   * {@link #putIf(String, byte[], long)} with a TTL as in {@link #put(String, byte[], Duration)}.
   */
  public long putIf(String key, byte[] value, long expected, Duration ttl)
      throws KeelException, InterruptedException {
    return write("PUT", key, ttlQuery(ttl), value, ifVersion(expected), "version");
  }

  private static List<String> ifVersion(long expected) {
    return expected == 0
        ? List.of("If-None-Match", "*")
        : List.of("If-Match", "\"" + expected + "\"");
  }

  private static String ttlQuery(Duration ttl) {
    return "?ttl_ms=" + Txn.ttlMillis(ttl);
  }

  /**
   * Reads one page of a range of keys in key order (by UTF-8 bytes). Pass the page's {@link
   * Page#nextPageToken()} back with the same scan for the next page. Each page is a read of its own
   * at the scan's consistency, so a key written between two pages shows up if it sorts after the
   * token.
   */
  public Page scan(Scan scan, Optional<String> pageToken)
      throws KeelException, InterruptedException {
    StringBuilder q = new StringBuilder("/v1/kv?");
    q.append("prefix=").append(encode(scan.prefix()));
    if (!scan.start().isEmpty()) {
      q.append("&start=").append(encode(scan.start()));
    }
    scan.end().ifPresent(e -> q.append("&end=").append(encode(e)));
    q.append("&limit=").append(scan.limit());
    if (scan.keysOnly()) {
      q.append("&keys_only=true");
    }
    q.append("&consistency=").append(encode(scan.consistency()));
    pageToken.ifPresent(t -> q.append("&page_token=").append(encode(t)));
    HttpResponse<byte[]> r = call("GET", q.toString(), null, List.of(), 0);
    long applied = Long.parseLong(r.headers().firstValue("Keel-Applied-Index").orElse("0"));
    return Page.parse(r.body(), applied);
  }

  /** Reads every page of a scan and returns all the entries, in key order. */
  public List<KeyValue> scanAll(Scan scan) throws KeelException, InterruptedException {
    List<KeyValue> all = new ArrayList<>();
    Optional<String> token = Optional.empty();
    do {
      Page p = scan(scan, token);
      all.addAll(p.kvs());
      token = p.nextPageToken();
    } while (token.isPresent());
    return all;
  }

  /**
   * Applies a transaction: all its writes at one log index if every condition holds, and nothing
   * otherwise. Under a session a retry returns the first result, success or failure.
   */
  public TxnResult txn(Txn txn) throws KeelException, InterruptedException {
    byte[] body = txn.json();
    long n = begin();
    try {
      HttpResponse<byte[]> r = call("POST", "/v1/txn", body, sessionHeaders(n, List.of()), 412);
      return TxnResult.parse(r.statusCode(), r.body());
    } finally {
      end(n);
    }
  }

  /**
   * Watches one key from version {@code fromVersion}, or from now when it is 0. See {@link
   * #watch(Watch.Target, long, Duration)}.
   */
  public Watch watchKey(String key, long fromVersion) {
    return watch(Watch.Target.key(key), fromVersion, Watch.DEFAULT_IDLE_TIMEOUT);
  }

  /** Watches the keys that begin with {@code prefix}; the empty prefix watches every key. */
  public Watch watchPrefix(String prefix, long fromVersion) {
    return watch(Watch.Target.prefix(prefix), fromVersion, Watch.DEFAULT_IDLE_TIMEOUT);
  }

  /**
   * Opens a watch that streams the changes to {@code target} from version {@code fromVersion}, or
   * from the node's current index when it is 0. Any node serves watches; when a stream breaks or
   * sends nothing for {@code idleTimeout}, the watch moves to the next endpoint and resumes after
   * the last version it read, so no change is repeated or skipped. A watch runs beside this
   * client's other calls and does not wait for them; close it before the client.
   */
  public Watch watch(Watch.Target target, long fromVersion, Duration idleTimeout) {
    if (fromVersion < 0) {
      throw new IllegalArgumentException("fromVersion must not be negative");
    }
    return new Watch(http, opts, current(), target, fromVersion, idleTimeout, KeelClient::encode);
  }

  /** Deletes a key; returns the version removed, or 0 if it was absent. */
  public long delete(String key) throws KeelException, InterruptedException {
    return write("DELETE", key, "", null, List.of(), "deleted_version");
  }

  public Optional<Versioned> get(String key, String consistency)
      throws KeelException, InterruptedException {
    HttpResponse<byte[]> r =
        call("GET", "/v1/kv/" + encode(key) + "?consistency=" + consistency, null, List.of(), 404);
    if (r.statusCode() == 404) {
      return Optional.empty();
    }
    long version = Long.parseLong(r.headers().firstValue("Keel-Version").orElse("0"));
    return Optional.of(new Versioned(r.body(), version));
  }

  /** The raw JSON of {@code GET /v1/status} from the current node. */
  public String status() throws KeelException, InterruptedException {
    return text(call("GET", "/v1/status", null, List.of(), 0));
  }

  private static String text(HttpResponse<byte[]> r) {
    return new String(r.body(), StandardCharsets.UTF_8);
  }

  /** Adds a server as a learner; needs the admin token. Returns the new member list as JSON. */
  public String addMember(String id, String peer, String client)
      throws KeelException, InterruptedException {
    String q = "?id=" + encode(id) + "&peer=" + encode(peer) + "&client=" + encode(client);
    return text(call("POST", "/v1/members" + q, null, List.of(), 0));
  }

  /**
   * Asks the cluster to make a server a voter, adding it as a learner first if it is not a member;
   * needs the admin token. Safe to repeat. Returns the answer's JSON: {@code "voter":true} once the
   * server votes in a committed configuration, or {@code "voter":false} with {@code waiting_for}
   * when the cluster's request timeout passed first, in which case the caller asks again.
   */
  public String join(String id, String peer, String client)
      throws KeelException, InterruptedException {
    String q = "?id=" + encode(id) + "&peer=" + encode(peer) + "&client=" + encode(client);
    return text(call("POST", "/v1/join" + q, null, List.of(), 202));
  }

  /**
   * Like {@link #join(String, String, String)}, for a server that supports cluster feature versions
   * up to {@code maxFeatureVersion}. The cluster refuses, with a {@link KeelException} of status
   * 409, a server whose version is below the cluster's; the three-argument form counts as version
   * 1, a release from before feature versions.
   */
  public String join(String id, String peer, String client, int maxFeatureVersion)
      throws KeelException, InterruptedException {
    String q =
        "?id="
            + encode(id)
            + "&peer="
            + encode(peer)
            + "&client="
            + encode(client)
            + "&max_feature_version="
            + maxFeatureVersion;
    return text(call("POST", "/v1/join" + q, null, List.of(), 202));
  }

  /** The raw JSON of {@code GET /v1/members} from the current node. */
  public String members() throws KeelException, InterruptedException {
    return text(call("GET", "/v1/members", null, List.of(), 0));
  }

  /**
   * Hands leadership to {@code to}, or to the most caught-up voter if it is empty; needs the admin
   * token. Returns the answer's JSON with the new {@code leader}, its {@code term} and the {@code
   * previous} leader. Naming a node is safe to repeat: a node asked to hand over to itself answers
   * that it leads.
   */
  public String transferLeader(Optional<String> to) throws KeelException, InterruptedException {
    String q = to.map(id -> "?to=" + encode(id)).orElse("");
    return text(call("POST", "/v1/leader" + q, null, List.of(), 0));
  }

  /**
   * Streams {@code GET /v1/backup} into {@code file}, replacing whatever it held; needs the admin
   * token. Only a 200 answer is written to the file, so it never holds an error message, and an
   * attempt cut short is started again from the beginning until {@link Options#retryFor} runs out.
   * The bytes are not checked here: {@code Backup.verify} does that. Returns the backup's index.
   */
  public long backup(Path file) throws KeelException, InterruptedException {
    HttpResponse.BodyHandler<byte[]> toFile =
        info ->
            info.statusCode() == 200
                ? HttpResponse.BodySubscribers.mapping(
                    HttpResponse.BodySubscribers.ofFile(
                        file,
                        StandardOpenOption.CREATE,
                        StandardOpenOption.WRITE,
                        StandardOpenOption.TRUNCATE_EXISTING),
                    written -> new byte[0])
                : HttpResponse.BodySubscribers.ofByteArray();
    HttpResponse<byte[]> r = call("GET", "/v1/backup", null, List.of(), 0, toFile);
    return r.headers()
        .firstValueAsLong("Keel-Backup-Index")
        .orElseThrow(
            () -> new KeelException("the backup answer has no Keel-Backup-Index", 200, false));
  }

  /** Removes a server; needs the admin token. Returns the new member list as JSON. */
  public String removeMember(String id) throws KeelException, InterruptedException {
    return text(call("DELETE", "/v1/members/" + encode(id), null, List.of(), 0));
  }

  private long write(
      String method, String key, String query, byte[] body, List<String> headers, String field)
      throws KeelException, InterruptedException {
    long n = begin();
    try {
      List<String> h = sessionHeaders(n, headers);
      HttpResponse<byte[]> r = call(method, "/v1/kv/" + encode(key) + query, body, h, 0);
      return field(r, field);
    } finally {
      end(n);
    }
  }

  /**
   * Takes the next sequence number of the session, waiting until it is within {@link #WINDOW} of
   * the oldest write in flight. Returns 0, and waits for nothing, without a session.
   */
  private long begin() throws InterruptedException {
    session.lockInterruptibly();
    try {
      if (clientId == 0) {
        return 0;
      }
      while (!inFlight.isEmpty() && seq + 1 - inFlight.first() >= WINDOW) {
        windowMoved.await();
      }
      long n = ++seq;
      inFlight.add(n);
      return n;
    } finally {
      session.unlock();
    }
  }

  /** Marks write {@code n} answered, one way or the other, which may move the window. */
  private void end(long n) {
    if (n == 0) {
      return;
    }
    session.lock();
    try {
      inFlight.remove(n);
      windowMoved.signalAll();
    } finally {
      session.unlock();
    }
  }

  /**
   * Session headers for write {@code n}, fixed once so that its retries share them. {@code
   * Keel-Acked} goes out only when other writes are in flight below {@code n}; without it the
   * cluster takes the client to have every answer below {@code n}.
   */
  private List<String> sessionHeaders(long n, List<String> headers) {
    List<String> h = new ArrayList<>(headers);
    if (n == 0) {
      return h;
    }
    long acked;
    long id;
    session.lock();
    try {
      acked = inFlight.first() - 1;
      id = clientId;
    } finally {
      session.unlock();
    }
    h.add("Keel-Client");
    h.add(Long.toString(id));
    h.add("Keel-Seq");
    h.add(Long.toString(n));
    if (acked != n - 1) {
      h.add("Keel-Acked");
      h.add(Long.toString(acked));
    }
    return h;
  }

  static String encode(String key) {
    return URLEncoder.encode(key, StandardCharsets.UTF_8).replace("+", "%20");
  }

  private static long field(HttpResponse<byte[]> r, String name) {
    Matcher m = NUMBER_FIELD.matcher(new String(r.body(), StandardCharsets.UTF_8));
    while (m.find()) {
      if (m.group(1).equals(name)) {
        return Long.parseLong(m.group(2));
      }
    }
    throw new IllegalStateException("response has no " + name);
  }

  /**
   * Sends a request, following redirects and retrying until a definite answer or the deadline.
   * Writes are retried with the same headers, so a write under a session keeps its sequence.
   */
  private HttpResponse<byte[]> call(
      String method, String path, byte[] body, List<String> headers, int alsoOk)
      throws KeelException, InterruptedException {
    return call(method, path, body, headers, alsoOk, HttpResponse.BodyHandlers.ofByteArray());
  }

  /**
   * {@link #call(String, String, byte[], List, int)} with the body read by {@code handler}, which
   * must give the body as bytes for every answer but the ones that end the call.
   */
  private HttpResponse<byte[]> call(
      String method,
      String path,
      byte[] body,
      List<String> headers,
      int alsoOk,
      HttpResponse.BodyHandler<byte[]> handler)
      throws KeelException, InterruptedException {
    long deadline = System.nanoTime() + opts.retryFor().toNanos();
    long backoffMs = 10;
    String lastError = "no attempt made";
    int lastStatus = 0;
    boolean unknown = false;
    while (System.nanoTime() < deadline) {
      URI at = current();
      HttpRequest.Builder b =
          HttpRequest.newBuilder(at.resolve(path))
              .timeout(opts.requestTimeout())
              .method(
                  method,
                  body == null
                      ? HttpRequest.BodyPublishers.noBody()
                      : HttpRequest.BodyPublishers.ofByteArray(body));
      opts.token().ifPresent(t -> b.header("Authorization", "Bearer " + t));
      for (int i = 0; i < headers.size(); i += 2) {
        b.header(headers.get(i), headers.get(i + 1));
      }
      HttpResponse<byte[]> r;
      try {
        r = http.send(b.build(), handler);
      } catch (HttpTimeoutException e) {
        count(0);
        lastError = "timed out talking to " + at;
        unknown |= !"GET".equals(method);
        rotate(at);
        continue;
      } catch (IOException e) {
        count(0);
        lastError = "cannot reach " + at + ": " + e.getMessage();
        // The request may have reached the server before the connection broke.
        unknown |= !"GET".equals(method);
        rotate(at);
        sleep(backoffMs);
        backoffMs = Math.min(backoffMs * 2, 500);
        continue;
      }
      int s = r.statusCode();
      count(s);
      lastStatus = s;
      if (s == 200 || s == 201 || (alsoOk != 0 && s == alsoOk)) {
        return r;
      }
      if (s == 307) {
        Optional<String> loc = r.headers().firstValue("Location");
        if (loc.isPresent()) {
          URI l = URI.create(loc.get());
          if (!at.getScheme().equals(l.getScheme())) {
            // Following https to http would send the token and the data in the clear.
            throw new KeelException(
                "refusing a redirect from " + at + " to " + loc.get() + ": scheme changed",
                s,
                unknown);
          }
          moveTo(URI.create(l.getScheme() + "://" + l.getRawAuthority()));
          continue;
        }
      }
      String text = new String(r.body(), StandardCharsets.UTF_8);
      if (s == 412) {
        long currentVersion = 0;
        Matcher m = NUMBER_FIELD.matcher(text);
        while (m.find()) {
          if (m.group(1).equals("current_version")) {
            currentVersion = Long.parseLong(m.group(2));
          }
        }
        throw new KeelException.Conflict(currentVersion);
      }
      if (s == 429) {
        // Over this node's rate limit for the client's address or token. Nothing was done, so the
        // request is sent again, to the same node, once the pause it asks for has passed.
        lastError = text.trim();
        long leftMs = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
        long pauseMs = Math.max(retryAfterMs(r), 1);
        if (pauseMs > leftMs) {
          break;
        }
        Thread.sleep(pauseMs);
        continue;
      }
      if (s == 503 || s == 504) {
        lastError = text.trim();
        unknown |= text.contains("unknown") || s == 504;
        if (text.contains("overloaded")) {
          // The node took nothing and asks for a pause. Other nodes would only send the write back
          // to it, so the client stays and waits as long as it is asked to, or until its deadline.
          long pauseMs = retryAfterMs(r);
          long leftMs = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
          sleep(Math.max(0, Math.min(Math.max(pauseMs, backoffMs), leftMs)));
          backoffMs = Math.min(backoffMs * 2, 500);
          continue;
        }
        if (text.contains("no leader")) {
          rotate(at);
        }
        sleep(backoffMs);
        backoffMs = Math.min(backoffMs * 2, 500);
        continue;
      }
      // A definite refusal: 4xx other than the cases above, or 507 from a node whose disk is past
      // its high mark. A 410 or a 507 after a retry means the first attempt may have applied.
      throw new KeelException(text.trim(), s, unknown && (s == 410 || s == 507));
    }
    throw new KeelException("gave up: " + lastError, lastStatus, unknown);
  }

  /**
   * The pause a response asks for: {@code Keel-Retry-After-Ms} when it has one, else {@code
   * Retry-After} in whole seconds; 0 without either. At most a minute.
   */
  static long retryAfterMs(HttpResponse<?> r) {
    Optional<String> ms = r.headers().firstValue("Keel-Retry-After-Ms");
    if (ms.isPresent()) {
      try {
        return Math.min(Math.max(Long.parseLong(ms.get().trim()), 0), 60_000);
      } catch (NumberFormatException e) {
        // Fall back to Retry-After.
      }
    }
    Optional<String> v = r.headers().firstValue("Retry-After");
    if (v.isEmpty()) {
      return 0;
    }
    try {
      // An HTTP date is allowed too, but keel sends seconds; a date or garbage counts as none.
      return TimeUnit.SECONDS.toMillis(Math.min(Math.max(Long.parseLong(v.get().trim()), 0), 60));
    } catch (NumberFormatException e) {
      return 0;
    }
  }

  private static void sleep(long ms) throws InterruptedException {
    Thread.sleep(ms + ThreadLocalRandom.current().nextLong(ms / 2 + 1));
  }

  @Override
  public void close() {
    async.shutdownNow();
    http.close();
  }
}
