package io.github.laiwf94.keel.client;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;

/**
 * A client for one keel cluster. It finds the leader by following redirects, retries on leader
 * changes and timeouts, and keeps a session so that a retried write applies at most once.
 *
 * <p>Requests on one client are serialized: a session allows one outstanding request, which is what
 * makes "same sequence number, same result" sufficient. Use one client per thread.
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

  private static final Pattern NUMBER_FIELD = Pattern.compile("\"(\\w+)\":(-?\\d+)");

  private final Options opts;
  private final HttpClient http;
  private final ReentrantLock lock = new ReentrantLock();
  private URI current;
  private int next;
  private long clientId;
  private long seq;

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
    lock.lock();
    try {
      return current;
    } finally {
      lock.unlock();
    }
  }

  /** Runs one call while holding the lock, so calls on this client never overlap. */
  private <T> T locked(Call<T> c) throws KeelException, InterruptedException {
    lock.lockInterruptibly();
    try {
      return c.run();
    } finally {
      lock.unlock();
    }
  }

  @FunctionalInterface
  private interface Call<T> {
    T run() throws KeelException, InterruptedException;
  }

  /** Registers a session; later writes from this client are applied at most once. */
  public long openSession() throws KeelException, InterruptedException {
    return locked(
        () -> {
          HttpResponse<byte[]> r = call("POST", "/v1/sessions", null, List.of(), 0);
          clientId = field(r, "client_id");
          seq = 0;
          return clientId;
        });
  }

  public long put(String key, byte[] value) throws KeelException, InterruptedException {
    return locked(() -> write("PUT", key, "", value, List.of(), "version"));
  }

  /**
   * Writes a value that expires {@code ttl} after the leader applies the write, by the leader's
   * clock as recorded in the log, so every node drops it at the same point. Writing the key again
   * without a TTL keeps it for good.
   */
  public long put(String key, byte[] value, Duration ttl)
      throws KeelException, InterruptedException {
    String q = ttlQuery(ttl);
    return locked(() -> write("PUT", key, q, value, List.of(), "version"));
  }

  /** Writes only if the key's version is {@code expected} (0 means "only if absent"). */
  public long putIf(String key, byte[] value, long expected)
      throws KeelException, InterruptedException {
    return locked(() -> write("PUT", key, "", value, ifVersion(expected), "version"));
  }

  /**
   * {@link #putIf(String, byte[], long)} with a TTL as in {@link #put(String, byte[], Duration)}.
   */
  public long putIf(String key, byte[] value, long expected, Duration ttl)
      throws KeelException, InterruptedException {
    String q = ttlQuery(ttl);
    return locked(() -> write("PUT", key, q, value, ifVersion(expected), "version"));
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
    HttpResponse<byte[]> r = locked(() -> call("GET", q.toString(), null, List.of(), 0));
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
    HttpResponse<byte[]> r =
        locked(() -> call("POST", "/v1/txn", body, sessionHeaders(List.of()), 412));
    return TxnResult.parse(r.statusCode(), r.body());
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
    return locked(() -> write("DELETE", key, "", null, List.of(), "deleted_version"));
  }

  public Optional<Versioned> get(String key, String consistency)
      throws KeelException, InterruptedException {
    HttpResponse<byte[]> r =
        locked(
            () ->
                call(
                    "GET",
                    "/v1/kv/" + encode(key) + "?consistency=" + consistency,
                    null,
                    List.of(),
                    404));
    if (r.statusCode() == 404) {
      return Optional.empty();
    }
    long version = Long.parseLong(r.headers().firstValue("Keel-Version").orElse("0"));
    return Optional.of(new Versioned(r.body(), version));
  }

  /** The raw JSON of {@code GET /v1/status} from the current node. */
  public String status() throws KeelException, InterruptedException {
    return text(locked(() -> call("GET", "/v1/status", null, List.of(), 0)));
  }

  private static String text(HttpResponse<byte[]> r) {
    return new String(r.body(), StandardCharsets.UTF_8);
  }

  /** Adds a server as a learner; needs the admin token. Returns the new member list as JSON. */
  public String addMember(String id, String peer, String client)
      throws KeelException, InterruptedException {
    String q = "?id=" + encode(id) + "&peer=" + encode(peer) + "&client=" + encode(client);
    return text(locked(() -> call("POST", "/v1/members" + q, null, List.of(), 0)));
  }

  /** Removes a server; needs the admin token. Returns the new member list as JSON. */
  public String removeMember(String id) throws KeelException, InterruptedException {
    return text(locked(() -> call("DELETE", "/v1/members/" + encode(id), null, List.of(), 0)));
  }

  private long write(
      String method, String key, String query, byte[] body, List<String> headers, String field)
      throws KeelException, InterruptedException {
    List<String> h = sessionHeaders(headers);
    HttpResponse<byte[]> r = call(method, "/v1/kv/" + encode(key) + query, body, h, 0);
    return field(r, field);
  }

  /** Session headers for the next write, numbered once so that its retries share the number. */
  private List<String> sessionHeaders(List<String> headers) {
    List<String> h = new ArrayList<>(headers);
    if (clientId != 0) {
      h.add("Keel-Client");
      h.add(Long.toString(clientId));
      h.add("Keel-Seq");
      h.add(Long.toString(++seq));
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
    long deadline = System.nanoTime() + opts.retryFor().toNanos();
    long backoffMs = 10;
    String lastError = "no attempt made";
    int lastStatus = 0;
    boolean unknown = false;
    while (System.nanoTime() < deadline) {
      HttpRequest.Builder b =
          HttpRequest.newBuilder(current.resolve(path))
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
        r = http.send(b.build(), HttpResponse.BodyHandlers.ofByteArray());
      } catch (HttpTimeoutException e) {
        lastError = "timed out talking to " + current;
        unknown |= !"GET".equals(method);
        rotate();
        continue;
      } catch (IOException e) {
        lastError = "cannot reach " + current + ": " + e.getMessage();
        // The request may have reached the server before the connection broke.
        unknown |= !"GET".equals(method);
        rotate();
        sleep(backoffMs);
        backoffMs = Math.min(backoffMs * 2, 500);
        continue;
      }
      int s = r.statusCode();
      lastStatus = s;
      if (s == 200 || s == 201 || (alsoOk != 0 && s == alsoOk)) {
        return r;
      }
      if (s == 307) {
        Optional<String> loc = r.headers().firstValue("Location");
        if (loc.isPresent()) {
          URI l = URI.create(loc.get());
          if (!current.getScheme().equals(l.getScheme())) {
            // Following https to http would send the token and the data in the clear.
            throw new KeelException(
                "refusing a redirect from " + current + " to " + loc.get() + ": scheme changed",
                s,
                unknown);
          }
          current = URI.create(l.getScheme() + "://" + l.getRawAuthority());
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
      if (s == 503 || s == 504) {
        lastError = text.trim();
        unknown |= text.contains("unknown") || s == 504;
        if (text.contains("no leader") || text.contains("overloaded")) {
          rotate();
        }
        sleep(backoffMs);
        backoffMs = Math.min(backoffMs * 2, 500);
        continue;
      }
      // A definite refusal: 4xx other than the cases above. A 410 after a retry means the
      // first attempt may have applied before the session expired.
      throw new KeelException(text.trim(), s, unknown && s == 410);
    }
    throw new KeelException("gave up: " + lastError, lastStatus, unknown);
  }

  private void rotate() {
    next = (next + 1) % opts.endpoints().size();
    current = opts.endpoints().get(next);
  }

  private static void sleep(long ms) throws InterruptedException {
    Thread.sleep(ms + ThreadLocalRandom.current().nextLong(ms / 2 + 1));
  }

  @Override
  public void close() {
    http.close();
  }
}
