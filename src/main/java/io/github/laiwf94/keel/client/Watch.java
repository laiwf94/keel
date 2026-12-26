package io.github.laiwf94.keel.client;

import io.github.laiwf94.keel.codec.CodecException;
import io.github.laiwf94.keel.codec.JsonReader;
import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;

/**
 * A stream of the changes to a key or to the keys under a prefix, from {@link KeelClient#watch}.
 *
 * <p>Each {@link Batch} is one log entry's changes, so a transaction's writes arrive together. The
 * watch remembers the last version it has read, counting the progress lines a node sends when
 * nothing changes. When a stream breaks, or a node sends nothing for the idle timeout, the watch
 * connects to the next endpoint and resumes one past that version: no change is repeated or
 * skipped. It gives up, with a {@link KeelException}, after failing to connect for the client's
 * {@code retryFor}, and throws {@link KeelException.Compacted} if the node no longer holds the
 * version it needs.
 *
 * <p>A reader thread per connection parses lines into a queue of at most {@link #BUFFER} batches;
 * when the caller stops polling, the reader stops reading and the server stops sending. Use a watch
 * from one thread.
 */
public final class Watch implements AutoCloseable {
  /** Three of the server's default five-second progress intervals. */
  public static final Duration DEFAULT_IDLE_TIMEOUT = Duration.ofSeconds(15);

  /** Batches one connection reads ahead of the caller. */
  static final int BUFFER = 64;

  /**
   * The longest line accepted. A line is one log entry: at most a transaction's 2 MiB of values in
   * base64, or a sweep of 1,000 expired keys of 1 KiB written as escapes.
   */
  static final int MAX_LINE_BYTES = 16 << 20;

  /** Values in a line: the object, its two fields, and four for each of up to 1,000 events. */
  private static final int MAX_LINE_VALUES = 4 * 1024 + 8;

  /** What to watch: one key, or every key that begins with a prefix. */
  public record Target(String key, boolean prefix) {
    public Target {
      if (!prefix && key.isEmpty()) {
        throw new IllegalArgumentException("key must not be empty");
      }
    }

    public static Target key(String key) {
      return new Target(key, false);
    }

    public static Target prefix(String prefix) {
      return new Target(prefix, true);
    }
  }

  /** A change: a put with its value, or a delete (with an empty value). */
  public static final class Event {
    private final boolean deleted;
    private final String key;
    private final byte[] value;

    Event(boolean deleted, String key, byte[] value) {
      this.deleted = deleted;
      this.key = key;
      this.value = value;
    }

    public boolean deleted() {
      return deleted;
    }

    public String key() {
      return key;
    }

    public byte[] value() {
      return value.clone();
    }

    public String text() {
      return new String(value, StandardCharsets.UTF_8);
    }

    @Override
    public String toString() {
      return deleted ? "delete " + key : "put " + key + "=" + text();
    }
  }

  /** One log entry's changes to the watched keys, at {@code version}. */
  public record Batch(long version, List<Event> events) {
    public Batch {
      events = List.copyOf(events);
    }
  }

  /** What a connection's reader hands to the caller. */
  sealed interface Item {}

  record Line(Batch batch) implements Item {}

  record Compacted(long oldest) implements Item {}

  record End(String reason) implements Item {}

  /** One HTTP stream and the thread reading it. */
  private static final class Connection {
    final InputStream in;
    final BlockingQueue<Item> items = new ArrayBlockingQueue<>(BUFFER);
    final Thread reader;

    Connection(InputStream in) {
      this.in = in;
      this.reader = Thread.ofVirtual().name("keel-watch").unstarted(this::read);
    }

    private void read() {
      try {
        items.put(readAll(new BufferedInputStream(in, 64 << 10)));
      } catch (InterruptedException e) {
        // Closed by the caller.
      }
    }

    /** Queues every line until the stream ends or breaks, and returns how it ended. */
    private Item readAll(InputStream buffered) throws InterruptedException {
      try {
        while (true) {
          byte[] line = readLine(buffered);
          if (line == null) {
            return new End("stream ended");
          }
          if (line.length > 0) {
            Item item = parse(line);
            if (!(item instanceof Line)) {
              return item;
            }
            items.put(item);
          }
        }
      } catch (IOException | CodecException | IllegalArgumentException e) {
        return new End(String.valueOf(e.getMessage()));
      }
    }

    void close() {
      reader.interrupt();
      try {
        in.close();
      } catch (IOException e) {
        // Nothing more to read either way.
      }
    }
  }

  private final HttpClient http;
  private final KeelClient.Options opts;
  private final Target target;
  private final Duration idleTimeout;
  private final UnaryOperator<String> encode;
  private int endpoint;
  private URI node;
  private long next;
  private Connection conn;
  private long lastItemNanos;
  private long failingSinceNanos = -1;
  private long retryAtNanos;
  private long backoffMs = 10;
  private String lastError = "no attempt made";
  private int lastStatus;
  private boolean closed;

  Watch(
      HttpClient http,
      KeelClient.Options opts,
      URI first,
      Target target,
      long fromVersion,
      Duration idleTimeout,
      UnaryOperator<String> encode) {
    if (idleTimeout.isNegative() || idleTimeout.isZero()) {
      throw new IllegalArgumentException("idleTimeout must be positive");
    }
    this.http = http;
    this.opts = opts;
    this.target = target;
    this.idleTimeout = idleTimeout;
    this.encode = encode;
    this.node = first;
    this.endpoint = Math.max(0, opts.endpoints().indexOf(first));
    this.next = fromVersion;
  }

  /**
   * The last version this watch has read up to: every change at or before it has been returned. It
   * is 0 until the first connection when the watch started from now.
   */
  public long position() {
    return next == 0 ? 0 : next - 1;
  }

  /** The node the watch is reading from or will connect to next. */
  public URI node() {
    return node;
  }

  /** Waits for the next batch of changes, however long it takes. */
  public Batch next() throws KeelException, InterruptedException {
    while (true) {
      Optional<Batch> b = poll(Duration.ofDays(1));
      if (b.isPresent()) {
        return b.get();
      }
    }
  }

  /**
   * Waits up to {@code timeout} for the next batch of changes. Empty if none came in time; the
   * watch keeps its place.
   */
  public Optional<Batch> poll(Duration timeout) throws KeelException, InterruptedException {
    long deadline = System.nanoTime() + timeout.toNanos();
    while (true) {
      if (closed) {
        throw new IllegalStateException("watch closed");
      }
      long now = System.nanoTime();
      if (conn == null && now - retryAtNanos >= 0) {
        connect();
        continue;
      }
      long wakeAt = deadline;
      if (conn == null) {
        wakeAt = earlier(wakeAt, retryAtNanos);
      } else {
        wakeAt = earlier(wakeAt, lastItemNanos + idleTimeout.toNanos());
      }
      long waitNanos = Math.max(0, wakeAt - now);
      Item item = conn == null ? null : conn.items.poll(waitNanos, TimeUnit.NANOSECONDS);
      if (conn == null && waitNanos > 0) {
        Thread.sleep(Math.max(1, TimeUnit.NANOSECONDS.toMillis(waitNanos)));
      }
      now = System.nanoTime();
      if (item == null) {
        if (conn != null && now - (lastItemNanos + idleTimeout.toNanos()) >= 0) {
          lost("nothing from " + node + " for " + idleTimeout.toMillis() + " ms");
          continue;
        }
        if (now - deadline >= 0) {
          return Optional.empty();
        }
        continue;
      }
      lastItemNanos = now;
      switch (item) {
        case Line l -> {
          Batch b = l.batch();
          if (b.version() < next) {
            continue;
          }
          next = b.version() + 1;
          if (!b.events().isEmpty()) {
            return Optional.of(b);
          }
        }
        case Compacted c -> {
          dropConnection();
          throw new KeelException.Compacted(c.oldest());
        }
        case End e -> lost(e.reason() + " from " + node);
      }
    }
  }

  private static long earlier(long a, long b) {
    return a - b <= 0 ? a : b;
  }

  /** One attempt to open a stream; on failure it moves to the next endpoint and backs off. */
  private void connect() throws KeelException, InterruptedException {
    String q =
        (target.prefix() ? "prefix=" : "key=")
            + encode.apply(target.key())
            + (next > 0 ? "&from=" + next : "");
    HttpRequest.Builder b =
        HttpRequest.newBuilder(node.resolve("/v1/watch?" + q)).timeout(opts.requestTimeout()).GET();
    opts.token().ifPresent(t -> b.header("Authorization", "Bearer " + t));
    HttpResponse<InputStream> r;
    try {
      r = http.send(b.build(), HttpResponse.BodyHandlers.ofInputStream());
    } catch (IOException e) {
      failed("cannot reach " + node + ": " + e.getMessage(), 0);
      return;
    }
    int s = r.statusCode();
    if (s == 200) {
      if (next == 0) {
        next = Long.parseLong(r.headers().firstValue("Keel-Applied-Index").orElse("0")) + 1;
      }
      conn = new Connection(r.body());
      conn.reader.start();
      lastItemNanos = System.nanoTime();
      failingSinceNanos = -1;
      backoffMs = 10;
      return;
    }
    String text;
    try (InputStream in = r.body()) {
      text = new String(in.readNBytes(64 << 10), StandardCharsets.UTF_8).trim();
    } catch (IOException e) {
      text = e.getMessage();
    }
    if (s == 410) {
      long oldest = 0;
      try {
        oldest =
            Wire.number(
                Wire.object(JsonReader.parse(text.getBytes(StandardCharsets.UTF_8), 1, 16), "body")
                    .get("oldest_version"),
                "oldest_version");
      } catch (CodecException | IllegalArgumentException e) {
        // Reported without the version.
      }
      throw new KeelException.Compacted(oldest);
    }
    if (s == 503 || s == 504 || s == 307 || s == 429) {
      failed(text, s);
      return;
    }
    throw new KeelException(text, s, false);
  }

  private void failed(String error, int status) throws KeelException, InterruptedException {
    lastError = error;
    lastStatus = status;
    long now = System.nanoTime();
    if (failingSinceNanos < 0) {
      failingSinceNanos = now;
    } else if (now - failingSinceNanos >= opts.retryFor().toNanos()) {
      throw new KeelException("watch gave up: " + lastError, lastStatus, false);
    }
    rotate();
    retryAtNanos =
        now
            + TimeUnit.MILLISECONDS.toNanos(
                backoffMs + ThreadLocalRandom.current().nextLong(backoffMs / 2 + 1));
    backoffMs = Math.min(backoffMs * 2, 500);
  }

  /** The stream broke or went quiet: resume elsewhere at once. */
  private void lost(String why) {
    lastError = why;
    dropConnection();
    if (failingSinceNanos < 0) {
      failingSinceNanos = System.nanoTime();
    }
    rotate();
    retryAtNanos = System.nanoTime();
  }

  private void dropConnection() {
    if (conn != null) {
      conn.close();
      conn = null;
    }
  }

  private void rotate() {
    if (opts.endpoints().size() > 1) {
      endpoint = (endpoint + 1) % opts.endpoints().size();
    }
    node = opts.endpoints().get(endpoint);
  }

  @Override
  public void close() {
    closed = true;
    dropConnection();
  }

  /** Reads up to a newline; null at the end of the stream. */
  static byte[] readLine(InputStream in) throws IOException {
    ByteArrayOutputStream line = new ByteArrayOutputStream();
    while (true) {
      int c = in.read();
      if (c < 0) {
        if (line.size() > 0) {
          throw new IOException("stream ended inside a line");
        }
        return null;
      }
      if (c == '\n') {
        return line.toByteArray();
      }
      if (line.size() >= MAX_LINE_BYTES) {
        throw new IOException("line longer than " + MAX_LINE_BYTES + " bytes");
      }
      line.write(c);
    }
  }

  /** One line of the stream: a batch of changes, a progress line, or the end of the history. */
  static Item parse(byte[] line) {
    Map<?, ?> m = Wire.object(JsonReader.parse(line, 3, MAX_LINE_VALUES), "watch line");
    if (m.containsKey("error")) {
      if ("compacted".equals(m.get("error"))) {
        return new Compacted(Wire.number(m.get("oldest_version"), "oldest_version"));
      }
      return new End(Wire.string(m.get("error"), "error"));
    }
    long version = Wire.number(m.get("version"), "version");
    List<Event> events = new ArrayList<>();
    Base64.Decoder base64 = Base64.getDecoder();
    for (Object o : Wire.list(m.get("events"), "events")) {
      Map<?, ?> e = Wire.object(o, "event");
      String type = Wire.string(e.get("type"), "type");
      String key = Wire.string(e.get("key"), "key");
      switch (type) {
        case "put" ->
            events.add(new Event(false, key, base64.decode(Wire.string(e.get("value"), "value"))));
        case "delete" -> events.add(new Event(true, key, new byte[0]));
        default -> throw new IllegalArgumentException("unknown event type " + type);
      }
    }
    return new Line(new Batch(version, events));
  }
}
