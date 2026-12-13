package io.github.laiwf94.keel.examples;

import io.github.laiwf94.keel.client.KeelClient;
import io.github.laiwf94.keel.client.KeelException;
import io.github.laiwf94.keel.client.KeyValue;
import io.github.laiwf94.keel.client.Page;
import io.github.laiwf94.keel.client.Scan;
import io.github.laiwf94.keel.client.Txn;
import io.github.laiwf94.keel.client.TxnResult;
import io.github.laiwf94.keel.client.Watch;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * A configuration service built on keel's public client: applications read their settings with
 * prefix scans, publish changes with transactions, and follow changes with watches.
 *
 * <p>Each application's settings live under {@code <root><app>/}: one key per setting at {@code
 * keys/<name>}, and a revision counter at {@code rev}. A publish is one transaction that checks the
 * revision it was based on, writes the next revision and every changed setting, so readers see a
 * whole revision or none of it, and two publishers that start from the same revision cannot both
 * win. Every change to an application goes through {@link #publish}, which is what lets a reader
 * tell from the revision key's version whether a scan spanning several pages saw one state.
 *
 * <p>A {@link Subscription} keeps a copy of one application's settings up to date from a watch and
 * hands out each revision once, in order. Its watch survives the loss of the node it reads from,
 * including the leader, by resuming on another node after the last version it read; if the cluster
 * no longer holds that version, the subscription reads the settings again and goes on from there.
 */
public final class ConfigService {
  private static final String REV = "rev";
  private static final String KEYS = "keys/";

  /** How many times a read starts again when its watch falls behind the cluster's history. */
  private static final int READ_ATTEMPTS = 5;

  /**
   * One revision of an application's settings.
   *
   * @param revision 0 before the first publish, then one more for each
   * @param version the log index the settings were read at: every change up to it is included
   * @param values setting names to values, in name order
   */
  public record Snapshot(
      String app, long revision, long version, SortedMap<String, String> values) {
    public Snapshot {
      values = Collections.unmodifiableSortedMap(new TreeMap<>(values));
    }
  }

  /** A publish lost a race: the application is no longer at the revision it was based on. */
  public static final class Conflict extends Exception {
    private static final long serialVersionUID = 1L;
    private final long currentRevision;

    Conflict(String app, long basedOn, long currentRevision) {
      super(app + " is at revision " + currentRevision + ", not " + basedOn);
      this.currentRevision = currentRevision;
    }

    public long currentRevision() {
      return currentRevision;
    }
  }

  private final KeelClient client;
  private final String root;
  private final int pageSize;
  private final Runnable betweenPages;
  private boolean sessionOpen;

  /**
   * A service over {@code client}, with every application under {@code root} (for example {@code
   * "config/"}), reading {@code pageSize} keys a page. Publishes open a session on the client, so
   * give each publishing service a client of its own.
   */
  public ConfigService(KeelClient client, String root, int pageSize) {
    this(client, root, pageSize, () -> {});
  }

  /** As above, running {@code betweenPages} after each page of a read but the last. */
  ConfigService(KeelClient client, String root, int pageSize, Runnable betweenPages) {
    if (pageSize < 1 || pageSize > Scan.MAX_LIMIT) {
      throw new IllegalArgumentException("pageSize must be 1 to " + Scan.MAX_LIMIT);
    }
    this.client = client;
    this.root = root;
    this.pageSize = pageSize;
    this.betweenPages = betweenPages;
  }

  private String prefix(String app) {
    if (app.isEmpty() || app.indexOf('/') >= 0) {
      throw new IllegalArgumentException("an application name is not empty and has no '/'");
    }
    return root + app + "/";
  }

  /**
   * Reads one application's settings as they were at one log index, a page at a time with
   * linearizable reads. When a publish lands between two pages, the pages disagree; the read then
   * replays the changes after its first page from a watch until it reaches the revision its last
   * page saw, so the result is still one revision, never a mix.
   */
  public Snapshot read(String app) throws KeelException, InterruptedException {
    String prefix = prefix(app);
    for (int attempt = 1; ; attempt++) {
      try {
        return load(prefix).snapshot(app);
      } catch (KeelException.Compacted e) {
        if (attempt == READ_ATTEMPTS) {
          throw e;
        }
      }
    }
  }

  private View load(String prefix) throws KeelException, InterruptedException {
    View view = new View(prefix);
    Optional<String> token = Optional.empty();
    long first = -1;
    long last = 0;
    do {
      Page page = client.scan(Scan.prefix(prefix).withLimit(pageSize), token);
      if (first < 0) {
        first = page.appliedIndex();
      }
      last = Math.max(last, page.appliedIndex());
      for (KeyValue kv : page.kvs()) {
        view.load(kv);
      }
      token = page.nextPageToken();
      if (token.isPresent()) {
        betweenPages.run();
      }
    } while (token.isPresent());
    // Every publish writes the revision key, so no change landed after the first page unless the
    // revision key, read last, is newer than it.
    if (view.revVersion > first) {
      catchUp(view, first, view.revVersion);
    }
    view.position = Math.max(last, first);
    return view;
  }

  /**
   * Replays the changes from {@code from + 1} to {@code to} over a view built from pages read at
   * different indexes. A change is applied only to a key whose page was read before it, so a page
   * that already shows a newer write wins; a key a page missed because a later delete had removed
   * it comes back with the earlier put and goes again with that delete.
   */
  private void catchUp(View view, long from, long to) throws KeelException, InterruptedException {
    try (Watch w = client.watchPrefix(view.prefix, from + 1)) {
      while (w.position() < to) {
        Watch.Batch b = w.next();
        for (Watch.Event e : b.events()) {
          view.apply(e, b.version(), true);
        }
      }
    }
  }

  /**
   * Publishes the next revision of {@code app}: sets each of {@code puts} and removes each of
   * {@code deletes}, all at one log index, if the application is still at revision {@code basedOn}.
   * Returns the new revision. Over a leader change the client retries under its session, so a
   * publish that was applied is never reported as a conflict.
   *
   * @throws Conflict if another publish got there first; read again and retry on top of it
   */
  public long publish(
      String app, long basedOn, Map<String, String> puts, Collection<String> deletes)
      throws Conflict, KeelException, InterruptedException {
    String prefix = prefix(app);
    if (basedOn < 0) {
      throw new IllegalArgumentException("basedOn must not be negative");
    }
    if (puts.size() + deletes.size() > 120) {
      throw new IllegalArgumentException("at most 120 settings change in one publish");
    }
    Set<String> deleted = new HashSet<>(deletes);
    for (String name : puts.keySet()) {
      if (deleted.contains(name)) {
        throw new IllegalArgumentException(name + " is both set and removed");
      }
    }
    String revKey = prefix + REV;
    Txn txn =
        basedOn == 0
            ? Txn.create().ifVersion(revKey, 0)
            : Txn.create().ifValue(revKey, bytes(Long.toString(basedOn)));
    txn.put(revKey, bytes(Long.toString(basedOn + 1)));
    for (Map.Entry<String, String> e : new TreeMap<>(puts).entrySet()) {
      txn.put(prefix + KEYS + name(e.getKey()), bytes(e.getValue()));
    }
    for (String name : new TreeSet<>(deleted)) {
      txn.delete(prefix + KEYS + name(name));
    }
    if (!sessionOpen) {
      client.openSession();
      sessionOpen = true;
    }
    TxnResult r = client.txn(txn);
    if (r.succeeded()) {
      return basedOn + 1;
    }
    long current = client.get(revKey, "linearizable").map(v -> Long.parseLong(v.text())).orElse(0L);
    throw new Conflict(app, basedOn, current);
  }

  private static String name(String name) {
    if (name.isEmpty()) {
      throw new IllegalArgumentException("a setting name is not empty");
    }
    return name;
  }

  private static byte[] bytes(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  /** Reads {@code app} and follows it from there. */
  public Subscription subscribe(String app) throws KeelException, InterruptedException {
    return subscribe(read(app));
  }

  /**
   * Follows an application from a snapshot read earlier, for example one a service kept from its
   * last run, with the client's default idle timeout.
   */
  public Subscription subscribe(Snapshot from) {
    return subscribe(from, Watch.DEFAULT_IDLE_TIMEOUT);
  }

  /**
   * Follows an application from a snapshot read earlier. The watch moves to another node when its
   * node sends nothing, not even a progress line, for {@code idleTimeout}.
   */
  public Subscription subscribe(Snapshot from, Duration idleTimeout) {
    return new Subscription(from, idleTimeout);
  }

  /**
   * One application's settings, kept up to date from a watch. Use it from one thread and close it
   * before the client.
   */
  public final class Subscription implements AutoCloseable {
    private final String app;
    private final Duration idleTimeout;
    private View view;
    private Snapshot current;
    private Watch watch;
    private int resyncs;

    Subscription(Snapshot from, Duration idleTimeout) {
      this.app = from.app();
      this.idleTimeout = idleTimeout;
      this.view = View.of(prefix(app), from);
      this.current = from;
      this.watch = open();
    }

    private Watch open() {
      return client.watch(Watch.Target.prefix(view.prefix), view.position + 1, idleTimeout);
    }

    /** The last revision handed out, or the one the subscription started from. */
    public Snapshot current() {
      return current;
    }

    /** How many times the subscription had to read the settings again because it fell behind. */
    public int resyncs() {
      return resyncs;
    }

    /** The node the watch reads from or will connect to next. */
    public URI node() {
      return watch.node();
    }

    /**
     * Waits up to {@code timeout} for the next revision. Each revision is returned once, in order,
     * unless the subscription fell behind the cluster's history; it then reads the settings again
     * and returns the revision it finds, so some revisions are skipped but none is torn.
     */
    public Optional<Snapshot> next(Duration timeout) throws KeelException, InterruptedException {
      long deadline = System.nanoTime() + timeout.toNanos();
      while (true) {
        long left = deadline - System.nanoTime();
        Optional<Watch.Batch> b;
        try {
          b = watch.poll(Duration.ofNanos(Math.max(0, left)));
        } catch (KeelException.Compacted e) {
          watch.close();
          view = load(view.prefix);
          watch = open();
          resyncs++;
          if (view.revision != current.revision()) {
            return Optional.of(handOut());
          }
          continue;
        }
        if (b.isEmpty()) {
          return Optional.empty();
        }
        for (Watch.Event e : b.get().events()) {
          view.apply(e, b.get().version(), false);
        }
        view.position = b.get().version();
        if (view.revision != current.revision()) {
          return Optional.of(handOut());
        }
      }
    }

    private Snapshot handOut() {
      current = view.snapshot(app);
      return current;
    }

    @Override
    public void close() {
      watch.close();
    }
  }

  /** An application's settings with each key's version, as a read or a watch has seen them. */
  private static final class View {
    record Value(String text, long version) {}

    final String prefix;
    final TreeMap<String, Value> values = new TreeMap<>();
    long revision;
    long revVersion;
    long position;

    View(String prefix) {
      this.prefix = prefix;
    }

    static View of(String prefix, Snapshot s) {
      View v = new View(prefix);
      s.values().forEach((k, text) -> v.values.put(k, new Value(text, 0)));
      v.revision = s.revision();
      v.position = s.version();
      return v;
    }

    void load(KeyValue kv) {
      set(kv.key(), kv.text(), kv.version(), false);
    }

    /** Applies a watched change; when {@code onlyIfNewer}, keeps a key read at a later version. */
    void apply(Watch.Event e, long version, boolean onlyIfNewer) {
      set(e.key(), e.deleted() ? null : e.text(), version, onlyIfNewer);
    }

    private void set(String key, String text, long version, boolean onlyIfNewer) {
      String rest = key.substring(prefix.length());
      if (rest.equals(REV)) {
        if (onlyIfNewer && revVersion >= version) {
          return;
        }
        revision = text == null ? 0 : Long.parseLong(text);
        revVersion = text == null ? 0 : version;
      } else if (rest.startsWith(KEYS) && rest.length() > KEYS.length()) {
        String name = rest.substring(KEYS.length());
        Value old = values.get(name);
        if (onlyIfNewer && old != null && old.version() >= version) {
          return;
        }
        if (text == null) {
          values.remove(name);
        } else {
          values.put(name, new Value(text, version));
        }
      }
    }

    Snapshot snapshot(String app) {
      TreeMap<String, String> m = new TreeMap<>();
      values.forEach((k, v) -> m.put(k, v.text()));
      return new Snapshot(app, revision, position, m);
    }
  }
}
