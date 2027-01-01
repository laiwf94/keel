package io.github.laiwf94.keel.server;

import io.github.laiwf94.keel.obs.Log;
import io.github.laiwf94.keel.obs.Metrics;
import io.github.laiwf94.keel.raft.Configuration;
import io.github.laiwf94.keel.raft.Entry;
import io.github.laiwf94.keel.raft.Member;
import io.github.laiwf94.keel.raft.Message;
import io.github.laiwf94.keel.raft.RaftLog;
import io.github.laiwf94.keel.raft.RaftNode;
import io.github.laiwf94.keel.raft.RaftOptions;
import io.github.laiwf94.keel.raft.ReadMode;
import io.github.laiwf94.keel.raft.Snapshot;
import io.github.laiwf94.keel.raft.SnapshotData;
import io.github.laiwf94.keel.raft.SnapshotMeta;
import io.github.laiwf94.keel.raft.Storage;
import io.github.laiwf94.keel.replica.Outcome;
import io.github.laiwf94.keel.replica.ReadOutcome;
import io.github.laiwf94.keel.replica.Replica;
import io.github.laiwf94.keel.replica.StateMachine;
import io.github.laiwf94.keel.replica.Trace;
import io.github.laiwf94.keel.storage.Backup;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * The single thread that owns a {@link Replica}. Everything that touches Raft state, from HTTP
 * handlers and from the transport, is a task in one bounded queue. Each round runs every queued
 * task (up to a batch limit), ticks if a tick is due, then calls {@link Replica#process()} once, so
 * a burst of proposals costs one fsync and one AppendEntries per peer. Before each task the replica
 * learns how much real time has passed, which keeps lease reads safe across pauses.
 *
 * <p>If storage fails the loop stops and calls the fatal handler: a node that cannot persist must
 * not keep talking to its peers. A failure caused by {@link #close()} interrupting a task, such as
 * an fsync, is the end of a clean stop and is only logged.
 */
public final class NodeLoop implements AutoCloseable {
  /**
   * Loop settings.
   *
   * @param tickMs length of one tick
   * @param inboxCapacity tasks the loop's queue holds
   * @param maxBatch the most tasks run per round
   * @param maxPendingWrites writes proposed on this node and not yet answered, beyond which a new
   *     write is refused at once rather than queued
   * @param slowFollowerMs how long, on a leader, a follower may stay short of an index it was asked
   *     to reach before it counts as slow (see {@link FollowerTracker})
   * @param readyMaxApplyLag committed entries a node may have left to apply and still be ready
   */
  public record Settings(
      int tickMs,
      int inboxCapacity,
      int maxBatch,
      int maxPendingWrites,
      long slowFollowerMs,
      long readyMaxApplyLag) {
    /** Writes waiting to commit, by default, before new ones are refused. */
    public static final int DEFAULT_MAX_PENDING_WRITES = 8192;

    /** How long a follower may fall behind, by default, before it counts as slow. */
    public static final long DEFAULT_SLOW_FOLLOWER_MS = 2000;

    /** Committed entries a node may have left to apply, by default, and still be ready. */
    public static final long DEFAULT_READY_MAX_APPLY_LAG = 1000;

    public static final Settings DEFAULTS =
        new Settings(25, 100_000, 4096, DEFAULT_MAX_PENDING_WRITES);

    public Settings {
      if (tickMs < 1
          || inboxCapacity < 1
          || maxBatch < 1
          || maxPendingWrites < 1
          || slowFollowerMs < 1) {
        throw new IllegalArgumentException("loop settings must be positive");
      }
      if (readyMaxApplyLag < 0) {
        throw new IllegalArgumentException("the readiness apply lag must not be negative");
      }
    }

    /** Settings with the default slow follower threshold and readiness apply lag. */
    public Settings(int tickMs, int inboxCapacity, int maxBatch, int maxPendingWrites) {
      this(
          tickMs,
          inboxCapacity,
          maxBatch,
          maxPendingWrites,
          DEFAULT_SLOW_FOLLOWER_MS,
          DEFAULT_READY_MAX_APPLY_LAG);
    }
  }

  /**
   * Whether a node should be sent client traffic, and why not.
   *
   * @param reasons why the node is not ready; empty when it is
   * @param leader the leader this node knows of; empty when it knows none
   * @param applyLag committed entries this node has not applied yet
   * @param followers on a leader, every follower with its lag and delay; empty elsewhere
   */
  public record Readiness(
      List<String> reasons,
      RaftNode.Role role,
      String leader,
      long applyLag,
      long maxApplyLag,
      long slowFollowerMs,
      List<FollowerTracker.Health> followers) {
    public boolean ready() {
      return reasons.isEmpty();
    }

    /** The followers past the slow threshold, in the order the leader lists them. */
    public List<FollowerTracker.Health> slowFollowers() {
      return followers.stream().filter(FollowerTracker.Health::slow).toList();
    }
  }

  // Rounds whose appends a leader can wait on for commit at once; beyond that the newest sample
  // absorbs later appends, so latency is overstated rather than lost.
  private static final int COMMIT_SAMPLES = 1024;

  /** The start of the reason given for a write refused because too many are waiting. */
  public static final String OVERLOADED = "node is overloaded";

  private final String id;
  private final Replica replica;
  private final StateMachine machine;
  private final Settings settings;
  // The longest election timeout: how long an election under way at a transfer's deadline gets to
  // make its winner known before the transfer is reported as failed.
  private final long electionGraceNanos;
  private final Log log;
  private final Runnable onFatal;
  private final BlockingQueue<Runnable> inbox;
  private final Metrics.Counter proposals;
  private final Metrics.Counter reads;
  private final Metrics.Counter overloaded;
  private final Metrics.Counter shed;
  // Writes proposed and not yet answered. Raised by callers, lowered on the loop thread.
  private final AtomicInteger pendingWrites = new AtomicInteger();
  private final Metrics.Histogram proposalSeconds;
  private final Metrics.Histogram readSeconds;
  private final Metrics.Histogram commitSeconds;
  private final Metrics.Counter leaderChanges;
  private final Map<Consistency, Metrics.Counter> readsByConsistency =
      new EnumMap<>(Consistency.class);
  private final Metrics.CounterFamily readFailures;
  private final Metrics.Counter snapshotChunksSent;
  private final Metrics.Counter snapshotBytesSent;
  private final Metrics.Counter snapshotChunksReceived;
  private final Metrics.Counter snapshotBytesReceived;
  private final Metrics.Counter readIndexForwarded;
  private final Metrics.Counter readIndexAnswered;
  private final SnapshotTimer snapshots;
  // Commit latency on a leader: the last index of each round's appends, with the time the round
  // started processing, until the commit index passes it. Touched only on the loop thread.
  private final long[] appendedIndex = new long[COMMIT_SAMPLES];
  private final long[] appendedAt = new long[COMMIT_SAMPLES];
  private int appendedHead;
  private int appendedCount;
  private long appendedTerm;
  private final Thread thread;
  // Leadership transfers waiting for an outcome. Touched only on the loop thread.
  private final List<TransferWatch> transfers = new ArrayList<>();
  // Write and membership outcomes reached in this round, completed only after the round's status is
  // published, so a caller that sees its write applied also sees it in status(). Touched only on
  // the loop thread.
  private final List<CompletableFuture<Outcome>> doneFutures = new ArrayList<>();
  private final List<Outcome> doneOutcomes = new ArrayList<>();
  private volatile NodeStatus status;
  // What the leader knows of its followers' delays, published with each status. The tracker is
  // touched only on the loop thread.
  private final FollowerTracker followerTracker;
  private volatile List<FollowerTracker.Health> followerHealth = List.of();
  private volatile boolean running = true;

  public NodeLoop(
      String id,
      Configuration initial,
      RaftOptions raftOptions,
      Storage storage,
      StateMachine machine,
      Consumer<Message> transport,
      long snapshotEvery,
      Settings settings,
      Log log,
      Metrics metrics,
      Runnable onFatal) {
    this.id = id;
    this.machine = machine;
    this.settings = settings;
    this.electionGraceNanos =
        TimeUnit.MILLISECONDS.toNanos(2L * raftOptions.electionTicks() * settings.tickMs());
    this.log = log;
    this.onFatal = onFatal;
    this.inbox = new ArrayBlockingQueue<>(settings.inboxCapacity());
    this.followerTracker = new FollowerTracker(settings.slowFollowerMs());
    this.snapshotChunksSent =
        metrics.counter(
            "keel_snapshot_chunks_sent_total", "InstallSnapshot chunks sent to followers.");
    this.snapshotBytesSent =
        metrics.counter(
            "keel_snapshot_bytes_sent_total", "Snapshot bytes sent to followers in chunks.");
    this.snapshotChunksReceived =
        metrics.counter(
            "keel_snapshot_chunks_received_total",
            "InstallSnapshot chunks received from a leader.");
    this.snapshotBytesReceived =
        metrics.counter(
            "keel_snapshot_bytes_received_total", "Snapshot bytes received from a leader.");
    this.readIndexForwarded =
        metrics.counter(
            "keel_read_index_forwarded_total",
            "Batches of linearizable reads this follower sent to its leader to confirm.");
    this.readIndexAnswered =
        metrics.counter(
            "keel_read_index_answered_total",
            "Batches of follower reads this leader answered with a read index.");
    this.snapshots = new SnapshotTimer(metrics);
    this.replica =
        new Replica(
            id,
            initial,
            raftOptions,
            new ObservedStorage(storage, metrics),
            machine,
            new SecureRandom(),
            m -> {
              countOutgoing(m);
              transport.accept(m);
            },
            snapshotEvery,
            snapshots);
    replica.trace(new SpanLog());
    snapshots.bytes = replica.node().latestSnapshot().map(sn -> sn.data().size()).orElse(0L);
    this.proposals = metrics.counter("keel_proposals_total", "Writes proposed on this node.");
    this.reads = metrics.counter("keel_reads_total", "Reads submitted on this node.");
    this.overloaded =
        metrics.counter("keel_overloaded_total", "Requests refused because the queue was full.");
    this.shed =
        metrics.counter(
            "keel_writes_shed_total", "Writes refused because too many were waiting to commit.");
    this.proposalSeconds =
        metrics.histogram("keel_proposal_seconds", "Time from proposal to commit and apply.");
    this.readSeconds =
        metrics.histogram("keel_read_seconds", "Time from read request to a safe answer.");
    this.commitSeconds =
        metrics.histogram(
            "keel_raft_commit_seconds",
            "On a leader, time from appending a batch of entries to a quorum holding them.");
    this.leaderChanges =
        metrics.counter(
            "keel_raft_leader_changes_total", "Times this node saw a new leader, itself included.");
    Metrics.CounterFamily byConsistency =
        metrics.counters(
            "keel_read_requests_total",
            "Reads submitted on this node, by consistency.",
            "consistency");
    for (Consistency c : Consistency.values()) {
      readsByConsistency.put(c, byConsistency.get(c.name().toLowerCase(Locale.ROOT)));
    }
    this.readFailures =
        metrics.counters(
            "keel_read_failures_total", "Reads that got no value, by reason.", "reason");
    metrics.gauge("keel_raft_term", "Current term.", () -> status.term());
    metrics.gauge(
        "keel_raft_leader", "1 if this node is the leader.", () -> isLeader(status) ? 1 : 0);
    metrics.gauge("keel_raft_commit_index", "Highest committed index.", () -> status.commitIndex());
    metrics.gauge("keel_raft_applied_index", "Highest applied index.", () -> status.appliedIndex());
    metrics.gauge("keel_raft_last_index", "Last index in the log.", () -> status.lastIndex());
    metrics.gauge(
        "keel_raft_snapshot_index", "Index of the latest snapshot.", () -> status.snapshotIndex());
    metrics.gauge(
        "keel_raft_apply_lag_entries",
        "Committed entries not yet applied to the state machine.",
        () -> status.commitIndex() - status.appliedIndex());
    metrics.gauges(
        "keel_replication_follower_match_index",
        "On a leader, the highest index each follower holds in step with it.",
        "follower",
        () -> {
          Map<String, Long> m = new HashMap<>();
          for (RaftNode.FollowerState f : status.followers()) {
            m.put(f.id(), f.match());
          }
          return m;
        });
    metrics.gauges(
        "keel_replication_follower_lag_entries",
        "On a leader, how many entries each follower is behind its log.",
        "follower",
        () -> status.followerLag());
    metrics.gauge(
        "keel_replication_max_lag_entries",
        "On a leader, the most entries any follower is behind; 0 elsewhere.",
        () -> status.maxFollowerLag());
    metrics.gauge(
        "keel_replication_followers_snapshotting",
        "On a leader, followers so far behind that they are being sent a snapshot.",
        () -> status.followers().stream().filter(RaftNode.FollowerState::snapshot).count());
    metrics.gauges(
        "keel_replication_follower_delay_seconds",
        "On a leader, how long each follower has been short of an index it was asked to reach.",
        "follower",
        () -> {
          Map<String, Double> m = new HashMap<>();
          for (FollowerTracker.Health h : followerHealth) {
            m.put(h.id(), h.delayMillis() / 1000.0);
          }
          return m;
        });
    metrics.gauge(
        "keel_replication_slow_followers",
        "On a leader, followers whose delay is past the slow follower threshold.",
        () -> followerHealth.stream().filter(FollowerTracker.Health::slow).count());
    metrics.gauge("keel_ready", "1 if GET /readyz answers 200.", () -> readiness().ready() ? 1 : 0);
    metrics.gauge("keel_inbox_depth", "Tasks waiting for the event loop.", inbox::size);
    metrics.gauge(
        "keel_pending_writes",
        "Writes proposed on this node and not yet answered.",
        pendingWrites::get);
    publishStatus();
    this.thread = Thread.ofPlatform().name("keel-loop-" + id).unstarted(this::run);
  }

  private static boolean isLeader(NodeStatus s) {
    return s.role() == RaftNode.Role.LEADER;
  }

  public void start() {
    thread.start();
  }

  public NodeStatus status() {
    return status;
  }

  /** Hands a peer message to the loop; dropped if the loop is overloaded. */
  public void receive(Message m) {
    if (m instanceof Message.SnapshotRequest sr) {
      snapshotChunksReceived.inc();
      snapshotBytesReceived.add(sr.data().length);
    }
    if (!submit(() -> replica.receive(m))) {
      overloaded.inc();
    }
  }

  /**
   * Proposes a command. Completes when it is applied, or with why it was not. At most {@link
   * Settings#maxPendingWrites()} writes wait for an answer at once: beyond that a write is refused
   * at once with a reason that starts with {@link #OVERLOADED}, and nothing is proposed, so the
   * caller may send it again later under the same session number. Shedding the excess keeps the
   * latency of the writes already admitted from growing with the backlog.
   */
  public CompletableFuture<Outcome> propose(byte[] command) {
    return propose(command, Optional.empty());
  }

  /**
   * Proposes a command as {@link #propose(byte[])} does. With a trace, each stage the write reaches
   * on this node is logged as a {@code span} line with the trace's request id: {@code propose},
   * {@code persist}, {@code replicate} (once per follower), {@code commit}, {@code apply}, and
   * {@code done} with the outcome. Each line carries {@code us}, the microseconds since the request
   * arrived. A forced trace logs at info level, any other at debug.
   */
  public CompletableFuture<Outcome> propose(byte[] command, Optional<Trace> trace) {
    proposals.inc();
    int max = settings.maxPendingWrites();
    if (pendingWrites.incrementAndGet() > max) {
      pendingWrites.decrementAndGet();
      shed.inc();
      Outcome refused =
          new Outcome.Rejected(OVERLOADED + ": " + max + " writes are waiting to commit");
      trace.ifPresent(t -> span(t, "done", "outcome", describe(refused)));
      return CompletableFuture.completedFuture(refused);
    }
    // The count drops before the outcome is handed back, so a caller that sends its next write as
    // soon as one is answered is never refused for its own earlier write.
    return change(
        cb ->
            replica.propose(
                command,
                trace,
                o -> {
                  pendingWrites.decrementAndGet();
                  trace.ifPresent(t -> span(t, "done", "outcome", describe(o)));
                  cb.accept(o);
                }),
        () -> {
          pendingWrites.decrementAndGet();
          trace.ifPresent(
              t -> span(t, "done", "outcome", "rejected: the event loop's queue is full"));
        });
  }

  /**
   * Proposes a command this node makes for itself, such as raising the cluster feature version. It
   * is not a client write: it does not count against {@link Settings#maxPendingWrites()} or in the
   * writes shed under load, so a burst of client writes cannot refuse it, nor it a client write.
   * Callers propose one at a time.
   */
  CompletableFuture<Outcome> proposeControl(byte[] command) {
    proposals.inc();
    return change(cb -> replica.propose(command, Optional.empty(), cb), () -> {});
  }

  /** An outcome in a few words, for a span line. */
  static String describe(Outcome o) {
    return switch (o) {
      case Outcome.Applied a -> "applied";
      case Outcome.Rejected r -> "rejected: " + r.reason();
      case Outcome.NotLeader n -> "not leader";
      case Outcome.Unknown u -> "unknown: " + u.reason();
    };
  }

  /** Logs one stage of a traced request. */
  private void span(Trace t, String stage, Object... kv) {
    Log.Level level = t.forced() ? Log.Level.INFO : Log.Level.DEBUG;
    if (!log.enabled(level)) {
      return;
    }
    Object[] fields = new Object[6 + kv.length];
    fields[0] = "request_id";
    fields[1] = t.requestId();
    fields[2] = "stage";
    fields[3] = stage;
    System.arraycopy(kv, 0, fields, 4, kv.length);
    fields[fields.length - 2] = "us";
    fields[fields.length - 1] = (System.nanoTime() - t.startNanos()) / 1_000;
    log.log(level, "span", fields);
  }

  /** Logs the stages of traced writes as the replica reports them. Runs on the loop thread. */
  private final class SpanLog implements Replica.Tracer {
    @Override
    public void proposed(Trace t, long index, long term) {
      span(t, "propose", "index", index, "term", term);
    }

    @Override
    public void persisted(Trace t, long index) {
      span(t, "persist", "index", index);
    }

    @Override
    public void replicated(Trace t, long index, String follower) {
      span(t, "replicate", "index", index, "follower", follower);
    }

    @Override
    public void committed(Trace t, long index) {
      span(t, "commit", "index", index);
    }

    @Override
    public void applied(Trace t, long index) {
      span(t, "apply", "index", index);
    }
  }

  /** Writes proposed on this node and not yet answered. */
  public int pendingWrites() {
    return pendingWrites.get();
  }

  public CompletableFuture<Outcome> addServer(Member m) {
    return change(cb -> replica.addServer(m, cb), () -> {});
  }

  public CompletableFuture<Outcome> removeServer(String serverId) {
    return change(cb -> replica.removeServer(serverId, cb), () -> {});
  }

  /** Runs {@code action} on the loop, or runs {@code refused} if the loop cannot take it. */
  private CompletableFuture<Outcome> change(Consumer<Consumer<Outcome>> action, Runnable refused) {
    CompletableFuture<Outcome> f = new CompletableFuture<>();
    long start = System.nanoTime();
    Consumer<Outcome> done =
        o -> {
          proposalSeconds.observeNanos(System.nanoTime() - start);
          if (thread.equals(Thread.currentThread())) {
            doneFutures.add(f);
            doneOutcomes.add(o);
          } else {
            f.complete(o);
          }
        };
    if (!submit(() -> action.accept(done))) {
      overloaded.inc();
      refused.run();
      f.complete(new Outcome.Rejected(OVERLOADED + ": the event loop's queue is full"));
    }
    return f;
  }

  /**
   * Runs {@code query} against the state machine once it is safe for {@code consistency}. The query
   * runs on the loop thread, so it may read the state machine directly.
   */
  public <T> CompletableFuture<ReadResult<T>> read(Consistency consistency, Supplier<T> query) {
    return read(consistency, query, Optional.empty());
  }

  /**
   * Runs a read as {@link #read(Consistency, Supplier)} does. With a trace, logs a {@code span}
   * line with stage {@code read} once the read is answered, with the index it was served at or why
   * it was not.
   */
  public <T> CompletableFuture<ReadResult<T>> read(
      Consistency consistency, Supplier<T> query, Optional<Trace> trace) {
    CompletableFuture<ReadResult<T>> f = readUntraced(consistency, query);
    if (trace.isEmpty()) {
      return f;
    }
    Trace t = trace.get();
    return f.thenApply(
        r -> {
          switch (r) {
            case ReadResult.Value<T> v ->
                span(
                    t,
                    "read",
                    "consistency",
                    consistency.name().toLowerCase(Locale.ROOT),
                    "index",
                    v.appliedIndex());
            case ReadResult.NotLeader<T> n ->
                span(t, "read", "outcome", "not leader", "leader", n.leaderHint().orElse(""));
            case ReadResult.Failed<T> x -> span(t, "read", "outcome", x.reason());
          }
          return r;
        });
  }

  private <T> CompletableFuture<ReadResult<T>> readUntraced(
      Consistency consistency, Supplier<T> query) {
    reads.inc();
    readsByConsistency.get(consistency).inc();
    CompletableFuture<ReadResult<T>> f = new CompletableFuture<>();
    long start = System.nanoTime();
    Runnable task;
    if (consistency == Consistency.STALE) {
      task = () -> f.complete(new ReadResult.Value<>(query.get(), replica.appliedIndex()));
    } else {
      ReadMode mode = consistency == Consistency.LEASE ? ReadMode.LEASE : ReadMode.LINEARIZABLE;
      task =
          () ->
              replica.read(
                  mode,
                  o -> {
                    readSeconds.observeNanos(System.nanoTime() - start);
                    f.complete(
                        switch (o) {
                          case ReadOutcome.Served s ->
                              new ReadResult.Value<>(query.get(), s.index());
                          case ReadOutcome.NotLeader n -> {
                            readFailures.get("not_leader").inc();
                            yield new ReadResult.NotLeader<>(n.leaderHint());
                          }
                          case ReadOutcome.Failed x -> {
                            readFailures.get("unconfirmed").inc();
                            yield new ReadResult.Failed<>(x.reason());
                          }
                        });
                  });
    }
    if (!submit(task)) {
      overloaded.inc();
      readFailures.get("overloaded").inc();
      f.complete(new ReadResult.Failed<>(OVERLOADED + ": the event loop's queue is full"));
    }
    return f;
  }

  /**
   * Captures the state to back up at one committed index, confirmed with ReadIndex exactly as a
   * linearizable read is, so the backup holds every write acknowledged before the request. A
   * follower confirms with its leader and serves the backup itself. The result holds the snapshot
   * this node had at that index, with a reference to its bytes that the caller must {@link
   * Backup.Point#release release}, and the log entries after it. The value is empty in the moment
   * after this node received a snapshot from the leader and before it restored it; asking again
   * then succeeds.
   */
  public CompletableFuture<ReadResult<Optional<Backup.Point>>> backupPoint() {
    return read(Consistency.LINEARIZABLE, this::capturePoint);
  }

  /** Runs on the loop thread, right after a read was confirmed at the applied index. */
  private Optional<Backup.Point> capturePoint() {
    RaftNode node = replica.node();
    RaftLog raftLog = node.log();
    long applied = replica.appliedIndex();
    SnapshotMeta meta = raftLog.snapshot();
    Optional<Snapshot> snapshot = node.latestSnapshot();
    if (meta.index() > applied || applied > raftLog.lastIndex()) {
      return Optional.empty();
    }
    Optional<SnapshotData> data = Optional.empty();
    if (meta.index() > 0) {
      if (snapshot.isEmpty()
          || snapshot.get().meta().index() != meta.index()
          || snapshot.get().meta().term() != meta.term()) {
        return Optional.empty();
      }
      data = Optional.of(snapshot.get().data());
    }
    List<Entry> entries = new ArrayList<>((int) Math.min(applied - meta.index(), 1 << 20));
    for (long i = meta.index() + 1; i <= applied; i++) {
      entries.add(raftLog.entry(i));
    }
    data.ifPresent(SnapshotData::retain);
    try {
      return Optional.of(new Backup.Point(meta, data, entries));
    } catch (RuntimeException e) {
      data.ifPresent(SnapshotData::release);
      log.error("backup_point", "error", e.toString());
      return Optional.empty();
    }
  }

  private record TransferWatch(
      long term, long deadlineNanos, CompletableFuture<TransferOutcome> future) {}

  /**
   * Hands leadership to {@code target}, or to the most caught-up voter if it is empty (see {@link
   * RaftNode#transferLeadership}). Completes once another node is known to lead, or with why not:
   * the target did not take over within an election timeout, or {@code timeout} passed first.
   */
  public CompletableFuture<TransferOutcome> transferLeadership(
      Optional<String> target, Duration timeout) {
    CompletableFuture<TransferOutcome> f = new CompletableFuture<>();
    long deadline = System.nanoTime() + timeout.toNanos();
    Runnable task =
        () -> {
          RaftNode node = replica.node();
          if (node.role() != RaftNode.Role.LEADER) {
            f.complete(new TransferOutcome.NotLeader(node.leader()));
            return;
          }
          Optional<String> to = target.isPresent() ? target : node.bestTransferTarget();
          if (to.isEmpty()) {
            f.complete(new TransferOutcome.Rejected("there is no other voter to hand over to"));
            return;
          }
          if (to.get().equals(id)) {
            f.complete(new TransferOutcome.Transferred(id, node.term()));
            return;
          }
          try {
            node.transferLeadership(to.get());
          } catch (IllegalArgumentException e) {
            f.complete(new TransferOutcome.Rejected(e.getMessage()));
            return;
          }
          log.info("transfer_start", "term", node.term(), "to", to.get());
          transfers.add(new TransferWatch(node.term(), deadline, f));
        };
    if (!submit(task)) {
      overloaded.inc();
      f.complete(new TransferOutcome.Failed("node is overloaded or stopping"));
    }
    return f;
  }

  /** Completes the transfers whose outcome is now known. Runs on the loop thread every round. */
  private void checkTransfers() {
    if (transfers.isEmpty()) {
      return;
    }
    RaftNode node = replica.node();
    long now = System.nanoTime();
    for (Iterator<TransferWatch> it = transfers.iterator(); it.hasNext(); ) {
      TransferWatch w = it.next();
      TransferOutcome o = null;
      boolean stillLeads = node.role() == RaftNode.Role.LEADER && node.term() == w.term();
      if (!stillLeads && node.leader().isPresent()) {
        // This node can lead again in a later term: the target's election failed (its log fell
        // behind once the transfer was given up) and this node won the one after it.
        o =
            node.leader().get().equals(id)
                ? new TransferOutcome.Failed(
                    "the target did not take over; " + id + " leads again in term " + node.term())
                : new TransferOutcome.Transferred(node.leader().get(), node.term());
      } else if (stillLeads && node.transferee().isEmpty() && !node.sentTimeoutNow()) {
        o =
            new TransferOutcome.Failed(
                "the target did not catch up within an election timeout; " + id + " still leads");
      } else if (now - w.deadlineNanos() >= 0
          && !(electionUnderWay(node, w) && now - w.deadlineNanos() < electionGraceNanos)) {
        // Once TimeoutNow has gone out, a target slowed down by its disk or a pause can still start
        // and win its election after this leader has given up and taken proposals again, so the
        // outcome waits for the deadline rather than reporting a failure that may not be one. An
        // election that is under way at the deadline gets one more election timeout to finish.
        o =
            new TransferOutcome.Failed(
                !stillLeads
                    ? "timed out before a new leader was known"
                    : node.sentTimeoutNow()
                        ? "the target did not take over; " + id + " still leads"
                        : "timed out while the target caught up; " + id + " still leads");
      }
      if (o != null) {
        it.remove();
        log.info("transfer_done", "outcome", o);
        w.future().complete(o);
      }
    }
  }

  /**
   * Whether this node has stepped down for a later term than the transfer's and knows no leader
   * yet: an election, most likely the one TimeoutNow started, is under way.
   */
  private static boolean electionUnderWay(RaftNode node, TransferWatch w) {
    return node.role() != RaftNode.Role.LEADER && node.term() > w.term() && node.leader().isEmpty();
  }

  private void failTransfers() {
    for (TransferWatch w : transfers) {
      w.future().complete(new TransferOutcome.Failed("node is stopping"));
    }
    transfers.clear();
  }

  private boolean submit(Runnable task) {
    return running && inbox.offer(task);
  }

  /** Whole tick periods from {@code origin} to {@code now}, both from {@link System#nanoTime}. */
  static long ticksSince(long origin, long now, long tickNanos) {
    return Math.max(0, now - origin) / tickNanos;
  }

  private void run() {
    long tickNanos = TimeUnit.MILLISECONDS.toNanos(settings.tickMs());
    long origin = System.nanoTime();
    long nextTick = origin + tickNanos;
    try {
      while (running) {
        long wait = nextTick - System.nanoTime();
        Runnable task = wait > 0 ? inbox.poll(wait, TimeUnit.NANOSECONDS) : inbox.poll();
        int ran = 0;
        while (task != null) {
          // Before every task the lease clock catches up with real time, so a read never meets a
          // lease that ran out while the thread was paused in an fsync or a garbage collection.
          replica.observeClock(ticksSince(origin, System.nanoTime(), tickNanos));
          task.run();
          if (++ran >= settings.maxBatch()) {
            break;
          }
          task = inbox.poll();
        }
        long now = System.nanoTime();
        replica.observeClock(ticksSince(origin, now, tickNanos));
        if (now >= nextTick) {
          replica.tick();
          nextTick += tickNanos;
          if (now - nextTick > 10 * tickNanos) {
            // We fell far behind (a long GC pause or a stalled disk). Ticking to catch up would
            // fire timers in a burst, so skip ahead instead; the lease clock has already caught
            // up through observeClock.
            nextTick = now + tickNanos;
          }
        }
        long processing = System.nanoTime();
        noteAppends(processing);
        replica.process();
        publishStatus();
        noteCommits();
        completeOutcomes();
        checkTransfers();
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } catch (RuntimeException e) {
      if (running) {
        fatal(e);
      } else {
        // close() interrupted a task, typically an fsync, whose channel the interrupt closed. The
        // batch it was writing was never acknowledged, so this is the end of a clean stop.
        log.info("stopped_mid_task", "error", e.toString());
      }
    } catch (Error e) {
      fatal(e);
    } finally {
      completeOutcomes();
      failTransfers();
    }
  }

  private void fatal(Throwable e) {
    running = false;
    log.error("fatal", "error", e.toString());
    onFatal.run();
  }

  private void completeOutcomes() {
    for (int i = 0; i < doneFutures.size(); i++) {
      doneFutures.get(i).complete(doneOutcomes.get(i));
    }
    doneFutures.clear();
    doneOutcomes.clear();
  }

  /** Counts what goes out to peers. Runs on the loop thread. */
  private void countOutgoing(Message m) {
    switch (m) {
      case Message.SnapshotRequest sr -> {
        snapshotChunksSent.inc();
        snapshotBytesSent.add(sr.data().length);
      }
      case Message.ReadIndexRequest r -> readIndexForwarded.inc();
      case Message.ReadIndexResponse r -> readIndexAnswered.inc();
      default -> {}
    }
  }

  /**
   * On a leader, remembers the last index this round appended with the time it started processing.
   * A new term or a lost leadership drops what was waiting: those entries commit, if they do, under
   * another leader.
   */
  private void noteAppends(long now) {
    RaftNode node = replica.node();
    if (node.role() != RaftNode.Role.LEADER || node.term() != appendedTerm) {
      appendedCount = 0;
      appendedTerm = node.role() == RaftNode.Role.LEADER ? node.term() : 0;
      if (appendedTerm == 0) {
        return;
      }
    }
    long last = node.log().lastIndex();
    long newest =
        appendedCount == 0
            ? node.commitIndex()
            : appendedIndex[(appendedHead + appendedCount - 1) % COMMIT_SAMPLES];
    if (last <= newest) {
      return;
    }
    if (appendedCount == COMMIT_SAMPLES) {
      appendedIndex[(appendedHead + appendedCount - 1) % COMMIT_SAMPLES] = last;
      return;
    }
    int slot = (appendedHead + appendedCount) % COMMIT_SAMPLES;
    appendedIndex[slot] = last;
    appendedAt[slot] = now;
    appendedCount++;
  }

  /** Records the commit latency of every remembered round the commit index has now passed. */
  private void noteCommits() {
    if (appendedCount == 0) {
      return;
    }
    long commit = status.commitIndex();
    long now = System.nanoTime();
    while (appendedCount > 0 && appendedIndex[appendedHead] <= commit) {
      commitSeconds.observeNanos(now - appendedAt[appendedHead]);
      appendedHead = (appendedHead + 1) % COMMIT_SAMPLES;
      appendedCount--;
    }
  }

  /** Times the snapshots the replica takes and restores; called on the loop thread. */
  private static final class SnapshotTimer implements Replica.Listener {
    private final Metrics.Counter taken;
    private final Metrics.Counter restored;
    private final Metrics.Histogram takeSeconds;
    private final Metrics.Histogram restoreSeconds;
    private volatile long bytes;
    private long started;

    SnapshotTimer(Metrics metrics) {
      this.taken = metrics.counter("keel_snapshots_taken_total", "Snapshots this node took.");
      this.restored =
          metrics.counter(
              "keel_snapshots_restored_total", "Snapshots from a leader this node restored.");
      this.takeSeconds =
          metrics.histogram(
              "keel_snapshot_take_seconds",
              "Time to write the state machine to a snapshot and compact the log.");
      this.restoreSeconds =
          metrics.histogram(
              "keel_snapshot_restore_seconds",
              "Time to replace the state machine from a received snapshot.");
      metrics.gauge(
          "keel_snapshot_bytes", "Size of this node's latest snapshot data.", () -> bytes);
    }

    @Override
    public void snapshotStarting() {
      started = System.nanoTime();
    }

    @Override
    public void snapshotTaken(long index, long size) {
      takeSeconds.observeNanos(System.nanoTime() - started);
      taken.inc();
      bytes = size;
    }

    @Override
    public void restoreStarting() {
      started = System.nanoTime();
    }

    @Override
    public void restored(long index, long size) {
      restoreSeconds.observeNanos(System.nanoTime() - started);
      restored.inc();
      bytes = size;
    }
  }

  private void publishStatus() {
    NodeStatus prev = status;
    var s = replica.status();
    var node = replica.node();
    NodeStatus next =
        new NodeStatus(
            id,
            s.role(),
            s.term(),
            s.leader(),
            s.commitIndex(),
            replica.appliedIndex(),
            s.lastIndex(),
            s.snapshotIndex(),
            node.config(),
            node.configIndex(),
            node.followers());
    List<FollowerTracker.Change> changes =
        followerTracker.update(System.nanoTime(), next.lastIndex(), next.followers());
    followerHealth = followerTracker.health();
    status = next;
    for (FollowerTracker.Change c : changes) {
      FollowerTracker.Health h = c.follower();
      if (c.slow()) {
        log.warn(
            "slow_follower",
            "follower",
            h.id(),
            "lag",
            h.lag(),
            "delay_ms",
            h.delayMillis(),
            "snapshot",
            h.snapshot());
      } else {
        log.info("follower_caught_up", "follower", h.id(), "lag", h.lag());
      }
    }
    if (prev == null) {
      log.info(
          "started",
          "term",
          next.term(),
          "last_index",
          next.lastIndex(),
          "snapshot_index",
          next.snapshotIndex());
      return;
    }
    if (!next.leader().isEmpty() && !next.leader().equals(prev.leader())) {
      leaderChanges.inc();
    }
    if (prev.role() != next.role()
        || prev.term() != next.term()
        || !prev.leader().equals(next.leader())) {
      log.info("role", "role", next.role(), "term", next.term(), "leader", next.leader());
    }
    if (prev.snapshotIndex() != next.snapshotIndex()) {
      log.info("snapshot", "index", next.snapshotIndex());
    }
    if (!prev.config().equals(next.config())) {
      log.info("configuration", "voters", next.config().voterIds(), "members", next.config().ids());
    }
  }

  /**
   * Sets the highest feature version this node reports to its leaders. Call before {@link #start}.
   */
  public void supportFeatures(int version) {
    replica.node().supportFeatures(version);
  }

  /**
   * On a leader, the highest feature version every member supports ({@link
   * RaftNode#clusterFeatureSupport}); 0 otherwise. Only on the loop thread, as in a read's query.
   */
  int clusterFeatureSupport() {
    return replica.node().clusterFeatureSupport();
  }

  /** The state machine, for reads that run on the loop thread. */
  public StateMachine machine() {
    return machine;
  }

  /** Lets a task run on the loop thread; false if the loop is full or stopped. */
  public boolean execute(Runnable task) {
    return submit(task);
  }

  public boolean isRunning() {
    return running && thread.isAlive();
  }

  /**
   * Whether this node is ready for client traffic. It is when its event loop runs, it knows a
   * leader, it has applied all but {@link Settings#readyMaxApplyLag()} of the entries it knows are
   * committed, and, when it leads, enough of its voters keep up to commit without waiting on a slow
   * one. A leader with slow followers that still has such a quorum stays ready: it commits with the
   * others, and clients sent elsewhere would only be redirected back to it. Its slow followers are
   * reported either way.
   */
  public Readiness readiness() {
    return assess(status, followerHealth, isRunning(), settings);
  }

  /** The readiness of a node in state {@code s} whose leader sees {@code followers} so. */
  static Readiness assess(
      NodeStatus s, List<FollowerTracker.Health> followers, boolean running, Settings settings) {
    long applyLag = Math.max(0, s.commitIndex() - s.appliedIndex());
    List<String> reasons = new ArrayList<>(0);
    if (!running) {
      reasons.add("event loop stopped");
    }
    if (s.leader().isEmpty()) {
      reasons.add("no leader known");
    }
    if (applyLag > settings.readyMaxApplyLag()) {
      reasons.add(
          "applied index "
              + s.appliedIndex()
              + " is "
              + applyLag
              + " entries behind commit index "
              + s.commitIndex());
    }
    if (isLeader(s) && !followers.isEmpty()) {
      Set<String> keepingUp = new HashSet<>();
      keepingUp.add(s.id());
      for (FollowerTracker.Health h : followers) {
        if (!h.slow()) {
          keepingUp.add(h.id());
        }
      }
      keepingUp.retainAll(s.config().voterIds());
      if (!s.config().hasQuorum(keepingUp)) {
        reasons.add(
            "only "
                + keepingUp.size()
                + " of "
                + s.config().voterIds().size()
                + " voters keep up, fewer than a quorum of "
                + s.config().quorum());
      }
    }
    return new Readiness(
        List.copyOf(reasons),
        s.role(),
        s.leader(),
        applyLag,
        settings.readyMaxApplyLag(),
        settings.slowFollowerMs(),
        followers);
  }

  public Optional<Member> member(String memberId) {
    return status.config().member(memberId);
  }

  @Override
  public void close() {
    running = false;
    thread.interrupt();
    try {
      thread.join(5_000);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
