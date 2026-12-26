package io.github.laiwf94.keel.replica;

import io.github.laiwf94.keel.raft.ConfigChangeException;
import io.github.laiwf94.keel.raft.Configuration;
import io.github.laiwf94.keel.raft.Entry;
import io.github.laiwf94.keel.raft.EntryType;
import io.github.laiwf94.keel.raft.Member;
import io.github.laiwf94.keel.raft.Message;
import io.github.laiwf94.keel.raft.NotLeaderException;
import io.github.laiwf94.keel.raft.RaftNode;
import io.github.laiwf94.keel.raft.RaftOptions;
import io.github.laiwf94.keel.raft.ReadMode;
import io.github.laiwf94.keel.raft.Ready;
import io.github.laiwf94.keel.raft.Snapshot;
import io.github.laiwf94.keel.raft.SnapshotSink;
import io.github.laiwf94.keel.raft.Storage;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * Drives one {@link RaftNode}: it persists, sends and applies what the node produces, and matches
 * applied entries back to the callers that proposed them. It is single-threaded and has no clock,
 * so the simulator calls it directly and the server wraps it in one event-loop thread.
 *
 * <p>Order inside {@link #process()} is what makes a crash safe: storage is synced before any
 * message leaves, and a client hears about a write only after it is committed and applied.
 */
public final class Replica {
  /**
   * Traced writes held at once, beyond which applied ones are let go before every follower has
   * acknowledged them, so a follower that is down does not make them pile up.
   */
  static final int MAX_TRACED = 1024;

  /**
   * Told about the snapshots a replica takes and restores, on the replica's thread, so a driver
   * with a clock can time them. Every method does nothing unless overridden.
   */
  public interface Listener {
    Listener NONE = new Listener() {};

    /** The state machine is about to be written out to a new snapshot. */
    default void snapshotStarting() {}

    /**
     * The snapshot begun by the last {@link #snapshotStarting()} is stored at {@code index}, with
     * {@code bytes} of state machine data, and the log up to {@code index} is compacted away.
     */
    default void snapshotTaken(long index, long bytes) {}

    /** The state machine is about to be replaced from a snapshot the leader sent. */
    default void restoreStarting() {}

    /** The state machine now holds the snapshot at {@code index}, of {@code bytes} of data. */
    default void restored(long index, long bytes) {}
  }

  /**
   * Told, on the replica's thread, about each stage a traced write reaches on this leader, in this
   * order: proposed, then persisted and replicated in any order (one call per follower that
   * acknowledges it while this node leads), then committed and applied. A write that is not applied
   * stops short; its callback says why. Every method does nothing unless overridden.
   */
  public interface Tracer {
    Tracer NONE = new Tracer() {};

    /** The write was appended to the leader's log at {@code index} in {@code term}. */
    default void proposed(Trace t, long index, long term) {}

    /** The leader's own fsync now covers the write. */
    default void persisted(Trace t, long index) {}

    /** {@code follower} acknowledged holding the write. */
    default void replicated(Trace t, long index, String follower) {}

    /** A quorum holds the write, so it is committed. */
    default void committed(Trace t, long index) {}

    /** The state machine applied the write. */
    default void applied(Trace t, long index) {}
  }

  private record Pending(long term, Consumer<Outcome> callback) {}

  private final RaftNode node;
  private final Storage storage;
  private final StateMachine machine;
  private final Consumer<Message> transport;
  private final long snapshotEvery;
  private final Listener listener;
  private final TreeMap<Long, Pending> pending = new TreeMap<>();
  private final Map<Long, Consumer<ReadOutcome>> reads = new HashMap<>();
  private final TreeMap<Long, List<Consumer<ReadOutcome>>> readsAwaitingApply = new TreeMap<>();
  private long nextReadContext;
  private Tracer tracer = Tracer.NONE;
  // Traced writes by index, from their proposal until they are applied and every follower holds
  // them (or more than MAX_TRACED are held), and how far each stage has been reported, so that an
  // acknowledgement or a commit visits only the traced writes it newly covers.
  private final TreeMap<Long, Trace> traced = new TreeMap<>();
  private final Map<String, Long> replicatedUpTo = new HashMap<>();
  private long persistedUpTo;
  private long committedUpTo;
  private long appliedIndex;
  private Ready.Status status;

  public Replica(
      String id,
      Configuration initial,
      RaftOptions opts,
      Storage storage,
      StateMachine machine,
      Random random,
      Consumer<Message> transport,
      long snapshotEvery) {
    this(id, initial, opts, storage, machine, random, transport, snapshotEvery, Listener.NONE);
  }

  public Replica(
      String id,
      Configuration initial,
      RaftOptions opts,
      Storage storage,
      StateMachine machine,
      Random random,
      Consumer<Message> transport,
      long snapshotEvery,
      Listener listener) {
    if (snapshotEvery < 1) {
      throw new IllegalArgumentException("snapshotEvery must be positive");
    }
    this.snapshotEvery = snapshotEvery;
    this.storage = storage;
    this.machine = machine;
    this.transport = transport;
    this.listener = listener;
    this.node = new RaftNode(id, initial, opts, storage, random);
    node.observe(
        new RaftNode.Observer() {
          @Override
          public void matched(String follower, long match) {
            traceReplicated(follower, match);
          }

          @Override
          public void committed(long index) {
            traceCommitted(index);
          }
        });
    this.status = node.status();
    this.appliedIndex = node.log().snapshot().index();
  }

  public RaftNode node() {
    return node;
  }

  public long appliedIndex() {
    return appliedIndex;
  }

  public Ready.Status status() {
    return status;
  }

  public void tick() {
    node.tick();
  }

  /** Real tick periods since start; see {@link RaftNode#observeClock}. */
  public void observeClock(long ticksSinceStart) {
    node.observeClock(ticksSinceStart);
  }

  public void receive(Message m) {
    node.step(m);
  }

  /**
   * Proposes a command. The callback runs on this replica's thread once the outcome is known, from
   * inside {@link #process()} or immediately if this node is not the leader.
   */
  public void propose(byte[] command, Consumer<Outcome> callback) {
    submit(() -> node.propose(command), callback);
  }

  /**
   * Proposes a command as {@link #propose(byte[], Consumer)} does, and with a trace reports each
   * stage it reaches to the {@link Tracer}.
   */
  public void propose(byte[] command, Optional<Trace> trace, Consumer<Outcome> callback) {
    if (trace.isEmpty()) {
      propose(command, callback);
      return;
    }
    Trace t = trace.get();
    submit(
        () -> {
          long index = node.propose(command);
          traced.put(index, t);
          tracer.proposed(t, index, node.term());
          return index;
        },
        callback);
  }

  /** Traced writes held for stages still to report. */
  int tracesHeld() {
    return traced.size();
  }

  /** Sets who is told about the stages of traced writes; {@link Tracer#NONE} by default. */
  public void trace(Tracer t) {
    this.tracer = t;
  }

  /** Adds a server as a learner; the leader promotes it to voter once it has caught up. */
  public void addServer(Member member, Consumer<Outcome> callback) {
    submit(() -> node.addServer(member), callback);
  }

  public void removeServer(String id, Consumer<Outcome> callback) {
    submit(() -> node.removeServer(id), callback);
  }

  private void submit(LongSupplier append, Consumer<Outcome> callback) {
    long index;
    try {
      index = append.getAsLong();
    } catch (NotLeaderException e) {
      callback.accept(new Outcome.NotLeader(e.leaderHint()));
      return;
    } catch (ConfigChangeException e) {
      callback.accept(new Outcome.Rejected(e.getMessage()));
      return;
    }
    pending.put(index, new Pending(node.term(), callback));
  }

  /**
   * Asks to serve a read. The callback runs on this replica's thread once the read is safe (or has
   * failed), so it can read the state machine directly. A follower forwards linearizable reads to
   * its leader and serves them itself; see {@link RaftNode#read}.
   */
  public void read(ReadMode mode, Consumer<ReadOutcome> callback) {
    long context = ++nextReadContext;
    try {
      node.read(context, mode);
    } catch (NotLeaderException e) {
      callback.accept(new ReadOutcome.NotLeader(e.leaderHint()));
      return;
    }
    reads.put(context, callback);
  }

  /**
   * Runs one round: persist, send, apply, answer. Call after every batch of ticks and steps.
   *
   * <p>A leader's AppendEntries and InstallSnapshot messages go out before the fsync: they promise
   * nothing about the leader's own disk, so the leader writes in parallel with its followers
   * (thesis section 10.2.1) and counts itself toward a commit only once its fsync returns. Read
   * index requests and answers go out early too: they are about the commit index and the heartbeat
   * round, never about this node's disk. Every other message (votes, acknowledgements) waits for
   * the fsync, because it is a promise about durable state.
   */
  public void process() {
    for (int round = 0; round < 4; round++) {
      Ready r = node.ready();
      List<Message> afterSync = new ArrayList<>();
      for (Message m : r.messages()) {
        if (m instanceof Message.AppendRequest
            || m instanceof Message.SnapshotRequest
            || m instanceof Message.ReadIndexRequest
            || m instanceof Message.ReadIndexResponse) {
          transport.accept(m);
        } else {
          afterSync.add(m);
        }
      }
      storage.sync();
      tracePersisted();
      node.markDurable();
      afterSync.forEach(transport);
      apply(r);
      if (!node.hasReady()) {
        return;
      }
    }
  }

  private void apply(Ready r) {
    r.snapshot().ifPresent(this::restore);
    for (Entry e : r.committed()) {
      apply(e);
    }
    for (long context : r.readsFailed()) {
      Consumer<ReadOutcome> cb = reads.remove(context);
      if (cb != null) {
        cb.accept(
            new ReadOutcome.Failed("leadership changed or the leader did not confirm the read"));
      }
    }
    for (Ready.ReadState rs : r.reads()) {
      Consumer<ReadOutcome> cb = reads.remove(rs.context());
      if (cb != null) {
        readsAwaitingApply.computeIfAbsent(rs.index(), k -> new ArrayList<>()).add(cb);
      }
    }
    while (!readsAwaitingApply.isEmpty() && readsAwaitingApply.firstKey() <= appliedIndex) {
      for (Consumer<ReadOutcome> cb : readsAwaitingApply.pollFirstEntry().getValue()) {
        cb.accept(new ReadOutcome.Served(appliedIndex));
      }
    }
    if (!traced.isEmpty()) {
      pruneTraces();
    }
    if (appliedIndex - node.log().snapshot().index() >= snapshotEvery) {
      compact();
    }
    Ready.Status before = status;
    status = r.status();
    if (status.role() != RaftNode.Role.LEADER || status.term() != before.term()) {
      failPending("leadership changed before the entry was applied");
    }
  }

  /**
   * Snapshots the state machine at the applied index. The machine serializes straight into a sink
   * from storage, which for file storage is the new snapshot file, so the serialized state is never
   * held in memory.
   */
  private void compact() {
    listener.snapshotStarting();
    SnapshotSink sink = storage.beginSnapshot();
    try (OutputStream out = new BufferedOutputStream(sink.stream(), 64 << 10)) {
      machine.snapshot(out);
    } catch (IOException | RuntimeException e) {
      sink.abort();
      if (e instanceof IOException io) {
        throw new UncheckedIOException("state machine snapshot failed: " + io.getMessage(), io);
      }
      throw (RuntimeException) e;
    }
    node.compact(appliedIndex, sink);
    Snapshot taken = node.latestSnapshot().orElseThrow();
    listener.snapshotTaken(taken.meta().index(), taken.data().size());
  }

  /** Restores the state machine from a snapshot, streamed from storage. */
  private void restore(Snapshot s) {
    listener.restoreStarting();
    try (InputStream in = s.data().open()) {
      machine.restore(in);
    } catch (IOException e) {
      throw new UncheckedIOException("snapshot restore failed: " + e.getMessage(), e);
    }
    appliedIndex = s.meta().index();
    traced.headMap(appliedIndex, true).clear();
    machine.restored(appliedIndex);
    listener.restored(appliedIndex, s.data().size());
    // Proposals the snapshot covers were either applied by others or overwritten; we cannot
    // tell which from here.
    while (!pending.isEmpty() && pending.firstKey() <= appliedIndex) {
      pending
          .pollFirstEntry()
          .getValue()
          .callback()
          .accept(new Outcome.Unknown("covered by a snapshot"));
    }
  }

  private void apply(Entry e) {
    byte[] result =
        e.type() == EntryType.COMMAND ? machine.apply(e.index(), e.data()) : new byte[0];
    appliedIndex = e.index();
    // Anything proposed at a lower index that is still pending was overwritten by another leader.
    while (!pending.isEmpty() && pending.firstKey() < e.index()) {
      Map.Entry<Long, Pending> lost = pending.pollFirstEntry();
      traced.remove(lost.getKey());
      lost.getValue().callback().accept(new Outcome.Unknown("overwritten"));
    }
    Pending p = pending.remove(e.index());
    if (p == null) {
      return;
    }
    if (p.term() == e.term()) {
      Trace t = traced.get(e.index());
      if (t != null) {
        tracer.applied(t, e.index());
      }
      p.callback().accept(new Outcome.Applied(e.index(), result));
    } else {
      traced.remove(e.index());
      p.callback().accept(new Outcome.Unknown("overwritten by another leader"));
    }
  }

  private void failPending(String reason) {
    resetTraces();
    if (pending.isEmpty()) {
      return;
    }
    List<Pending> all = new ArrayList<>(pending.values());
    pending.clear();
    for (Pending p : all) {
      p.callback().accept(new Outcome.Unknown(reason));
    }
  }

  private void resetTraces() {
    traced.clear();
    replicatedUpTo.clear();
    persistedUpTo = 0;
    committedUpTo = 0;
  }

  /**
   * Lets go of applied traced writes that every follower now holds, and of the oldest applied ones
   * while more than {@link #MAX_TRACED} are held.
   */
  private void pruneTraces() {
    long held = Long.MAX_VALUE;
    for (RaftNode.FollowerState f : node.followers()) {
      held = Math.min(held, f.match());
    }
    while (!traced.isEmpty()) {
      long first = traced.firstKey();
      if (first > appliedIndex || (first > held && traced.size() <= MAX_TRACED)) {
        return;
      }
      traced.pollFirstEntry();
    }
  }

  /** Reports the traced writes this node's next fsync makes durable. */
  private void tracePersisted() {
    if (traced.isEmpty()) {
      return;
    }
    long last = node.log().lastIndex();
    for (Map.Entry<Long, Trace> e : traced.subMap(persistedUpTo, false, last, true).entrySet()) {
      tracer.persisted(e.getValue(), e.getKey());
    }
    persistedUpTo = Math.max(persistedUpTo, last);
  }

  private void traceReplicated(String follower, long match) {
    if (traced.isEmpty()) {
      return;
    }
    long from = replicatedUpTo.getOrDefault(follower, 0L);
    if (match <= from) {
      return;
    }
    for (Map.Entry<Long, Trace> e : traced.subMap(from, false, match, true).entrySet()) {
      tracer.replicated(e.getValue(), e.getKey(), follower);
    }
    replicatedUpTo.put(follower, match);
  }

  private void traceCommitted(long index) {
    if (traced.isEmpty() || index <= committedUpTo) {
      return;
    }
    for (Map.Entry<Long, Trace> e : traced.subMap(committedUpTo, false, index, true).entrySet()) {
      tracer.committed(e.getValue(), e.getKey());
    }
    committedUpTo = index;
  }
}
