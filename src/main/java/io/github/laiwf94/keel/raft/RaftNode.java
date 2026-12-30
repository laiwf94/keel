package io.github.laiwf94.keel.raft;

import io.github.laiwf94.keel.raft.Message.AppendRequest;
import io.github.laiwf94.keel.raft.Message.AppendResponse;
import io.github.laiwf94.keel.raft.Message.ReadIndexRequest;
import io.github.laiwf94.keel.raft.Message.ReadIndexResponse;
import io.github.laiwf94.keel.raft.Message.SnapshotRequest;
import io.github.laiwf94.keel.raft.Message.SnapshotResponse;
import io.github.laiwf94.keel.raft.Message.SnapshotResult;
import io.github.laiwf94.keel.raft.Message.TimeoutNow;
import io.github.laiwf94.keel.raft.Message.VoteRequest;
import io.github.laiwf94.keel.raft.Message.VoteResponse;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;

/**
 * One Raft participant as a deterministic state machine. It never touches a clock, a socket or a
 * thread: the driver calls {@link #tick()} at a fixed interval, feeds received messages to {@link
 * #step}, and collects the results from {@link #ready()}. That is what lets the simulator and the
 * server run exactly the same code.
 *
 * <p>Section numbers in comments refer to the extended Raft paper (Ongaro and Ousterhout) unless
 * they say "thesis", which means Ongaro's PhD thesis, "Consensus: Bridging Theory and Practice".
 */
public final class RaftNode {
  public enum Role {
    FOLLOWER,
    PRE_CANDIDATE,
    CANDIDATE,
    LEADER
  }

  private static final String NONE = "";

  /** What the leader knows about one follower's log (section 5.3). */
  static final class Progress {
    enum State {
      /** Send one batch at a time until the follower's match point is found. */
      PROBE,
      /** The follower is in step: stream batches without waiting for each reply. */
      REPLICATE,
      /** The follower needs entries we compacted; a snapshot is on its way. */
      SNAPSHOT
    }

    long match;
    long next;
    State state = State.PROBE;
    boolean paused;
    long ackedSeq;
    // InstallSnapshot in chunks: the snapshot this transfer sends, kept even if the leader takes a
    // newer one meanwhile so the follower can resume it; the bytes the follower confirmed holding;
    // the offset of the next chunk to send; whether the last chunk went out; the offset the
    // transfer last went back to on a rejection, or -1; and ticks since the follower last
    // confirmed progress.
    Snapshot snapshot;
    long snapshotAcked;
    long snapshotSent;
    boolean snapshotDoneSent;
    long snapshotRewound = -1;
    int snapshotElapsed;
    // The highest feature version the follower reported in this term, or 0 before it replied.
    int features;

    Progress(long next) {
      this.next = next;
    }
  }

  private final String id;
  private final RaftOptions opts;
  private final Storage storage;
  private final Random random;
  private Observer observer = Observer.NONE;
  private int maxFeatureVersion = Feature.LATEST;
  private final RaftLog log;

  private long term;
  private String votedFor;
  private Role role = Role.FOLLOWER;
  private String leaderId = NONE;
  private long commitIndex;
  private long handedOut;
  // The last index known to be on this node's disk. A leader counts itself toward a commit only
  // up to here, which lets it send entries to followers before its own fsync finishes.
  private long durableIndex;

  private int electionElapsed;
  private int randomizedElectionTicks;
  private int heartbeatElapsed;
  private int checkQuorumElapsed;
  // A freshly started node behaves as if it had just heard from a leader until one election
  // timeout passes, so a restart cannot cut short another leader's lease (see inLease()).
  private boolean bootGuard = true;

  private final Set<String> votesGranted = new HashSet<>();
  private final Set<String> votesRejected = new HashSet<>();
  private final Set<String> recentlyActive = new HashSet<>();

  private final Map<String, Progress> progress = new LinkedHashMap<>();
  private long seq;
  private boolean broadcastPending;
  // Leadership transfer (thesis section 3.10): the voter this leader is handing over to, and how
  // many ticks ago the current phase started: catching the target up, then, from the first
  // TimeoutNow, its election. While set, the leader accepts no new proposals.
  private String transferee = NONE;
  private int transferElapsed;
  private boolean timeoutNowSent;
  // Set once this leader has sent TimeoutNow in its term. Voters grant a transfer election even
  // while they still count this leader's lease, so from then on the lease is void and lease reads
  // fall back to a ReadIndex round.
  private boolean leaseRevoked;
  private long termStartIndex;

  // Reads (thesis section 6.4). Time is counted in ticks for the lease. A read a follower
  // forwarded has that follower as its origin and its batch number as its context; a read of the
  // leader's own has no origin.
  private record PendingRead(long context, ReadMode mode, long index, long seq, String origin) {}

  // A batch of reads this follower forwarded to its leader: the leader, the tick it went out at,
  // and the contexts of the reads in it.
  private record Forwarded(String leader, long sentAt, List<Long> contexts) {}

  private long now;
  private long clockFloor;
  private long leaseExpiry;
  private final TreeMap<Long, Long> seqSentAt = new TreeMap<>();
  private final List<PendingRead> readsAwaitingTermCommit = new ArrayList<>();
  private final ArrayDeque<PendingRead> readsAwaitingQuorum = new ArrayDeque<>();
  private final List<Ready.ReadState> readsReady = new ArrayList<>();
  private final List<Long> readsFailed = new ArrayList<>();
  private boolean readRoundPending;
  // Follower reads: those not yet sent to the leader, and the batches waiting for its answer, in
  // the order they went out.
  private final List<Long> readsToForward = new ArrayList<>();
  private final LinkedHashMap<Long, Forwarded> forwarded = new LinkedHashMap<>();
  private long forwardBatch;

  private final List<Message> outbox = new ArrayList<>();
  private Snapshot latestSnapshot;
  private Snapshot toRestore;
  private Inbound inbound;

  /**
   * A snapshot this follower is receiving in chunks: who sends it, in which term, and the bytes
   * received so far, which always form a prefix of the snapshot. The bytes go straight to a sink
   * from {@link Storage#beginSnapshot}, so file storage holds them in a temporary file and a
   * snapshot of any size is received with one chunk in memory.
   */
  private static final class Inbound {
    final String leader;
    final long term;
    final SnapshotMeta meta;
    final SnapshotSink sink;

    Inbound(String leader, long term, SnapshotMeta meta, SnapshotSink sink) {
      this.leader = leader;
      this.term = term;
      this.meta = meta;
      this.sink = sink;
    }

    long size() {
      return sink.size();
    }

    boolean carries(SnapshotRequest sr) {
      return sr.from().equals(leader) && sr.term() == term && sr.meta().equals(meta);
    }

    /** Appends the part of {@code sr} past the bytes held. */
    void append(SnapshotRequest sr) {
      int skip = (int) (sink.size() - sr.offset());
      int add = sr.data().length - skip;
      if (add > 0) {
        sink.write(sr.data(), skip, add);
      }
    }
  }

  public RaftNode(
      String id, Configuration initial, RaftOptions opts, Storage storage, Random random) {
    this.id = Member.validateId(id);
    this.opts = opts;
    this.storage = storage;
    this.random = random;
    Storage.State st = storage.load();
    SnapshotMeta meta =
        st.snapshot().map(Snapshot::meta).orElseGet(() -> new SnapshotMeta(0, 0, initial));
    this.log = new RaftLog(meta, st.entries());
    this.term = st.hardState().term();
    this.votedFor = st.hardState().votedFor();
    this.commitIndex = meta.index();
    this.handedOut = meta.index();
    this.durableIndex = log.lastIndex();
    this.latestSnapshot = st.snapshot().orElse(null);
    this.toRestore = latestSnapshot;
    resetElectionTimer();
  }

  /**
   * Told, on the caller's thread and while the node is in the middle of {@link #step} or {@link
   * #markDurable}, when replication makes progress, so a driver can follow single entries through
   * it. It must not call back into the node. Every method does nothing unless overridden.
   */
  public interface Observer {
    Observer NONE = new Observer() {};

    /** On a leader: {@code follower} now holds every entry up to {@code match}. */
    default void matched(String follower, long match) {}

    /** On a leader: the commit index rose to {@code index}, now stored on a quorum. */
    default void committed(long index) {}
  }

  /**
   * Sets the highest {@linkplain Feature feature version} this node reports to its leaders; {@link
   * Feature#LATEST} by default. Tests set it to stand in for an older or newer release.
   */
  public void supportFeatures(int version) {
    this.maxFeatureVersion = Feature.validate(version);
  }

  /** The highest feature version this node reports to its leaders. */
  public int maxFeatureVersion() {
    return maxFeatureVersion;
  }

  /**
   * On a leader, the highest feature version every member of the configuration supports: the least
   * of this node's own and what each follower and learner last reported in this term, where one
   * that has not replied yet counts as {@link Feature#BASE}. 0 unless this node leads. The cluster
   * may be raised to this version, never past it.
   */
  public int clusterFeatureSupport() {
    if (role != Role.LEADER) {
      return 0;
    }
    int least = maxFeatureVersion;
    for (String member : config().ids()) {
      if (member.equals(id)) {
        continue;
      }
      Progress pr = progress.get(member);
      int reported = pr == null || pr.features == 0 ? Feature.BASE.version() : pr.features;
      least = Math.min(least, reported);
    }
    return least;
  }

  /** Sets who is told about replication progress; {@link Observer#NONE} by default. */
  public void observe(Observer o) {
    this.observer = o;
  }

  public String id() {
    return id;
  }

  public Role role() {
    return role;
  }

  public long term() {
    return term;
  }

  public Optional<String> leader() {
    return leaderId.isEmpty() ? Optional.empty() : Optional.of(leaderId);
  }

  public Configuration config() {
    return log.latestConfig();
  }

  /** The index of the entry that set {@link #config()}, or the snapshot's index if none has. */
  public long configIndex() {
    return log.latestConfigIndex();
  }

  public long commitIndex() {
    return commitIndex;
  }

  /** The voter this leader is handing leadership to, while a transfer is in progress. */
  public Optional<String> transferee() {
    return transferee.isEmpty() ? Optional.empty() : Optional.of(transferee);
  }

  /**
   * Whether this node leads and has sent {@link TimeoutNow} in its term. The target may still act
   * on it after the transfer has been given up, so until another node is known to lead or an
   * election timeout of the caller's has passed, a given-up transfer has not yet failed.
   */
  public boolean sentTimeoutNow() {
    return role == Role.LEADER && leaseRevoked;
  }

  /** Read-only view of the log, for tests and status. */
  public RaftLog log() {
    return log;
  }

  /**
   * The snapshot the log starts after, with its bytes, or empty if this node has never had one. The
   * bytes stay valid only while storage holds them: a caller that reads them later takes a
   * reference with {@link SnapshotData#retain()} first.
   */
  public Optional<Snapshot> latestSnapshot() {
    return Optional.ofNullable(latestSnapshot);
  }

  /**
   * What a leader knows about one follower: the highest index it holds that matches the leader's
   * log, and whether the follower is so far behind that a snapshot is on its way to it.
   */
  public record FollowerState(String id, long match, boolean snapshot) {}

  /**
   * The followers and learners this leader replicates to, in configuration order. Empty unless this
   * node leads.
   */
  public List<FollowerState> followers() {
    if (role != Role.LEADER || progress.isEmpty()) {
      return List.of();
    }
    List<FollowerState> out = new ArrayList<>(progress.size());
    for (Map.Entry<String, Progress> e : progress.entrySet()) {
      Progress pr = e.getValue();
      out.add(new FollowerState(e.getKey(), pr.match, pr.state == Progress.State.SNAPSHOT));
    }
    return out;
  }

  /** Advances logical time by one tick. */
  public void tick() {
    now++;
    if (role == Role.LEADER) {
      tickLeader();
      return;
    }
    electionElapsed++;
    if (electionElapsed >= opts.electionTicks()) {
      bootGuard = false;
    }
    expireForwardedReads();
    if (electionElapsed >= randomizedElectionTicks) {
      if (config().isVoter(id)) {
        campaign(true);
      } else {
        // A non-voter never campaigns, but it has not heard from a leader for a whole timeout:
        // keep the timer expired so inLease() stops vouching for that leader and the node answers
        // votes from the members that need it. Resetting the timer here revived the lease for
        // electionTicks out of every timeout, so the node ignored almost every vote (#83).
        electionElapsed = randomizedElectionTicks;
      }
    }
  }

  /**
   * Tells the node how many tick periods have really passed since it started, by the driver's
   * monotonic clock. Ticks can fall behind real time while the driver's thread is paused (a stalled
   * fsync, a long garbage collection); the lease is measured on whichever of the two is ahead, so a
   * leader whose lease ran out during a pause confirms its next lease read with a heartbeat round
   * instead of answering from a stale state. Timers still run on ticks only, so a pause does not
   * fire them in a burst.
   */
  public void observeClock(long ticksSinceStart) {
    clockFloor = Math.max(clockFloor, ticksSinceStart);
  }

  /** The lease clock, in ticks. */
  private long clock() {
    return Math.max(now, clockFloor);
  }

  private void tickLeader() {
    // A transfer whose target has not caught up within an election timeout, or has not taken over
    // within an election timeout of the first TimeoutNow, has failed (the target is down,
    // partitioned or too slow): give up and take proposals again.
    if (!transferee.isEmpty() && ++transferElapsed >= opts.electionTicks()) {
      abortTransfer();
    }
    // Check quorum (thesis section 6.2): a leader that has not heard from a majority within an
    // election timeout steps down, so a leader stranded in a minority stops accepting work.
    if (++checkQuorumElapsed >= opts.electionTicks()) {
      checkQuorumElapsed = 0;
      recentlyActive.add(id);
      boolean ok = config().hasQuorum(recentlyActive);
      recentlyActive.clear();
      if (!ok) {
        becomeFollower(term, NONE);
        return;
      }
    }
    if (++heartbeatElapsed >= opts.heartbeatTicks()) {
      heartbeatElapsed = 0;
      broadcastHeartbeat();
    }
    for (Map.Entry<String, Progress> e : progress.entrySet()) {
      Progress pr = e.getValue();
      if (pr.state == Progress.State.SNAPSHOT && ++pr.snapshotElapsed >= opts.electionTicks()) {
        // No progress for an election timeout: a chunk or its reply was probably lost. Resume
        // from the last offset the follower confirmed.
        pr.snapshotElapsed = 0;
        pr.snapshotSent = pr.snapshotAcked;
        pr.snapshotDoneSent = false;
        pr.snapshotRewound = -1;
        sendSnapshotChunks(e.getKey());
      }
    }
  }

  /**
   * Whether this node believes a leader is alive. While it does, it ignores votes for a higher term
   * (thesis section 4.2.3). That keeps removed or partitioned nodes from deposing a healthy leader,
   * and it is what makes lease reads safe.
   */
  private boolean inLease() {
    if (role == Role.LEADER) {
      return true;
    }
    return (!leaderId.isEmpty() || bootGuard) && electionElapsed < opts.electionTicks();
  }

  /**
   * Appends a command to the leader's log and returns its index. The command is committed once a
   * majority stores it; the driver learns that from {@link Ready#committed()}.
   *
   * @throws NotLeaderException if this node is not the leader
   */
  public long propose(byte[] command) {
    if (role != Role.LEADER) {
      throw new NotLeaderException(leaderId);
    }
    if (!transferee.isEmpty()) {
      // New entries would only make the target fall behind again; point the client at it.
      throw new NotLeaderException(transferee);
    }
    Entry e = new Entry(log.lastIndex() + 1, term, EntryType.COMMAND, command);
    appendLocal(e);
    return e.index();
  }

  /**
   * Hands leadership to {@code target}, a voter (thesis section 3.10). The leader stops taking
   * proposals, brings the target's log up to its own, then sends it {@link TimeoutNow} so it starts
   * an election at once; with an up-to-date log it wins in about one round trip. If the target has
   * not caught up within an election timeout, or has not taken over within an election timeout of
   * the first TimeoutNow, the transfer is abandoned and this node goes on leading. Asking for a new
   * target replaces a transfer in progress; asking for the same one again changes nothing.
   *
   * @throws NotLeaderException if this node is not the leader
   * @throws IllegalArgumentException if {@code target} is this node or not a voter
   */
  public void transferLeadership(String target) {
    if (role != Role.LEADER) {
      throw new NotLeaderException(leaderId);
    }
    if (target.equals(id)) {
      throw new IllegalArgumentException(id + " already leads");
    }
    if (!config().isVoter(target) || !progress.containsKey(target)) {
      throw new IllegalArgumentException(target + " is not a voter");
    }
    if (target.equals(transferee)) {
      return;
    }
    transferee = target;
    transferElapsed = 0;
    timeoutNowSent = false;
    if (progress.get(target).match == log.lastIndex()) {
      sendTimeoutNow(target);
    } else {
      sendAppend(target, false);
    }
  }

  /**
   * The voter best placed to take over from this leader: one that is streaming entries in step with
   * the leader if there is one, then the one with the most of the log, then the first in the
   * configuration. Empty if this node is not the leader or is the only voter.
   */
  public Optional<String> bestTransferTarget() {
    if (role != Role.LEADER) {
      return Optional.empty();
    }
    String best = NONE;
    Progress bestPr = null;
    for (var e : progress.entrySet()) {
      String peer = e.getKey();
      Progress pr = e.getValue();
      if (peer.equals(id) || !config().isVoter(peer)) {
        continue;
      }
      if (bestPr == null || betterTarget(pr, bestPr)) {
        best = peer;
        bestPr = pr;
      }
    }
    return best.isEmpty() ? Optional.empty() : Optional.of(best);
  }

  private static boolean betterTarget(Progress a, Progress b) {
    boolean aInStep = a.state == Progress.State.REPLICATE;
    boolean bInStep = b.state == Progress.State.REPLICATE;
    if (aInStep != bInStep) {
      return aInStep;
    }
    return a.match > b.match;
  }

  private void abortTransfer() {
    transferee = NONE;
    transferElapsed = 0;
    timeoutNowSent = false;
  }

  /**
   * Replaces the log up to {@code index} with a snapshot of the state machine at that index. The
   * driver calls this after applying {@code index}; {@code data} is the state machine's snapshot.
   */
  public void compact(long index, byte[] data) {
    if (index > handedOut) {
      throw new IllegalArgumentException(
          "cannot snapshot at " + index + " before applying it (applied " + handedOut + ")");
    }
    if (index <= log.snapshot().index()) {
      return;
    }
    SnapshotSink sink = storage.beginSnapshot();
    sink.write(data, 0, data.length);
    compact(index, sink);
  }

  /**
   * Replaces the log up to {@code index} with the snapshot whose state machine bytes were written
   * to {@code sink}, a sink from this node's {@link Storage#beginSnapshot}. The driver calls this
   * after applying {@code index}. If the log is already compacted to {@code index} or past it, the
   * sink is aborted and nothing changes.
   */
  public void compact(long index, SnapshotSink sink) {
    if (index > handedOut) {
      sink.abort();
      throw new IllegalArgumentException(
          "cannot snapshot at " + index + " before applying it (applied " + handedOut + ")");
    }
    if (index <= log.snapshot().index()) {
      sink.abort();
      return;
    }
    Snapshot snapshot;
    try {
      snapshot = sink.finish(log.metaAt(index));
    } catch (RuntimeException e) {
      sink.abort();
      throw e;
    }
    log.compactTo(index);
    storage.saveSnapshot(snapshot, log.entries());
    latestSnapshot = snapshot;
  }

  /** Handles one message from another node. Messages addressed elsewhere are ignored. */
  public void step(Message m) {
    if (!m.to().equals(id) || m.from().equals(id)) {
      return;
    }
    if (m.term() > term) {
      if (m instanceof VoteRequest vr) {
        // A transfer election was started by the leader itself, so its lease is no reason to
        // refuse it.
        if (inLease() && !vr.transfer()) {
          return;
        }
        if (!vr.preVote()) {
          becomeFollower(m.term(), NONE);
        }
      } else if (!(m instanceof VoteResponse vr && vr.preVote() && vr.granted())) {
        // A granted pre-vote carries the term the pre-candidate would campaign in, so it is the
        // one higher-term message that does not move this node to that term.
        String leader =
            m instanceof AppendRequest || m instanceof SnapshotRequest || m instanceof TimeoutNow
                ? m.from()
                : NONE;
        becomeFollower(m.term(), leader);
      }
    } else if (m.term() < term) {
      // A stale leader or pre-candidate learns the newer term from the reply.
      if (m instanceof AppendRequest || m instanceof SnapshotRequest) {
        send(new AppendResponse(id, m.from(), term, false, 0, 0, 0, 0, 0, maxFeatureVersion));
      } else if (m instanceof VoteRequest vr && vr.preVote()) {
        send(new VoteResponse(id, m.from(), term, false, true));
      } else if (m instanceof ReadIndexRequest rq) {
        // The follower learns the newer term from the refusal and fails the reads at once.
        send(new ReadIndexResponse(id, rq.from(), term, rq.batch(), false, 0));
      }
      return;
    }
    switch (m) {
      case VoteRequest vr -> handleVoteRequest(vr);
      case VoteResponse vr -> handleVoteResponse(vr);
      case AppendRequest ar -> handleAppend(ar);
      case AppendResponse ar -> handleAppendResponse(ar);
      case SnapshotRequest sr -> handleSnapshot(sr);
      case SnapshotResponse sr -> handleSnapshotResponse(sr);
      case TimeoutNow tn -> handleTimeoutNow(tn);
      case ReadIndexRequest rq -> handleReadIndexRequest(rq);
      case ReadIndexResponse rs -> handleReadIndexResponse(rs);
    }
  }

  /**
   * Asks to serve a read. Once it is safe, {@link Ready#reads()} carries the context with the index
   * the state machine must have applied before answering; if it can no longer be confirmed, {@link
   * Ready#readsFailed()} carries the context instead.
   *
   * <p>A follower that knows its leader serves {@link ReadMode#LINEARIZABLE} reads too, by
   * forwarding them (thesis section 6.4): it asks the leader for a read index, the leader confirms
   * its leadership with a heartbeat round as for its own reads, and the follower serves the read
   * once it has applied that index. The reads that arrive before the next {@link #ready()} share
   * one request. Lease reads need the leader's own lease, so only the leader serves them.
   *
   * @throws NotLeaderException if this node is not the leader and cannot forward the read: it is
   *     not a follower, knows no leader, or the read asks for a lease
   */
  public void read(long context, ReadMode mode) {
    if (role != Role.LEADER) {
      if (role != Role.FOLLOWER || leaderId.isEmpty() || mode != ReadMode.LINEARIZABLE) {
        throw new NotLeaderException(leaderId);
      }
      readsToForward.add(context);
      return;
    }
    startOrQueue(new PendingRead(context, mode, 0, 0, NONE));
  }

  private void startOrQueue(PendingRead r) {
    // Until an entry of this term commits, the leader does not know the latest commit index.
    if (commitIndex < termStartIndex) {
      readsAwaitingTermCommit.add(r);
    } else {
      startRead(r);
    }
  }

  private void startRead(PendingRead r) {
    if (r.mode() == ReadMode.LEASE && clock() < leaseExpiry) {
      serve(r, commitIndex);
      return;
    }
    // Every read that arrives before the next heartbeat round shares it.
    readsAwaitingQuorum.add(
        new PendingRead(r.context(), r.mode(), commitIndex, seq + 1, r.origin()));
    readRoundPending = true;
  }

  /** Releases a confirmed read: to the driver, or to the follower that forwarded it. */
  private void serve(PendingRead r, long index) {
    if (r.origin().isEmpty()) {
      readsReady.add(new Ready.ReadState(r.context(), index));
    } else {
      send(new ReadIndexResponse(id, r.origin(), term, r.context(), true, index));
    }
  }

  /** A follower forwarded reads. Only a leader can confirm them; anyone else refuses at once. */
  private void handleReadIndexRequest(ReadIndexRequest rq) {
    if (role != Role.LEADER) {
      send(new ReadIndexResponse(id, rq.from(), term, rq.batch(), false, 0));
      return;
    }
    startOrQueue(new PendingRead(rq.batch(), ReadMode.LINEARIZABLE, 0, 0, rq.from()));
  }

  /** The leader answered a batch of forwarded reads. Answers this node no longer waits for drop. */
  private void handleReadIndexResponse(ReadIndexResponse rs) {
    Forwarded f = forwarded.get(rs.batch());
    if (f == null || !f.leader().equals(rs.from())) {
      return;
    }
    forwarded.remove(rs.batch());
    for (long context : f.contexts()) {
      if (rs.ok()) {
        readsReady.add(new Ready.ReadState(context, rs.index()));
      } else {
        readsFailed.add(context);
      }
    }
  }

  /** Sends the reads that arrived since the last {@link #ready()} to the leader as one batch. */
  private void forwardReads() {
    if (readsToForward.isEmpty()) {
      return;
    }
    long batch = ++forwardBatch;
    forwarded.put(batch, new Forwarded(leaderId, now, List.copyOf(readsToForward)));
    readsToForward.clear();
    send(new ReadIndexRequest(id, leaderId, term, batch));
  }

  /**
   * Fails forwarded batches the leader has not answered within an election timeout: the request or
   * the answer was lost, or the leader cannot reach a majority. Failing them lets the client retry
   * elsewhere instead of waiting on a leader that may never answer.
   */
  private void expireForwardedReads() {
    var it = forwarded.values().iterator();
    while (it.hasNext()) {
      Forwarded f = it.next();
      if (now - f.sentAt() < opts.electionTicks()) {
        return;
      }
      readsFailed.addAll(f.contexts());
      it.remove();
    }
  }

  /** Fails every read this follower forwarded or was about to, when its leader or term changes. */
  private void failForwardedReads() {
    readsFailed.addAll(readsToForward);
    readsToForward.clear();
    for (Forwarded f : forwarded.values()) {
      readsFailed.addAll(f.contexts());
    }
    forwarded.clear();
  }

  /** Releases reads and extends the lease once a majority has acknowledged a heartbeat round. */
  private void advanceReads() {
    List<Long> acked = new ArrayList<>();
    for (String v : config().voterIds()) {
      if (v.equals(id)) {
        acked.add(seq);
      } else {
        Progress pr = progress.get(v);
        acked.add(pr == null ? 0 : pr.ackedSeq);
      }
    }
    if (acked.isEmpty()) {
      return;
    }
    acked.sort((a, b) -> Long.compare(b, a));
    long quorumSeq = acked.get(config().quorum() - 1);
    while (!readsAwaitingQuorum.isEmpty() && readsAwaitingQuorum.peek().seq() <= quorumSeq) {
      PendingRead r = readsAwaitingQuorum.poll();
      serve(r, r.index());
    }
    Long sentAt = seqSentAt.get(quorumSeq);
    if (sentAt != null && !leaseRevoked) {
      leaseExpiry = Math.max(leaseExpiry, sentAt + opts.leaseTicks());
    }
    seqSentAt.headMap(quorumSeq).clear();
  }

  /** Collects what this node produced since the last call. */
  public Ready ready() {
    if (broadcastPending && role == Role.LEADER) {
      for (String peer : progress.keySet()) {
        sendAppend(peer, false);
      }
    }
    broadcastPending = false;
    if (readRoundPending && role == Role.LEADER) {
      broadcastHeartbeat();
      advanceReads();
    }
    readRoundPending = false;
    if (role == Role.FOLLOWER) {
      forwardReads();
    }
    List<Entry> committed = new ArrayList<>();
    for (long i = handedOut + 1; i <= commitIndex; i++) {
      committed.add(log.entry(i));
    }
    handedOut = commitIndex;
    Ready r =
        new Ready(
            outbox, Optional.ofNullable(toRestore), committed, readsReady, readsFailed, status());
    outbox.clear();
    readsReady.clear();
    readsFailed.clear();
    toRestore = null;
    return r;
  }

  /**
   * Tells the node that everything it has written to storage so far is durable. The driver calls
   * this right after {@link Storage#sync()}. A leader may then count its own log toward commits.
   */
  public void markDurable() {
    durableIndex = log.lastIndex();
    if (role == Role.LEADER) {
      maybeCommit();
    }
  }

  /** Whether {@link #ready()} would return anything. */
  public boolean hasReady() {
    boolean leaderWork = role == Role.LEADER && (broadcastPending || readRoundPending);
    return !outbox.isEmpty()
        || commitIndex > handedOut
        || !readsReady.isEmpty()
        || !readsFailed.isEmpty()
        || !readsToForward.isEmpty()
        || toRestore != null
        || leaderWork;
  }

  public Ready.Status status() {
    return new Ready.Status(
        id, role, term, leaderId, commitIndex, log.lastIndex(), log.snapshot().index());
  }

  /**
   * Starts an election. With {@code preVote} the node first asks whether it could win in term+1
   * without changing anyone's term (thesis section 9.6), so a node returning from a partition
   * cannot force the cluster into a new term.
   */
  private void campaign(boolean preVote) {
    campaign(preVote, false);
  }

  private void campaign(boolean preVote, boolean transfer) {
    if (preVote) {
      role = Role.PRE_CANDIDATE;
    } else {
      term++;
      dropInbound();
      votedFor = id;
      persistHardState();
      role = Role.CANDIDATE;
    }
    leaderId = NONE;
    failForwardedReads();
    votesGranted.clear();
    votesRejected.clear();
    votesGranted.add(id);
    resetElectionTimer();
    if (config().hasQuorum(votesGranted)) {
      if (preVote) {
        campaign(false);
      } else {
        becomeLeader();
      }
      return;
    }
    long voteTerm = preVote ? term + 1 : term;
    for (String peer : config().voterIds()) {
      if (!peer.equals(id)) {
        send(
            new VoteRequest(
                id, peer, voteTerm, log.lastIndex(), log.lastTerm(), preVote, transfer));
      }
    }
  }

  private void handleVoteRequest(VoteRequest vr) {
    boolean canVote =
        votedFor.equals(vr.from())
            || (votedFor.isEmpty() && leaderId.isEmpty())
            || (vr.preVote() && vr.term() > term);
    boolean grant = canVote && log.isUpToDate(vr.lastLogIndex(), vr.lastLogTerm());
    if (grant && !vr.preVote()) {
      votedFor = vr.from();
      persistHardState();
      electionElapsed = 0;
    }
    long replyTerm = grant && vr.preVote() ? vr.term() : term;
    send(new VoteResponse(id, vr.from(), replyTerm, grant, vr.preVote()));
  }

  /**
   * The leader asked this node to take over. Only a voter that still follows that leader acts on
   * it; anything else is a stale or misdirected message.
   */
  private void handleTimeoutNow(TimeoutNow tn) {
    if (role != Role.FOLLOWER || !tn.from().equals(leaderId) || !config().isVoter(id)) {
      return;
    }
    campaign(false, true);
  }

  private void handleVoteResponse(VoteResponse vr) {
    Role expected = vr.preVote() ? Role.PRE_CANDIDATE : Role.CANDIDATE;
    if (role != expected) {
      return;
    }
    (vr.granted() ? votesGranted : votesRejected).add(vr.from());
    if (config().hasQuorum(votesGranted)) {
      if (vr.preVote()) {
        campaign(false);
      } else {
        becomeLeader();
      }
    } else if (config().hasQuorum(votesRejected)) {
      becomeFollower(term, NONE);
    }
  }

  private void handleAppend(AppendRequest ar) {
    if (role != Role.FOLLOWER) {
      becomeFollower(term, ar.from());
    }
    leaderId = ar.from();
    electionElapsed = 0;
    long prev = ar.prevLogIndex();
    if (prev < log.snapshot().index()) {
      // Everything up to our commit index is committed and therefore matches the leader.
      send(
          new AppendResponse(
              id, ar.from(), term, true, commitIndex, 0, 0, 0, ar.seq(), maxFeatureVersion));
      return;
    }
    if (log.matches(prev, ar.prevLogTerm())) {
      List<Entry> written = log.appendFromLeader(ar.entries(), commitIndex);
      if (!written.isEmpty()) {
        storage.append(written);
      }
      long lastNew = prev + ar.entries().size();
      commitIndex = Math.max(commitIndex, Math.min(ar.leaderCommit(), lastNew));
      send(
          new AppendResponse(
              id, ar.from(), term, true, lastNew, 0, 0, 0, ar.seq(), maxFeatureVersion));
      return;
    }
    // Tell the leader where to retry: past our end, or the start of the conflicting term.
    long conflictIndex;
    long conflictTerm;
    if (prev > log.lastIndex()) {
      conflictIndex = log.lastIndex() + 1;
      conflictTerm = 0;
    } else {
      conflictTerm = log.termAt(prev);
      conflictIndex = log.firstIndexOfTermAt(prev);
    }
    send(
        new AppendResponse(
            id,
            ar.from(),
            term,
            false,
            0,
            prev,
            conflictIndex,
            conflictTerm,
            ar.seq(),
            maxFeatureVersion));
  }

  private void handleAppendResponse(AppendResponse ar) {
    Progress pr = progress.get(ar.from());
    if (role != Role.LEADER || pr == null) {
      return;
    }
    recentlyActive.add(ar.from());
    // The latest report wins, so a follower rolled back to an older release lowers it again.
    pr.features = ar.features();
    if (ar.seq() > pr.ackedSeq) {
      pr.ackedSeq = ar.seq();
      advanceReads();
    }
    if (ar.success()) {
      if (ar.matchIndex() > pr.match) {
        pr.match = ar.matchIndex();
        observer.matched(ar.from(), pr.match);
      }
      pr.paused = false;
      if (pr.state == Progress.State.PROBE) {
        pr.state = Progress.State.REPLICATE;
        pr.next = pr.match + 1;
      }
      pr.next = Math.max(pr.next, pr.match + 1);
      maybeCommit();
      maybePromote();
      if (role == Role.LEADER) {
        sendAppend(ar.from(), false);
        maybeSendTimeoutNow(ar.from());
      }
      return;
    }
    if (ar.rejectedIndex() <= pr.match || pr.state == Progress.State.SNAPSHOT) {
      return; // a reply to an older message, or a heartbeat while a snapshot is in flight
    }
    long next = ar.conflictIndex();
    if (ar.conflictTerm() > 0) {
      long last = log.lastIndexOfTerm(ar.conflictTerm());
      if (last != RaftLog.UNKNOWN) {
        next = last + 1;
      }
    }
    pr.next = Math.max(Math.min(next, ar.rejectedIndex()), pr.match + 1);
    pr.state = Progress.State.PROBE;
    pr.paused = false;
    sendAppend(ar.from(), false);
  }

  /**
   * Advances the commit index to the highest index stored on a majority, but only if that entry is
   * from the current term. Counting replicas of an older-term entry is unsafe (section 5.4.2,
   * Figure 8); such entries commit indirectly once a current-term entry after them does.
   */
  private void maybeCommit() {
    List<Long> matches = new ArrayList<>();
    for (String v : config().voterIds()) {
      if (v.equals(id)) {
        matches.add(Math.min(durableIndex, log.lastIndex()));
      } else {
        Progress pr = progress.get(v);
        matches.add(pr == null ? 0 : pr.match);
      }
    }
    if (matches.isEmpty()) {
      return;
    }
    matches.sort((a, b) -> Long.compare(b, a));
    long candidate = matches.get(config().quorum() - 1);
    if (candidate > commitIndex && log.termAt(candidate) == term) {
      commitIndex = candidate;
      onCommitAdvanced();
    }
  }

  private void onCommitAdvanced() {
    observer.committed(commitIndex);
    if (commitIndex >= termStartIndex && !readsAwaitingTermCommit.isEmpty()) {
      List<PendingRead> waiting = List.copyOf(readsAwaitingTermCommit);
      readsAwaitingTermCommit.clear();
      waiting.forEach(this::startRead);
    }
    if (log.latestConfigIndex() <= commitIndex) {
      // The latest configuration is committed: stop replicating to servers it removed, and if
      // it removed this leader, step down (thesis section 4.2.2).
      progress
          .entrySet()
          .removeIf(
              e -> {
                if (config().contains(e.getKey())) {
                  return false;
                }
                endTransfer(e.getValue());
                return true;
              });
      if (!transferee.isEmpty() && !config().isVoter(transferee)) {
        abortTransfer();
      }
      if (!config().contains(id)) {
        becomeFollower(term, NONE);
        return;
      }
    }
    maybePromote();
  }

  private void appendLocal(Entry e) {
    log.append(e);
    storage.append(List.of(e));
    broadcastPending = true;
    if (e.type() == EntryType.CONFIG) {
      for (String peer : config().ids()) {
        if (!peer.equals(id)) {
          progress.putIfAbsent(peer, new Progress(log.lastIndex() + 1));
        }
      }
    }
    maybeCommit();
  }

  /**
   * Adds a server as a learner. It receives the log but does not vote; once it has caught up to the
   * commit index, the leader promotes it to a voter in a second, separate change.
   *
   * @return the index of the configuration entry
   * @throws NotLeaderException if this node is not the leader
   * @throws ConfigChangeException if a change is already in progress or the server is a member
   */
  public long addServer(Member m) {
    checkCanChangeConfig();
    if (config().contains(m.id())) {
      throw new ConfigChangeException(m.id() + " is already a member");
    }
    return appendConfig(config().withLearner(m));
  }

  /**
   * Removes a voter or learner.
   *
   * @return the index of the configuration entry
   * @throws NotLeaderException if this node is not the leader
   * @throws ConfigChangeException if a change is in progress, the server is not a member, or it is
   *     the last voter
   */
  public long removeServer(String serverId) {
    checkCanChangeConfig();
    if (!config().contains(serverId)) {
      throw new ConfigChangeException(serverId + " is not a member");
    }
    if (config().voterIds().equals(List.of(serverId))) {
      throw new ConfigChangeException("cannot remove the last voter");
    }
    return appendConfig(config().without(serverId));
  }

  /**
   * Single-server changes are safe one at a time (thesis section 4.1), and only after the leader
   * has committed an entry of its own term. Without that second rule a change from a previous
   * leader that never committed can combine with this one into two disjoint majorities (the bug
   * Ongaro described on raft-dev in 2015).
   */
  private boolean canChangeConfig() {
    return role == Role.LEADER
        && transferee.isEmpty()
        && commitIndex >= termStartIndex
        && log.latestConfigIndex() <= commitIndex;
  }

  private void checkCanChangeConfig() {
    if (role != Role.LEADER) {
      throw new NotLeaderException(leaderId);
    }
    if (!transferee.isEmpty()) {
      throw new ConfigChangeException("a leadership transfer is in progress");
    }
    if (!canChangeConfig()) {
      throw new ConfigChangeException("another membership change is still in progress");
    }
  }

  private long appendConfig(Configuration next) {
    Entry e = new Entry(log.lastIndex() + 1, term, EntryType.CONFIG, next.encode());
    appendLocal(e);
    return e.index();
  }

  /** Promotes the first learner that has caught up, if a change may start now. */
  private void maybePromote() {
    if (!canChangeConfig()) {
      return;
    }
    for (Member m : config().members()) {
      Progress pr = progress.get(m.id());
      if (!m.voter() && pr != null && pr.match >= commitIndex) {
        appendConfig(config().withPromoted(m.id()));
        return;
      }
    }
  }

  /**
   * Sends the next batch to one follower. Heartbeats go out even with nothing to send, and double
   * as probes when the follower's position is unknown.
   */
  private void sendAppend(String peer, boolean heartbeat) {
    Progress pr = progress.get(peer);
    if (pr == null) {
      return; // removed from the configuration
    }
    if (pr.state == Progress.State.SNAPSHOT) {
      if (heartbeat) {
        long at = log.snapshot().index();
        send(new AppendRequest(id, peer, term, at, log.termAt(at), List.of(), commitIndex, seq));
      }
      return;
    }
    long prev = pr.next - 1;
    long prevTerm = log.termAt(prev);
    if (prevTerm == RaftLog.UNKNOWN) {
      sendSnapshot(peer);
      return;
    }
    List<Entry> entries = List.of();
    boolean windowFull =
        pr.state == Progress.State.REPLICATE && pr.next - pr.match - 1 >= opts.maxInflightEntries();
    boolean probing = pr.state == Progress.State.PROBE && pr.paused;
    if (pr.next <= log.lastIndex() && !windowFull && !probing) {
      entries = log.slice(pr.next, opts.maxAppendEntries(), opts.maxAppendBytes());
    }
    if (entries.isEmpty() && !heartbeat) {
      return;
    }
    if (!entries.isEmpty()) {
      if (pr.state == Progress.State.REPLICATE) {
        pr.next = entries.get(entries.size() - 1).index() + 1;
      } else {
        pr.paused = true;
      }
    }
    send(new AppendRequest(id, peer, term, prev, prevTerm, entries, commitIndex, seq));
  }

  /** Starts sending the latest snapshot to a follower that needs compacted entries. */
  private void sendSnapshot(String peer) {
    Progress pr = progress.get(peer);
    pr.state = Progress.State.SNAPSHOT;
    latestSnapshot.data().retain();
    endTransfer(pr);
    pr.snapshot = latestSnapshot;
    pr.snapshotAcked = 0;
    pr.snapshotSent = 0;
    pr.snapshotDoneSent = false;
    pr.snapshotRewound = -1;
    pr.snapshotElapsed = 0;
    sendSnapshotChunks(peer);
  }

  /**
   * Sends chunks from {@code pr.snapshotSent} on while fewer than {@link
   * RaftOptions#maxInflightSnapshotChunks()} chunks' worth of bytes are unacknowledged.
   */
  private void sendSnapshotChunks(String peer) {
    Progress pr = progress.get(peer);
    SnapshotData data = pr.snapshot.data();
    long size = data.size();
    long window = (long) opts.snapshotChunkBytes() * opts.maxInflightSnapshotChunks();
    while (!pr.snapshotDoneSent && pr.snapshotSent - pr.snapshotAcked < window) {
      long from = pr.snapshotSent;
      long to = Math.min(size, from + opts.snapshotChunkBytes());
      boolean done = to == size;
      byte[] chunk = data.read(from, (int) (to - from));
      send(SnapshotRequest.of(id, peer, term, pr.snapshot.meta(), from, chunk, done, seq));
      pr.snapshotSent = to;
      pr.snapshotDoneSent = done;
    }
  }

  /**
   * One InstallSnapshot chunk (section 7). Chunks are kept only in order, so the bytes held are
   * always a prefix of the snapshot. A chunk past that prefix, which means an earlier one was lost,
   * and a chunk that fails its checksum are rejected with the offset to resend from. A chunk the
   * follower already holds is acknowledged again, which lets a leader that started over skip ahead.
   * The last chunk installs the snapshot.
   */
  private void handleSnapshot(SnapshotRequest sr) {
    if (role != Role.FOLLOWER) {
      becomeFollower(term, sr.from());
    }
    leaderId = sr.from();
    electionElapsed = 0;
    SnapshotMeta meta = sr.meta();
    if (meta.index() <= commitIndex) {
      // Already covered: a duplicate of an installed snapshot, or one this node no longer needs.
      if (inbound != null && inbound.meta.index() <= commitIndex) {
        dropInbound();
      }
      send(SnapshotResponse.installed(id, sr.from(), term, meta.index(), commitIndex, sr.seq()));
      return;
    }
    if (inbound == null || !inbound.carries(sr)) {
      if (sr.offset() != 0) {
        // The start of this snapshot never arrived, or this node restarted and lost it.
        send(snapshotReply(sr, SnapshotResult.REJECTED, 0));
        return;
      }
      dropInbound();
      inbound = new Inbound(sr.from(), sr.term(), meta, storage.beginSnapshot());
    }
    if (sr.offset() > inbound.size() || !sr.intact()) {
      send(snapshotReply(sr, SnapshotResult.REJECTED, inbound.size()));
      return;
    }
    inbound.append(sr);
    if (!sr.done() || sr.end() != inbound.size()) {
      send(snapshotReply(sr, SnapshotResult.ACCEPTED, inbound.size()));
      return;
    }
    Snapshot snapshot;
    try {
      snapshot = inbound.sink.finish(meta);
    } finally {
      dropInbound();
    }
    log.installSnapshot(meta);
    storage.saveSnapshot(snapshot, log.entries());
    latestSnapshot = snapshot;
    toRestore = snapshot;
    commitIndex = meta.index();
    handedOut = meta.index();
    send(SnapshotResponse.installed(id, sr.from(), term, meta.index(), meta.index(), sr.seq()));
  }

  private SnapshotResponse snapshotReply(SnapshotRequest sr, SnapshotResult result, long next) {
    return new SnapshotResponse(id, sr.from(), term, result, sr.meta().index(), next, 0, sr.seq());
  }

  private void handleSnapshotResponse(SnapshotResponse sr) {
    Progress pr = progress.get(sr.from());
    if (role != Role.LEADER || pr == null) {
      return;
    }
    recentlyActive.add(sr.from());
    if (sr.seq() > pr.ackedSeq) {
      pr.ackedSeq = sr.seq();
      advanceReads();
    }
    if (sr.result() != SnapshotResult.INSTALLED) {
      if (pr.state == Progress.State.SNAPSHOT && sr.snapshotIndex() == pr.snapshot.meta().index()) {
        continueSnapshot(sr.from(), pr, sr);
      }
      return;
    }
    if (sr.matchIndex() > pr.match) {
      pr.match = sr.matchIndex();
      observer.matched(sr.from(), pr.match);
    }
    pr.next = pr.match + 1;
    pr.state = Progress.State.PROBE;
    endTransfer(pr);
    pr.paused = false;
    maybeCommit();
    maybePromote();
    if (role == Role.LEADER) {
      sendAppend(sr.from(), false);
      maybeSendTimeoutNow(sr.from());
    }
  }

  /**
   * Moves a transfer on after the follower accepted or rejected a chunk. An acceptance only ever
   * moves the confirmed offset forward, so a late or duplicated one changes nothing. A rejection
   * goes back to the offset the follower names, but only once for each offset until the follower
   * confirms progress: when one chunk is lost, every chunk in the window after it is rejected with
   * the same offset, and going back for each would resend the window once per rejection.
   */
  private void continueSnapshot(String peer, Progress pr, SnapshotResponse sr) {
    long size = pr.snapshot.data().size();
    long next = Math.min(sr.nextOffset(), size);
    if (sr.result() == SnapshotResult.ACCEPTED) {
      if (next <= pr.snapshotAcked) {
        return;
      }
      pr.snapshotAcked = next;
      pr.snapshotRewound = -1;
      if (pr.snapshotSent < next) {
        pr.snapshotSent = next;
        pr.snapshotDoneSent = false;
      }
    } else {
      if (next == pr.snapshotRewound) {
        return;
      }
      pr.snapshotAcked = next;
      pr.snapshotSent = next;
      pr.snapshotDoneSent = false;
      pr.snapshotRewound = next;
    }
    pr.snapshotElapsed = 0;
    sendSnapshotChunks(peer);
  }

  /** Sends TimeoutNow once the transfer target's log has caught up with this leader's. */
  private void maybeSendTimeoutNow(String peer) {
    Progress pr = progress.get(peer);
    if (peer.equals(transferee) && pr != null && pr.match == log.lastIndex()) {
      sendTimeoutNow(peer);
    }
  }

  private void sendTimeoutNow(String peer) {
    leaseRevoked = true;
    leaseExpiry = 0;
    if (!timeoutNowSent) {
      // The target's election gets a full election timeout of its own. Counting it from the start
      // of the transfer let a slow catch-up use the budget up, so the leader gave up and appended
      // new entries while the target campaigned, and the target then lost its election for want
      // of an up-to-date log: a term with no leader instead of a handover (#82).
      timeoutNowSent = true;
      transferElapsed = 0;
    }
    send(new TimeoutNow(id, peer, term));
  }

  /**
   * Drops the follower's partial inbound snapshot, if any, and frees the bytes received so far. The
   * sink is aborted even after it was finished; aborting a finished sink changes nothing.
   */
  private void dropInbound() {
    if (inbound != null) {
      inbound.sink.abort();
      inbound = null;
    }
  }

  /** Ends the leader's snapshot transfer to one follower and drops its hold on the snapshot. */
  private static void endTransfer(Progress pr) {
    if (pr.snapshot != null) {
      pr.snapshot.data().release();
      pr.snapshot = null;
    }
  }

  /** Forgets every follower's progress, ending the snapshot transfers still running. */
  private void clearProgress() {
    progress.values().forEach(RaftNode::endTransfer);
    progress.clear();
  }

  private void becomeFollower(long newTerm, String leader) {
    if (newTerm > term || !leader.equals(leaderId)) {
      // The batches went to a leader of an earlier term or to a different node; their answers, if
      // any come, are dropped.
      failForwardedReads();
    }
    if (newTerm > term) {
      term = newTerm;
      dropInbound();
      votedFor = NONE;
      persistHardState();
    }
    role = Role.FOLLOWER;
    leaderId = leader;
    clearProgress();
    broadcastPending = false;
    abortTransfer();
    clearReads();
    resetElectionTimer();
  }

  private void becomeLeader() {
    role = Role.LEADER;
    leaderId = id;
    heartbeatElapsed = 0;
    checkQuorumElapsed = 0;
    recentlyActive.clear();
    clearProgress();
    abortTransfer();
    leaseRevoked = false;
    for (String peer : config().ids()) {
      if (!peer.equals(id)) {
        progress.put(peer, new Progress(log.lastIndex() + 1));
      }
    }
    clearReads();
    // A no-op in the new term lets entries from earlier terms commit (section 5.4.2) and tells
    // the leader which of its entries are committed.
    termStartIndex = log.lastIndex() + 1;
    appendLocal(new Entry(termStartIndex, term, EntryType.NOOP, new byte[0]));
    broadcastHeartbeat();
  }

  /**
   * Fails the reads this node was confirming as leader: its own go to {@link Ready#readsFailed()},
   * and each forwarding follower is told at once rather than left to time out.
   */
  private void clearReads() {
    List<PendingRead> dropped = new ArrayList<>(readsAwaitingTermCommit);
    dropped.addAll(readsAwaitingQuorum);
    readsAwaitingTermCommit.clear();
    readsAwaitingQuorum.clear();
    for (PendingRead r : dropped) {
      if (r.origin().isEmpty()) {
        readsFailed.add(r.context());
      } else {
        send(new ReadIndexResponse(id, r.origin(), term, r.context(), false, 0));
      }
    }
    readRoundPending = false;
    leaseExpiry = 0;
    seqSentAt.clear();
  }

  private void broadcastHeartbeat() {
    seq++;
    seqSentAt.put(seq, clock());
    for (String peer : progress.keySet()) {
      sendAppend(peer, true);
    }
  }

  private void resetElectionTimer() {
    electionElapsed = 0;
    randomizedElectionTicks = opts.electionTicks() + random.nextInt(opts.electionTicks());
  }

  private void persistHardState() {
    storage.saveHardState(new HardState(term, votedFor));
  }

  private void send(Message m) {
    outbox.add(m);
  }
}
