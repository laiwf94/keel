package io.github.laiwf94.keel.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;
import org.junit.jupiter.api.Test;

class ReadTest {
  static List<String> followers(TestCluster c, RaftNode leader) {
    return c.nodes.keySet().stream().filter(k -> !k.equals(leader.id())).toList();
  }

  @Test
  void readIndexWaitsForAQuorumHeartbeatRound() {
    TestCluster c = new TestCluster(3, 41);
    RaftNode leader = c.awaitLeader();
    leader.propose(ReplicationTest.cmd("x"));
    c.flush();
    long commit = leader.commitIndex();
    leader.read(7, ReadMode.LINEARIZABLE);
    assertTrue(c.reads.get(leader.id()).isEmpty());
    c.flush();
    assertEquals(List.of(new Ready.ReadState(7, commit)), c.reads.get(leader.id()));
  }

  @Test
  void isolatedLeaderNeverAnswersAReadIndexRead() {
    TestCluster c = new TestCluster(3, 42);
    RaftNode leader = c.awaitLeader();
    c.isolated.add(leader.id());
    leader.read(1, ReadMode.LINEARIZABLE);
    c.ticks(5 * c.opts.electionTicks());
    assertTrue(c.reads.get(leader.id()).isEmpty());
    assertNotEquals(RaftNode.Role.LEADER, leader.role());
  }

  @Test
  void leaseReadIsServedLocallyUntilTheLeaseRunsOut() {
    TestCluster c = new TestCluster(3, 43);
    RaftNode leader = c.awaitLeader();
    c.ticks(c.opts.heartbeatTicks() * 2);
    leader.read(1, ReadMode.LEASE);
    // Served without a heartbeat round: it is in the very next Ready.
    assertEquals(1, leader.ready().reads().size());
    c.isolated.add(leader.id());
    c.ticks(c.opts.leaseTicks() + 1);
    leader.read(2, ReadMode.LEASE);
    c.ticks(5 * c.opts.electionTicks());
    assertTrue(c.reads.get(leader.id()).isEmpty(), "expired lease must fall back to ReadIndex");
  }

  @Test
  void readsWaitUntilTheLeaderCommitsAnEntryOfItsTerm() {
    Configuration three = new TestCluster(3, 0).config;
    RaftNode n = new RaftNode("n1", three, RaftOptions.DEFAULTS, new MemStorage(), new Random(1));
    while (n.role() != RaftNode.Role.PRE_CANDIDATE) {
      n.tick();
    }
    n.step(new Message.VoteResponse("n2", "n1", 1, true, true));
    n.step(new Message.VoteResponse("n2", "n1", 1, true, false));
    assertEquals(RaftNode.Role.LEADER, n.role());
    n.ready();
    n.markDurable();
    n.read(9, ReadMode.LINEARIZABLE);
    n.read(10, ReadMode.LEASE);
    // A read n3 forwards waits for the same commit.
    n.step(new Message.ReadIndexRequest("n3", "n1", 1, 5));
    Ready early = n.ready();
    assertTrue(early.reads().isEmpty());
    assertTrue(early.messages().stream().noneMatch(m -> m instanceof Message.ReadIndexResponse));
    // n2 stores the no-op and acknowledges the first heartbeat round. The no-op commits, the
    // acknowledged round gives the leader a lease, so the lease read is served at once and the
    // ReadIndex read starts a new round.
    n.step(new Message.AppendResponse("n2", "n1", 1, true, 1, 0, 0, 0, 1));
    Ready r = n.ready();
    assertEquals(List.of(new Ready.ReadState(10, 1)), r.reads());
    long round =
        r.messages().stream()
            .filter(m -> m instanceof Message.AppendRequest)
            .mapToLong(m -> ((Message.AppendRequest) m).seq())
            .max()
            .orElseThrow();
    n.step(new Message.AppendResponse("n2", "n1", 1, true, 1, 0, 0, 0, round));
    Ready confirmed = n.ready();
    assertEquals(List.of(new Ready.ReadState(9, 1)), confirmed.reads());
    assertTrue(
        confirmed.messages().contains(new Message.ReadIndexResponse("n1", "n3", 1, 5, true, 1)));
  }

  @Test
  void singleNodeReadsImmediately() {
    TestCluster c = new TestCluster(1, 45);
    RaftNode n = c.awaitLeader();
    n.read(3, ReadMode.LINEARIZABLE);
    assertEquals(List.of(new Ready.ReadState(3, n.commitIndex())), n.ready().reads());
  }

  @Test
  void followersForwardOnlyLinearizableReadsAndOnlyToAKnownLeader() {
    TestCluster c = new TestCluster(3, 46);
    RaftNode leader = c.awaitLeader();
    RaftNode f = c.node(followers(c, leader).get(0));
    assertThrows(NotLeaderException.class, () -> f.read(1, ReadMode.LEASE));
    RaftNode lonely =
        new RaftNode("n1", c.config, RaftOptions.DEFAULTS, new MemStorage(), new Random(1));
    NotLeaderException e =
        assertThrows(NotLeaderException.class, () -> lonely.read(1, ReadMode.LINEARIZABLE));
    assertTrue(e.leaderHint().isEmpty());
  }

  @Test
  void aFollowerReadIsConfirmedByTheLeaderInOneRequest() {
    TestCluster c = new TestCluster(3, 44);
    RaftNode leader = c.awaitLeader();
    leader.propose(ReplicationTest.cmd("x"));
    c.flush();
    long commit = leader.commitIndex();
    String fid = followers(c, leader).get(0);
    RaftNode f = c.node(fid);
    List<Message> requests = new ArrayList<>();
    c.dropIf =
        m -> {
          if (m instanceof Message.ReadIndexRequest) {
            requests.add(m);
          }
          return false;
        };
    f.read(1, ReadMode.LINEARIZABLE);
    f.read(2, ReadMode.LINEARIZABLE);
    assertTrue(f.hasReady());
    assertTrue(c.reads.get(fid).isEmpty());
    c.flush();
    assertEquals(
        List.of(new Ready.ReadState(1, commit), new Ready.ReadState(2, commit)), c.reads.get(fid));
    assertEquals(1, requests.size(), "reads that arrive together share one request");
    assertTrue(c.reads.get(leader.id()).isEmpty(), "forwarded reads are not the leader's own");
    assertTrue(c.readsFailed.get(fid).isEmpty());
  }

  /**
   * The index comes from the leader, so a follower that is behind gets an index past its own commit
   * index and must apply up to it before answering.
   */
  @Test
  void aFollowerThatIsBehindGetsTheLeadersCommitIndex() {
    TestCluster c = new TestCluster(3, 49);
    RaftNode leader = c.awaitLeader();
    String fid = followers(c, leader).get(0);
    c.dropIf =
        m ->
            m instanceof Message.AppendRequest ar && ar.to().equals(fid) && !ar.entries().isEmpty();
    leader.propose(ReplicationTest.cmd("x"));
    c.flush();
    long commit = leader.commitIndex();
    RaftNode f = c.node(fid);
    assertTrue(f.commitIndex() < commit);
    f.read(1, ReadMode.LINEARIZABLE);
    c.flush();
    assertEquals(List.of(new Ready.ReadState(1, commit)), c.reads.get(fid));
  }

  @Test
  void aPartitionedFollowerFailsItsReadsWithinAnElectionTimeout() {
    TestCluster c = new TestCluster(3, 50);
    RaftNode leader = c.awaitLeader();
    String fid = followers(c, leader).get(0);
    RaftNode f = c.node(fid);
    c.isolated.add(fid);
    f.read(1, ReadMode.LINEARIZABLE);
    c.flush();
    assertTrue(c.readsFailed.get(fid).isEmpty());
    for (int i = 0; i < c.opts.electionTicks() && c.readsFailed.get(fid).isEmpty(); i++) {
      c.tick();
    }
    assertEquals(List.of(1L), c.readsFailed.get(fid));
    assertTrue(c.reads.get(fid).isEmpty());
  }

  /** A lost answer fails the batch after an election timeout even while the leader is healthy. */
  @Test
  void aLostAnswerFailsTheReadsAfterAnElectionTimeout() {
    TestCluster c = new TestCluster(3, 54);
    RaftNode leader = c.awaitLeader();
    String fid = followers(c, leader).get(0);
    RaftNode f = c.node(fid);
    c.dropIf = m -> m instanceof Message.ReadIndexResponse;
    f.read(1, ReadMode.LINEARIZABLE);
    c.flush();
    c.ticks(c.opts.electionTicks() - 1);
    assertTrue(c.readsFailed.get(fid).isEmpty());
    c.tick();
    assertEquals(List.of(1L), c.readsFailed.get(fid));
    assertEquals(RaftNode.Role.FOLLOWER, f.role());
    assertEquals(leader.id(), f.leader().orElseThrow());
    c.dropIf = m -> false;
    f.read(2, ReadMode.LINEARIZABLE);
    c.flush();
    assertEquals(List.of(new Ready.ReadState(2, leader.commitIndex())), c.reads.get(fid));
  }

  /**
   * Five nodes split so that the old leader keeps one follower. That follower's read is forwarded
   * to the old leader, which cannot confirm it with a majority while the other side elects a new
   * leader and commits a write. The read is never served; it fails, and once the partition heals
   * the follower reads the new write through the new leader.
   */
  @Test
  void aFollowerCutOffWithTheOldLeaderNeverServesAStaleRead() {
    TestCluster c = new TestCluster(5, 51);
    RaftNode old = c.awaitLeader();
    String fid = followers(c, old).get(0);
    RaftNode f = c.node(fid);
    Set<String> minority = Set.of(old.id(), fid);
    List<Message> refusals = new ArrayList<>();
    c.dropIf =
        m -> {
          if (m instanceof Message.ReadIndexResponse rs && !rs.ok()) {
            refusals.add(m);
          }
          return minority.contains(m.from()) != minority.contains(m.to());
        };
    f.read(1, ReadMode.LINEARIZABLE);
    RaftNode next = null;
    for (int i = 0; i < 500 && next == null; i++) {
      c.tick();
      next =
          c.nodes.values().stream()
              .filter(n -> !minority.contains(n.id()) && n.role() == RaftNode.Role.LEADER)
              .findFirst()
              .orElse(null);
    }
    assertTrue(next != null, "the majority did not elect a leader");
    next.propose(ReplicationTest.cmd("new"));
    c.flush();
    long written = next.commitIndex();
    assertTrue(written > old.commitIndex());
    assertTrue(c.reads.get(fid).isEmpty(), "served a read the old leader could not confirm");
    assertEquals(List.of(1L), c.readsFailed.get(fid));
    c.ticks(c.opts.electionTicks());
    assertNotEquals(RaftNode.Role.LEADER, old.role());
    // The old leader stepped down for want of a majority and refused the read it held.
    assertEquals(1, refusals.size());
    assertEquals(old.id(), refusals.get(0).from());
    assertTrue(c.reads.get(fid).isEmpty());
    c.dropIf = m -> false;
    RaftNode leader = next;
    for (int i = 0; i < 500 && !f.leader().equals(java.util.Optional.of(leader.id())); i++) {
      c.tick();
    }
    f.read(2, ReadMode.LINEARIZABLE);
    c.flush();
    assertEquals(1, c.reads.get(fid).size());
    Ready.ReadState served = c.reads.get(fid).get(0);
    assertEquals(2, served.context());
    assertTrue(served.index() >= written);
  }

  /** A follower that starts an election fails its forwarded reads and ignores late answers. */
  @Test
  void forwardedReadsFailWhenTheFollowerCampaigns() {
    TestCluster c = new TestCluster(3, 55);
    RaftNode leader = c.awaitLeader();
    String fid = followers(c, leader).get(0);
    RaftNode f = c.node(fid);
    f.read(1, ReadMode.LINEARIZABLE);
    Message.ReadIndexRequest rq =
        (Message.ReadIndexRequest)
            f.ready().messages().stream()
                .filter(m -> m instanceof Message.ReadIndexRequest)
                .findFirst()
                .orElseThrow();
    assertEquals(leader.id(), rq.to());
    f.step(new Message.TimeoutNow(leader.id(), fid, leader.term()));
    assertEquals(RaftNode.Role.CANDIDATE, f.role());
    Ready r = f.ready();
    assertEquals(List.of(1L), r.readsFailed());
    f.step(new Message.ReadIndexResponse(leader.id(), fid, f.term(), rq.batch(), true, 3));
    Ready late = f.ready();
    assertTrue(late.reads().isEmpty());
    assertTrue(late.readsFailed().isEmpty());
  }

  @Test
  void onlyTheLeaderOfTheSameTermConfirmsForwardedReads() {
    TestCluster c = new TestCluster(3, 52);
    RaftNode leader = c.awaitLeader();
    List<String> fs = followers(c, leader);
    leader.step(new Message.ReadIndexRequest(fs.get(0), leader.id(), leader.term() - 1, 4));
    assertTrue(
        leader
            .ready()
            .messages()
            .contains(
                new Message.ReadIndexResponse(leader.id(), fs.get(0), leader.term(), 4, false, 0)));
    RaftNode other = c.node(fs.get(1));
    other.step(new Message.ReadIndexRequest(fs.get(0), other.id(), other.term(), 7));
    assertTrue(
        other
            .ready()
            .messages()
            .contains(
                new Message.ReadIndexResponse(other.id(), fs.get(0), other.term(), 7, false, 0)));
    // A refusal, or an answer from a node the batch did not go to, fails or is ignored.
    RaftNode f = c.node(fs.get(0));
    f.read(1, ReadMode.LINEARIZABLE);
    f.read(2, ReadMode.LINEARIZABLE);
    long batch =
        f.ready().messages().stream()
            .filter(m -> m instanceof Message.ReadIndexRequest)
            .mapToLong(m -> ((Message.ReadIndexRequest) m).batch())
            .findFirst()
            .orElseThrow();
    f.step(new Message.ReadIndexResponse(other.id(), f.id(), f.term(), batch, true, 1));
    assertTrue(f.ready().reads().isEmpty());
    f.step(new Message.ReadIndexResponse(leader.id(), f.id(), f.term(), batch, false, 0));
    assertEquals(List.of(1L, 2L), f.ready().readsFailed());
  }

  @Test
  void steppingDownDropsUnconfirmedReads() {
    TestCluster c = new TestCluster(3, 47);
    RaftNode leader = c.awaitLeader();
    c.isolated.add(leader.id());
    leader.read(1, ReadMode.LINEARIZABLE);
    leader.step(
        new Message.AppendResponse("n9", leader.id(), leader.term() + 1, false, 0, 0, 0, 0, 0));
    c.isolated.clear();
    c.ticks(50);
    assertTrue(c.reads.get(leader.id()).stream().noneMatch(r -> r.context() == 1));
    assertEquals(List.of(1L), c.readsFailed.get(leader.id()));
  }

  /**
   * The lease is only as good as its clock assumption. If the followers' clocks run several times
   * faster than the leader's, they elect a new leader that commits a write while the old leader
   * still trusts its lease and answers from stale state. ReadIndex has no such dependency.
   */
  @Test
  void leaseReadsBreakWhenClocksDriftBeyondTheBound() {
    TestCluster c = new TestCluster(3, 48);
    RaftNode old = c.awaitLeader();
    c.ticks(c.opts.heartbeatTicks() * 2);
    long staleCommit = old.commitIndex();
    List<String> fs = followers(c, old);
    c.isolated.add(old.id());
    RaftNode next = null;
    for (int i = 0; i < 200 && next == null; i++) {
      c.tickOnly(fs);
      next =
          fs.stream()
              .map(c::node)
              .filter(n -> n.role() == RaftNode.Role.LEADER)
              .findFirst()
              .orElse(null);
    }
    assertTrue(next != null, "followers did not elect a new leader");
    next.propose(ReplicationTest.cmd("new"));
    c.tickOnly(fs);
    assertTrue(next.commitIndex() > staleCommit);
    // The old leader has seen no time pass, so its lease still holds.
    old.read(5, ReadMode.LEASE);
    Ready.ReadState stale = old.ready().reads().get(0);
    assertEquals(staleCommit, stale.index());
    assertTrue(stale.index() < next.commitIndex());
    // The same read through ReadIndex is never confirmed.
    old.read(6, ReadMode.LINEARIZABLE);
    c.flush();
    assertTrue(c.reads.get(old.id()).stream().noneMatch(r -> r.context() == 6));
  }

  /**
   * The same deposed leader as above, but with a clock that was paused rather than slow: once the
   * driver tells it how much real time has passed, its lease has run out and the read needs a
   * heartbeat round.
   */
  @Test
  void aLeaderToldOfAPauseNoLongerTrustsItsLease() {
    TestCluster c = new TestCluster(3, 48);
    RaftNode old = c.awaitLeader();
    c.ticks(c.opts.heartbeatTicks() * 2);
    List<String> fs = followers(c, old);
    c.isolated.add(old.id());
    int paused = 0;
    while (fs.stream().map(c::node).noneMatch(n -> n.role() == RaftNode.Role.LEADER)) {
      c.tickOnly(fs);
      paused++;
      assertTrue(paused < 200, "followers did not elect a new leader");
    }
    // A clock reading behind the ticks the node has seen changes nothing.
    old.observeClock(0);
    old.read(4, ReadMode.LEASE);
    assertEquals(1, old.ready().reads().size(), "the lease holds until real time moves on");
    old.observeClock(1_000_000);
    old.read(5, ReadMode.LEASE);
    assertTrue(old.ready().reads().isEmpty(), "served from a lease that ran out during the pause");
    // The clock never runs backwards.
    old.observeClock(0);
    old.read(6, ReadMode.LEASE);
    assertTrue(old.ready().reads().isEmpty());
  }
}
