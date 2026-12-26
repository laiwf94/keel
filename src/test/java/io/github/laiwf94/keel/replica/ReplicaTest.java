package io.github.laiwf94.keel.replica;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.raft.Configuration;
import io.github.laiwf94.keel.raft.MemStorage;
import io.github.laiwf94.keel.raft.Member;
import io.github.laiwf94.keel.raft.Message;
import io.github.laiwf94.keel.raft.RaftNode;
import io.github.laiwf94.keel.raft.RaftOptions;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import org.junit.jupiter.api.Test;

class ReplicaTest {
  static final class Echo implements StateMachine {
    final List<String> seen = new ArrayList<>();

    @Override
    public byte[] apply(long index, byte[] command) {
      seen.add(new String(command, StandardCharsets.UTF_8));
      return command;
    }

    @Override
    public void snapshot(OutputStream out) {}

    @Override
    public void restore(InputStream in) throws IOException {
      if (in.read() >= 0) {
        throw new IOException("Echo snapshots are empty");
      }
      seen.clear();
    }
  }

  static Configuration config(int n) {
    List<Member> ms = new ArrayList<>();
    for (int i = 1; i <= n; i++) {
      ms.add(new Member("n" + i, "h:1", "h:2", true));
    }
    return new Configuration(ms);
  }

  static Replica single(Echo sm, List<Message> sent) {
    Replica r =
        new Replica(
            "n1",
            config(1),
            RaftOptions.DEFAULTS,
            new MemStorage(),
            sm,
            new Random(1),
            sent::add,
            1_000);
    while (r.node().role() != RaftNode.Role.LEADER) {
      r.tick();
      r.process();
    }
    return r;
  }

  @Test
  void appliedWritesReturnTheMachineResult() {
    Echo sm = new Echo();
    Replica r = single(sm, new ArrayList<>());
    List<Outcome> out = new ArrayList<>();
    r.propose("a".getBytes(StandardCharsets.UTF_8), out::add);
    r.process();
    Outcome.Applied a = assertInstanceOf(Outcome.Applied.class, out.get(0));
    assertEquals("a", new String(a.result(), StandardCharsets.UTF_8));
    assertEquals(2, a.index());
    assertTrue(a.toString().contains("2"));
    assertEquals(2, r.appliedIndex());
    assertEquals(RaftNode.Role.LEADER, r.status().role());
  }

  @Test
  void followersAnswerNotLeader() {
    List<Outcome> out = new ArrayList<>();
    Replica r =
        new Replica(
            "n1",
            config(3),
            RaftOptions.DEFAULTS,
            new MemStorage(),
            new Echo(),
            new Random(1),
            m -> {},
            1_000);
    r.propose(new byte[] {1}, out::add);
    assertEquals(new Outcome.NotLeader(java.util.Optional.empty()), out.get(0));
  }

  @Test
  void losingLeadershipFailsPendingAsUnknown() {
    List<Message> sent = new ArrayList<>();
    Replica r =
        new Replica(
            "n1",
            config(3),
            RaftOptions.DEFAULTS,
            new MemStorage(),
            new Echo(),
            new Random(1),
            sent::add,
            1_000);
    while (r.node().role() != RaftNode.Role.PRE_CANDIDATE) {
      r.tick();
      r.process();
    }
    r.receive(new Message.VoteResponse("n2", "n1", 1, true, true));
    r.process();
    r.receive(new Message.VoteResponse("n2", "n1", 1, true, false));
    r.process();
    assertEquals(RaftNode.Role.LEADER, r.node().role());
    List<Outcome> out = new ArrayList<>();
    r.propose(new byte[] {1}, out::add);
    r.process();
    assertTrue(out.isEmpty());
    r.receive(new Message.AppendRequest("n3", "n1", 5, 0, 0, List.of(), 0, 0));
    r.process();
    assertInstanceOf(Outcome.Unknown.class, out.get(0));
  }

  @Test
  void overwrittenEntriesAreReportedUnknown() {
    List<Message> sent = new ArrayList<>();
    Replica r =
        new Replica(
            "n1",
            config(3),
            RaftOptions.DEFAULTS,
            new MemStorage(),
            new Echo(),
            new Random(1),
            sent::add,
            1_000);
    while (r.node().role() != RaftNode.Role.PRE_CANDIDATE) {
      r.tick();
      r.process();
    }
    r.receive(new Message.VoteResponse("n2", "n1", 1, true, true));
    r.process();
    r.receive(new Message.VoteResponse("n2", "n1", 1, true, false));
    r.process();
    List<Outcome> out = new ArrayList<>();
    r.propose(new byte[] {1}, out::add);
    r.propose(new byte[] {2}, out::add);
    // Pretend the new leader's entries at the same indexes arrive and commit while we still
    // hold the callbacks: the replica must not report our commands as applied.
    var other =
        List.of(
            new io.github.laiwf94.keel.raft.Entry(
                1, 1, io.github.laiwf94.keel.raft.EntryType.NOOP, new byte[0]),
            new io.github.laiwf94.keel.raft.Entry(
                2, 2, io.github.laiwf94.keel.raft.EntryType.COMMAND, new byte[] {9}),
            new io.github.laiwf94.keel.raft.Entry(
                3, 2, io.github.laiwf94.keel.raft.EntryType.COMMAND, new byte[] {8}));
    r.receive(new Message.AppendRequest("n2", "n1", 2, 0, 0, other, 3, 0));
    r.process();
    assertEquals(2, out.size());
    out.forEach(o -> assertInstanceOf(Outcome.Unknown.class, o));
  }

  @Test
  void membershipChangesReportTheirOutcome() {
    Replica r = single(new Echo(), new ArrayList<>());
    List<Outcome> out = new ArrayList<>();
    r.addServer(new Member("n2", "h:1", "h:2", true), out::add);
    r.process();
    assertInstanceOf(Outcome.Applied.class, out.get(0));
    assertTrue(r.node().config().contains("n2"));
    r.removeServer("n2", out::add);
    r.process();
    assertInstanceOf(Outcome.Applied.class, out.get(1));
    r.removeServer("n9", out::add);
    assertInstanceOf(Outcome.Rejected.class, out.get(2));
  }

  /** Records each stage the replica reports as "stage index [follower]". */
  static final class Stages implements Replica.Tracer {
    final List<String> seen = new ArrayList<>();

    @Override
    public void proposed(Trace t, long index, long term) {
      seen.add(t.requestId() + " propose " + index + " term " + term);
    }

    @Override
    public void persisted(Trace t, long index) {
      seen.add(t.requestId() + " persist " + index);
    }

    @Override
    public void replicated(Trace t, long index, String follower) {
      seen.add(t.requestId() + " replicate " + index + " " + follower);
    }

    @Override
    public void committed(Trace t, long index) {
      seen.add(t.requestId() + " commit " + index);
    }

    @Override
    public void applied(Trace t, long index) {
      seen.add(t.requestId() + " apply " + index);
    }
  }

  /** n1 of three, elected in term 1 with its no-op at index 1 committed by n2. */
  static Replica leaderOfThree(List<Message> sent) {
    Replica r =
        new Replica(
            "n1",
            config(3),
            RaftOptions.DEFAULTS,
            new MemStorage(),
            new Echo(),
            new Random(1),
            sent::add,
            1_000);
    while (r.node().role() != RaftNode.Role.PRE_CANDIDATE) {
      r.tick();
      r.process();
    }
    r.receive(new Message.VoteResponse("n2", "n1", 1, true, true));
    r.process();
    r.receive(new Message.VoteResponse("n2", "n1", 1, true, false));
    r.process();
    assertEquals(RaftNode.Role.LEADER, r.node().role());
    r.receive(new Message.AppendResponse("n2", "n1", 1, true, 1, 0, 0, 0, 0));
    r.process();
    assertEquals(1, r.appliedIndex());
    return r;
  }

  static Optional<Trace> trace(String id) {
    return Optional.of(new Trace(id, 0, false));
  }

  @Test
  void tracedWritesReportEveryStageInOrder() {
    Replica r = leaderOfThree(new ArrayList<>());
    Stages stages = new Stages();
    r.trace(stages);
    List<Outcome> out = new ArrayList<>();
    r.propose(new byte[] {1}, trace("a"), out::add);
    r.propose(new byte[] {2}, out::add);
    r.propose(new byte[] {3}, trace("c"), out::add);
    r.process();
    assertEquals(
        List.of("a propose 2 term 1", "c propose 4 term 1", "a persist 2", "c persist 4"),
        stages.seen);
    stages.seen.clear();
    // n3 holds the first two, which with the leader is a quorum for index 2 and 3 only.
    r.receive(new Message.AppendResponse("n3", "n1", 1, true, 3, 0, 0, 0, 0));
    assertEquals(List.of("a replicate 2 n3", "a commit 2"), stages.seen);
    // A repeated acknowledgement reports nothing again.
    r.receive(new Message.AppendResponse("n3", "n1", 1, true, 3, 0, 0, 0, 0));
    r.process();
    assertEquals(List.of("a replicate 2 n3", "a commit 2", "a apply 2"), stages.seen);
    assertEquals(2, out.size());
    stages.seen.clear();
    r.receive(new Message.AppendResponse("n2", "n1", 1, true, 4, 0, 0, 0, 0));
    r.process();
    assertEquals(
        List.of("a replicate 2 n2", "c replicate 4 n2", "c commit 4", "c apply 4"), stages.seen);
    stages.seen.clear();
    r.receive(new Message.AppendResponse("n3", "n1", 1, true, 4, 0, 0, 0, 0));
    r.process();
    assertEquals(List.of("c replicate 4 n3"), stages.seen);
    assertEquals(3, out.size());
    out.forEach(o -> assertInstanceOf(Outcome.Applied.class, o));
  }

  @Test
  void aTracedWriteThatIsNotAppliedStopsShort() {
    Replica r = leaderOfThree(new ArrayList<>());
    Stages stages = new Stages();
    r.trace(stages);
    List<Outcome> out = new ArrayList<>();
    r.propose(new byte[] {1}, trace("lost"), out::add);
    r.process();
    // A new leader in term 5 overwrites index 2 with its own entry and commits it.
    var theirs =
        List.of(
            new io.github.laiwf94.keel.raft.Entry(
                2, 5, io.github.laiwf94.keel.raft.EntryType.NOOP, new byte[0]));
    r.receive(new Message.AppendRequest("n2", "n1", 5, 1, 1, theirs, 2, 0));
    r.process();
    assertEquals(List.of("lost propose 2 term 1", "lost persist 2"), stages.seen);
    assertInstanceOf(Outcome.Unknown.class, out.get(0));
    // Writes proposed on a follower are refused before anything is traced.
    r.propose(new byte[] {2}, trace("refused"), out::add);
    assertInstanceOf(Outcome.NotLeader.class, out.get(1));
    assertEquals(2, stages.seen.size());
  }

  @Test
  void aLoneLeaderCommitsATracedWriteWithItsOwnFsync() {
    Replica r = single(new Echo(), new ArrayList<>());
    Stages stages = new Stages();
    r.trace(stages);
    List<Outcome> out = new ArrayList<>();
    r.propose(new byte[] {1}, trace("solo"), out::add);
    r.process();
    assertEquals(
        List.of("solo propose 2 term 1", "solo persist 2", "solo commit 2", "solo apply 2"),
        stages.seen);
    assertInstanceOf(Outcome.Applied.class, out.get(0));
  }

  @Test
  void aDownFollowerDoesNotMakeTracesPileUp() {
    Replica r = leaderOfThree(new ArrayList<>());
    Stages stages = new Stages();
    r.trace(stages);
    List<Outcome> out = new ArrayList<>();
    int writes = Replica.MAX_TRACED + 500;
    for (int i = 0; i < writes; i++) {
      r.propose(new byte[] {1}, trace("w" + i), out::add);
    }
    r.process();
    // n2 holds them all, so they commit and apply; n3 is down and acknowledges none.
    long last = r.node().log().lastIndex();
    r.receive(new Message.AppendResponse("n2", "n1", 1, true, last, 0, 0, 0, 0));
    r.process();
    assertEquals(writes, out.size());
    assertEquals(Replica.MAX_TRACED, r.tracesHeld());
    // The writes still held are reported when n3 comes back, and then let go.
    stages.seen.clear();
    r.receive(new Message.AppendResponse("n3", "n1", 1, true, last, 0, 0, 0, 0));
    r.process();
    assertEquals(Replica.MAX_TRACED, stages.seen.size());
    assertEquals("w" + (writes - 1) + " replicate " + last + " n3", stages.seen.getLast());
    assertEquals(0, r.tracesHeld());
  }
}
