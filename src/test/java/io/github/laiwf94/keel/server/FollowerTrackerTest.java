package io.github.laiwf94.keel.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.raft.Configuration;
import io.github.laiwf94.keel.raft.Member;
import io.github.laiwf94.keel.raft.RaftNode;
import java.util.List;
import org.junit.jupiter.api.Test;

class FollowerTrackerTest {
  static final long MS = 1_000_000L;

  static RaftNode.FollowerState f(String id, long match) {
    return new RaftNode.FollowerState(id, match, false);
  }

  @Test
  void aFollowerThatKeepsUpUnderSteadyWritesIsNeverSlow() {
    FollowerTracker t = new FollowerTracker(100);
    // The leader appends 10 entries every 10 ms; the follower is always one round behind.
    long last = 0;
    for (int round = 0; round < 1000; round++) {
      long match = last;
      last += 10;
      assertEquals(List.of(), t.update(round * 10 * MS, last, List.of(f("n2", match))));
      FollowerTracker.Health h = t.health().get(0);
      assertEquals(10, h.lag());
      assertTrue(h.delayMillis() <= 10, "delay " + h.delayMillis());
      assertFalse(h.slow());
    }
  }

  @Test
  void aFollowerThatStopsBecomesSlowAfterTheThresholdAndRecoversWhenItCatchesUp() {
    FollowerTracker t = new FollowerTracker(100);
    t.update(0, 50, List.of(f("n2", 50), f("n3", 50)));
    assertEquals(0, t.health().get(0).delayMillis());
    // n3 stops at 50 while the leader appends two entries, then nothing.
    t.update(10 * MS, 52, List.of(f("n2", 52), f("n3", 50)));
    assertEquals(List.of(), t.update(110 * MS, 52, List.of(f("n2", 52), f("n3", 50))));
    assertEquals(100, t.health().get(1).delayMillis());
    assertFalse(t.health().get(1).slow(), "exactly at the threshold is not past it");
    // Part of a millisecond past it is still reported as 100 ms, and so is not past it either.
    assertEquals(List.of(), t.update(110 * MS + MS / 2, 52, List.of(f("n2", 52), f("n3", 50))));
    assertEquals(100, t.health().get(1).delayMillis());
    assertFalse(t.health().get(1).slow(), "a slow follower must show a delay past the threshold");

    List<FollowerTracker.Change> changes =
        t.update(111 * MS, 52, List.of(f("n2", 52), f("n3", 50)));
    assertEquals(1, changes.size());
    assertTrue(changes.get(0).slow());
    assertEquals(
        new FollowerTracker.Health("n3", 50, 2, 101, false, true), changes.get(0).follower());
    assertEquals(new FollowerTracker.Health("n2", 52, 0, 0, false, false), t.health().get(0));
    // Still slow: no new change.
    assertEquals(List.of(), t.update(500 * MS, 52, List.of(f("n2", 52), f("n3", 50))));
    assertEquals(490, t.health().get(1).delayMillis());

    changes = t.update(501 * MS, 52, List.of(f("n2", 52), f("n3", 52)));
    assertEquals(1, changes.size());
    assertFalse(changes.get(0).slow());
    assertEquals(
        new FollowerTracker.Health("n3", 52, 0, 0, false, false), changes.get(0).follower());
  }

  @Test
  void aFollowerThatGainsGroundButNeverReachesItsTargetStaysSlow() {
    FollowerTracker t = new FollowerTracker(100);
    t.update(0, 1000, List.of(f("n2", 0)));
    // It advances a little every round, but the leader's log moves away faster.
    for (int i = 1; i <= 20; i++) {
      t.update(i * 10 * MS, 1000 + i * 100, List.of(f("n2", i * 10)));
    }
    FollowerTracker.Health h = t.health().get(0);
    assertEquals(200, h.delayMillis());
    assertTrue(h.slow());
    assertEquals(3000 - 200, h.lag());
    // Reaching the first target moves the target to the leader's log now, and restarts the clock.
    t.update(210 * MS, 3100, List.of(f("n2", 1000)));
    assertEquals(0, t.health().get(0).delayMillis());
    assertFalse(t.health().get(0).slow());
  }

  @Test
  void aSnapshottingFollowerIsReportedAsSuch() {
    FollowerTracker t = new FollowerTracker(50);
    t.update(0, 900, List.of(new RaftNode.FollowerState("n2", 10, true)));
    t.update(60 * MS, 900, List.of(new RaftNode.FollowerState("n2", 10, true)));
    assertEquals(new FollowerTracker.Health("n2", 10, 890, 60, true, true), t.health().get(0));
  }

  @Test
  void losingLeadershipOrAFollowerForgetsIt() {
    FollowerTracker t = new FollowerTracker(10);
    t.update(0, 5, List.of(f("n2", 0), f("n3", 0)));
    assertEquals(2, t.update(20 * MS, 5, List.of(f("n2", 0), f("n3", 0))).size());
    // n3 leaves the configuration: it is dropped without a change.
    assertEquals(List.of(), t.update(30 * MS, 5, List.of(f("n2", 0))));
    assertEquals(1, t.health().size());
    // n3 comes back far behind: its clock starts afresh.
    assertEquals(List.of(), t.update(31 * MS, 5, List.of(f("n2", 0), f("n3", 0))));
    assertEquals(0, t.health().get(1).delayMillis());
    // Not leading: everything is forgotten.
    assertEquals(List.of(), t.update(40 * MS, 5, List.of()));
    assertEquals(List.of(), t.health());
    t.update(41 * MS, 5, List.of(f("n2", 0)));
    assertFalse(t.health().get(0).slow());
  }

  @Test
  void theThresholdMustBePositive() {
    assertThrows(IllegalArgumentException.class, () -> new FollowerTracker(0));
  }

  // Readiness, from the state a node publishes.

  static final Configuration THREE =
      new Configuration(
          List.of(
              new Member("n1", "h:1", "h:2", true),
              new Member("n2", "h:3", "h:4", true),
              new Member("n3", "h:5", "h:6", true),
              new Member("n4", "h:7", "h:8", false)));

  static NodeStatus status(RaftNode.Role role, String leader, long commit, long applied) {
    return new NodeStatus("n1", role, 3, leader, commit, applied, commit, 0, THREE, 1, List.of());
  }

  static FollowerTracker.Health h(String id, boolean slow) {
    return new FollowerTracker.Health(id, 10, slow ? 5 : 0, slow ? 5000 : 0, false, slow);
  }

  static final NodeLoop.Settings SETTINGS = new NodeLoop.Settings(10, 10, 10, 10, 2000, 100);

  @Test
  void aNodeIsReadyWithALeaderAndLittleLeftToApply() {
    NodeLoop.Readiness r =
        NodeLoop.assess(status(RaftNode.Role.FOLLOWER, "n2", 500, 400), List.of(), true, SETTINGS);
    assertTrue(r.ready(), r.reasons().toString());
    assertEquals(100, r.applyLag());
    assertEquals(100, r.maxApplyLag());
    assertEquals(2000, r.slowFollowerMs());
    assertEquals("n2", r.leader());
  }

  @Test
  void aNodeWithoutALeaderOrFarBehindOrStoppedIsNotReady() {
    NodeLoop.Readiness r =
        NodeLoop.assess(status(RaftNode.Role.CANDIDATE, "", 500, 399), List.of(), false, SETTINGS);
    assertFalse(r.ready());
    assertEquals(
        List.of(
            "event loop stopped",
            "no leader known",
            "applied index 399 is 101 entries behind commit index 500"),
        r.reasons());
  }

  @Test
  void aLeaderStaysReadyWithOneSlowFollowerButNotWithoutAQuorumKeepingUp() {
    NodeStatus leading = status(RaftNode.Role.LEADER, "n1", 9, 9);
    NodeLoop.Readiness one =
        NodeLoop.assess(
            leading, List.of(h("n2", true), h("n3", false), h("n4", true)), true, SETTINGS);
    assertTrue(one.ready(), one.reasons().toString());
    assertEquals(List.of("n2", "n4"), one.slowFollowers().stream().map(h -> h.id()).toList());

    // A learner keeping up does not count towards the quorum.
    NodeLoop.Readiness two =
        NodeLoop.assess(
            leading, List.of(h("n2", true), h("n3", true), h("n4", false)), true, SETTINGS);
    assertFalse(two.ready());
    assertEquals(List.of("only 1 of 3 voters keep up, fewer than a quorum of 2"), two.reasons());
    assertEquals(3, two.followers().size());
  }
}
