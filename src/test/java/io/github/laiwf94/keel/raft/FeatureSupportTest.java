package io.github.laiwf94.keel.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.raft.Message.AppendResponse;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** What a leader knows of the feature versions its followers and learners support. */
class FeatureSupportTest {
  static List<RaftNode> followers(TestCluster c, RaftNode leader) {
    return c.nodes.values().stream().filter(n -> n != leader).toList();
  }

  @Test
  void aClusterOfThisReleaseSupportsItsLatestVersion() {
    TestCluster c = new TestCluster(3, 81);
    RaftNode leader = c.awaitLeader();
    c.ticks(5);
    assertEquals(Feature.LATEST, leader.clusterFeatureSupport());
    for (RaftNode f : followers(c, leader)) {
      assertEquals(0, f.clusterFeatureSupport(), "only a leader knows");
      assertEquals(Feature.LATEST, f.maxFeatureVersion());
    }
  }

  @Test
  void oneOlderVoterHoldsTheClusterAtItsVersionUntilItIsUpgraded() {
    TestCluster c = new TestCluster(3, 82);
    RaftNode leader = c.awaitLeader();
    RaftNode old = followers(c, leader).get(0);
    old.supportFeatures(Feature.BASE.version());
    c.ticks(5);
    assertEquals(Feature.BASE.version(), leader.clusterFeatureSupport());
    // Upgraded in place: its next reply reports the new version.
    old.supportFeatures(Feature.LATEST);
    c.ticks(5);
    assertEquals(Feature.LATEST, leader.clusterFeatureSupport());
  }

  @Test
  void theLeastVersionOfAMixedClusterWinsWhereverItIs() {
    TestCluster c = new TestCluster(5, 83);
    RaftNode leader = c.awaitLeader();
    List<RaftNode> fs = followers(c, leader);
    // A release ahead of this one on two followers, this one elsewhere: this one's version.
    fs.get(0).supportFeatures(Feature.LATEST + 1);
    fs.get(1).supportFeatures(Feature.LATEST + 1);
    c.ticks(5);
    assertEquals(Feature.LATEST, leader.clusterFeatureSupport());
    // Every node ahead, the leader included: the version ahead.
    for (RaftNode n : c.nodes.values()) {
      n.supportFeatures(Feature.LATEST + 1);
    }
    c.ticks(5);
    assertEquals(Feature.LATEST + 1, leader.clusterFeatureSupport());
    // The leader's own version counts as much as any follower's.
    leader.supportFeatures(Feature.BASE.version());
    assertEquals(Feature.BASE.version(), leader.clusterFeatureSupport());
  }

  @Test
  void aFollowerThatHasNotRepliedCountsAsTheBaseVersion() {
    TestCluster c = new TestCluster(5, 84);
    RaftNode first = c.awaitLeader();
    c.ticks(5);
    assertEquals(Feature.LATEST, first.clusterFeatureSupport());
    // Cut one follower off, then force a new term: the new leader, elected by the other three, has
    // heard nothing from it.
    RaftNode cut = followers(c, first).get(0);
    c.isolated.add(cut.id());
    c.crash(first.id());
    RaftNode second = null;
    for (int i = 0; i < 500 && second == null; i++) {
      c.tick();
      for (RaftNode n : c.nodes.values()) {
        if (n != first && n.role() == RaftNode.Role.LEADER) {
          second = n;
        }
      }
    }
    assertTrue(second != null && second != cut, "a new leader without the cut follower");
    assertEquals(Feature.BASE.version(), second.clusterFeatureSupport());
    // Once the cut follower is back and replies, it counts with what it reported.
    c.isolated.clear();
    c.down.remove(first.id());
    c.start(first.id());
    c.ticks(20);
    RaftNode leader = c.awaitLeader();
    c.ticks(5);
    assertEquals(Feature.LATEST, leader.clusterFeatureSupport());
  }

  @Test
  void aFollowerRolledBackLowersWhatTheLeaderSees() {
    TestCluster c = new TestCluster(3, 85);
    RaftNode leader = c.awaitLeader();
    c.ticks(5);
    assertEquals(Feature.LATEST, leader.clusterFeatureSupport());
    followers(c, leader).get(1).supportFeatures(Feature.BASE.version());
    c.ticks(5);
    assertEquals(Feature.BASE.version(), leader.clusterFeatureSupport());
  }

  @Test
  void aNewLearnerCountsOnceItReplies() {
    TestCluster c = new TestCluster(3, 86);
    RaftNode leader = c.awaitLeader();
    c.ticks(5);
    RaftNode n4 = MembershipTest.join(c, "n4");
    n4.supportFeatures(Feature.BASE.version());
    leader.addServer(MembershipTest.member("n4"));
    // Not heard from yet: the base version, whatever it will report.
    assertEquals(Feature.BASE.version(), leader.clusterFeatureSupport());
    c.ticks(10);
    assertTrue(leader.config().contains("n4"));
    assertEquals(Feature.BASE.version(), leader.clusterFeatureSupport());
    n4.supportFeatures(Feature.LATEST);
    c.ticks(5);
    assertEquals(Feature.LATEST, leader.clusterFeatureSupport());
    // Removed again, it no longer counts at all.
    n4.supportFeatures(Feature.BASE.version());
    c.ticks(5);
    assertEquals(Feature.BASE.version(), leader.clusterFeatureSupport());
    leader.removeServer("n4");
    c.ticks(10);
    assertFalse(leader.config().contains("n4"));
    assertEquals(Feature.LATEST, leader.clusterFeatureSupport());
  }

  @Test
  void everyReplyAFollowerSendsCarriesItsVersion() {
    TestCluster c = new TestCluster(3, 87);
    List<AppendResponse> replies = new ArrayList<>();
    c.dropIf =
        m -> {
          if (m instanceof AppendResponse ar) {
            replies.add(ar);
          }
          return false;
        };
    for (RaftNode n : c.nodes.values()) {
      n.supportFeatures(7);
    }
    RaftNode leader = c.awaitLeader();
    for (int i = 0; i < 20; i++) {
      leader.propose(ReplicationTest.cmd("c" + i));
    }
    c.ticks(10);
    assertFalse(replies.isEmpty());
    assertTrue(replies.stream().allMatch(r -> r.features() == 7), replies.toString());
  }

  @Test
  void featureVersionsBelowOneAreRefused() {
    TestCluster c = new TestCluster(1, 88);
    RaftNode n = c.awaitLeader();
    assertThrows(IllegalArgumentException.class, () -> n.supportFeatures(0));
    assertThrows(IllegalArgumentException.class, () -> Feature.validate(-1));
    assertTrue(Feature.FEATURE_VERSION.enabledAt(2));
    assertFalse(Feature.FEATURE_VERSION.enabledAt(1));
    assertTrue(Feature.BASE.enabledAt(1));
    int highest = 0;
    for (Feature f : Feature.values()) {
      highest = Math.max(highest, f.version());
    }
    assertEquals(Feature.LATEST, highest, "LATEST is the newest feature's version");
  }
}
