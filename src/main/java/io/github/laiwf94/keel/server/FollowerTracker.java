package io.github.laiwf94.keel.server;

import io.github.laiwf94.keel.raft.RaftNode;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Measures, on a leader, how far behind each follower is in time, and says which are slow.
 *
 * <p>Entries alone do not tell a slow follower from a busy cluster: under steady writes every
 * follower is a few entries behind at every look, and with no writes a follower that stopped
 * answering is behind by none. So each follower is given a target: the leader's last index at the
 * moment the follower was first seen short of it. Once the follower's match index reaches the
 * target it gets the leader's new last index as its next target, or none if it holds the whole log.
 * Its delay is the time since its current target was set. A healthy follower reaches each target
 * within a round trip, so its delay stays near one; one that stops keeping up sees its delay grow
 * with the clock, however few entries it is missing. The delay overstates the true one by at most
 * the time the follower took to reach its previous target.
 *
 * <p>A follower is slow once its delay passes the threshold. Not thread-safe: the event loop owns
 * it.
 */
final class FollowerTracker {
  /**
   * One follower as the leader sees it.
   *
   * @param lag entries the follower is behind the leader's log
   * @param delayMillis how long the follower has been short of an index the leader asked it to
   *     reach; 0 while it holds the whole log
   * @param snapshot whether the follower is so far behind that it is being sent a snapshot
   * @param slow whether {@code delayMillis} is past the threshold
   */
  record Health(
      String id, long match, long lag, long delayMillis, boolean snapshot, boolean slow) {}

  /**
   * A follower that became slow or stopped being slow in the last update.
   *
   * @param slow true for a follower that became slow, false for one that caught up
   */
  record Change(Health follower, boolean slow) {}

  private static final class Target {
    long index;
    long sinceNanos;
    boolean slow;
  }

  private final long thresholdMillis;
  private final Map<String, Target> targets = new HashMap<>();
  private List<Health> health = List.of();

  /**
   * @param thresholdMillis how long a follower may stay short of its target before it counts as
   *     slow
   */
  FollowerTracker(long thresholdMillis) {
    if (thresholdMillis < 1) {
      throw new IllegalArgumentException("the slow follower threshold must be positive");
    }
    this.thresholdMillis = thresholdMillis;
  }

  /**
   * Takes in the leader's followers at {@code nowNanos} and returns the followers whose slowness
   * changed. An empty list of followers, as on a node that does not lead, forgets them all without
   * reporting a change: a node that lost leadership no longer knows how its followers are doing.
   */
  List<Change> update(long nowNanos, long lastIndex, List<RaftNode.FollowerState> followers) {
    if (followers.isEmpty()) {
      targets.clear();
      health = List.of();
      return List.of();
    }
    List<Change> changes = new ArrayList<>(0);
    List<Health> next = new ArrayList<>(followers.size());
    Set<String> seen = new HashSet<>();
    for (RaftNode.FollowerState f : followers) {
      seen.add(f.id());
      Target t = targets.computeIfAbsent(f.id(), k -> new Target());
      if (f.match() >= t.index) {
        // The follower reached its target: set the next one at the leader's last index, or none.
        t.index = f.match() >= lastIndex ? 0 : lastIndex;
        t.sinceNanos = nowNanos;
      }
      long delay = t.index == 0 ? 0 : Math.max(0, nowNanos - t.sinceNanos) / 1_000_000L;
      // Decided on the whole milliseconds reported, so a follower reported slow always shows a
      // delay past the threshold, never one equal to it.
      boolean slow = delay > thresholdMillis;
      Health h =
          new Health(
              f.id(), f.match(), Math.max(0, lastIndex - f.match()), delay, f.snapshot(), slow);
      if (slow != t.slow) {
        t.slow = slow;
        changes.add(new Change(h, slow));
      }
      next.add(h);
    }
    targets.keySet().retainAll(seen);
    health = List.copyOf(next);
    return changes;
  }

  /** Every follower as of the last update, in the order the leader listed them. */
  List<Health> health() {
    return health;
  }
}
