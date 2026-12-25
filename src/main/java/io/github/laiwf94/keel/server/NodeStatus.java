package io.github.laiwf94.keel.server;

import io.github.laiwf94.keel.raft.Configuration;
import io.github.laiwf94.keel.raft.RaftNode;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * A consistent snapshot of a node's state, published by the event loop after every round.
 *
 * @param config the latest configuration in the node's log, committed or not
 * @param configIndex the index of the entry that set {@code config}: the configuration is committed
 *     once {@code commitIndex} reaches it
 * @param followers what this node knows of each follower's log while it leads; empty otherwise
 */
public record NodeStatus(
    String id,
    RaftNode.Role role,
    long term,
    String leader,
    long commitIndex,
    long appliedIndex,
    long lastIndex,
    long snapshotIndex,
    Configuration config,
    long configIndex,
    List<RaftNode.FollowerState> followers) {

  /** How many entries each follower's log is behind this leader's, by follower id. */
  public Map<String, Long> followerLag() {
    Map<String, Long> lag = new LinkedHashMap<>();
    for (RaftNode.FollowerState f : followers) {
      lag.put(f.id(), Math.max(0, lastIndex - f.match()));
    }
    return lag;
  }

  /**
   * The most entries any follower is behind this leader; 0 when it leads no one or does not lead.
   */
  public long maxFollowerLag() {
    long max = 0;
    for (RaftNode.FollowerState f : followers) {
      max = Math.max(max, lastIndex - f.match());
    }
    return max;
  }
}
