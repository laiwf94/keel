package io.github.laiwf94.keel.server;

import io.github.laiwf94.keel.raft.Configuration;
import io.github.laiwf94.keel.raft.RaftNode;

/**
 * A consistent snapshot of a node's state, published by the event loop after every round.
 *
 * @param config the latest configuration in the node's log, committed or not
 * @param configIndex the index of the entry that set {@code config}: the configuration is committed
 *     once {@code commitIndex} reaches it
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
    long configIndex) {}
