package io.github.laiwf94.keel.raft;

/**
 * Features that change what a node writes to the log, to snapshots or to its peers, each with the
 * cluster feature version that turns it on.
 *
 * <p>Every node reports the highest feature version it supports to the leader in its replies to
 * AppendEntries. The leader raises the cluster's feature version, through the log, only to a
 * version that every member of the configuration, voter or learner, has reported, so no node is
 * ever handed an entry or a snapshot it cannot read. A node that has not reported yet counts as
 * supporting {@link #BASE}, the version of every release from before feature versions. The cluster
 * feature version never goes down. A release that writes something new checks {@link
 * #enabledAt(int)} with the cluster's version before writing it, and until then writes what the
 * previous release wrote, so during a rolling upgrade a node of version N+1 can still be rolled
 * back to N.
 */
public enum Feature {
  /** What every release wrote before feature versions. Always on. */
  BASE(1),
  /**
   * The cluster records its feature version: the state machine's {@code FEATURE} command and the
   * snapshot section that carries the version.
   */
  FEATURE_VERSION(2);

  /** The highest feature version this release supports. */
  public static final int LATEST = 2;

  private final int version;

  Feature(int version) {
    this.version = version;
  }

  /** The cluster feature version from which this feature is on. */
  public int version() {
    return version;
  }

  /** Whether this feature is on in a cluster at {@code clusterVersion}. */
  public boolean enabledAt(int clusterVersion) {
    return clusterVersion >= version;
  }

  /** Checks that {@code version} is a feature version: 1 or more. */
  public static int validate(int version) {
    if (version < BASE.version) {
      throw new IllegalArgumentException("bad feature version " + version);
    }
    return version;
  }
}
