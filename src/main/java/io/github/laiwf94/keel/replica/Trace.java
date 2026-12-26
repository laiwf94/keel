package io.github.laiwf94.keel.replica;

import java.util.Objects;

/**
 * Marks one client request so the stages of its write can be followed through the replica: its
 * proposal, the leader's own fsync, each follower's acknowledgement, the commit and the apply. The
 * replica only passes it to its {@link Replica.Tracer}; what the fields mean is up to the driver.
 *
 * @param requestId the id the client request is known by
 * @param startNanos when the request arrived, from {@link System#nanoTime()}
 * @param forced whether the client asked for this request to be traced, rather than every request
 *     being traced
 */
public record Trace(String requestId, long startNanos, boolean forced) {
  public Trace {
    Objects.requireNonNull(requestId, "requestId");
  }
}
