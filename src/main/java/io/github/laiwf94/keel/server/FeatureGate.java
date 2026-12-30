package io.github.laiwf94.keel.server;

import io.github.laiwf94.keel.kv.Command;
import io.github.laiwf94.keel.kv.KvMachine;
import io.github.laiwf94.keel.kv.Result;
import io.github.laiwf94.keel.obs.Log;
import io.github.laiwf94.keel.obs.Metrics;
import io.github.laiwf94.keel.raft.Feature;
import io.github.laiwf94.keel.raft.RaftNode;
import io.github.laiwf94.keel.replica.Outcome;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Raises the cluster's {@linkplain Feature feature version} through the log. While this node leads,
 * a virtual thread checks every {@code interval} the highest version every member of the
 * configuration has reported, and if it is above the version the state machine holds, proposes a
 * {@code FEATURE} command for it. Followers do nothing: they apply the leader's command from the
 * log.
 *
 * <p>The version only goes up, and only to one that every voter and every learner supports, so a
 * cluster with one node of an older release stays at that release's version until the node is
 * upgraded or removed. A release that writes something new asks {@link KvMachine#enabled} first.
 */
final class FeatureGate implements AutoCloseable {
  private static final long WAIT_MS = 10_000;

  /** What the leader saw on the loop thread: what every member supports, and the cluster's. */
  private record Versions(int supported, int cluster) {}

  private final NodeLoop loop;
  private final KvMachine kv;
  private final Clock clock;
  private final Duration interval;
  private final Log log;
  private final Metrics.Counter raised;
  private final Thread thread;
  private volatile boolean running = true;

  FeatureGate(
      NodeLoop loop, KvMachine kv, Clock clock, Duration interval, Log log, Metrics metrics) {
    this.loop = loop;
    this.kv = kv;
    this.clock = clock;
    this.interval = interval;
    this.log = log;
    this.raised =
        metrics.counter(
            "keel_feature_version_raises_total",
            "FEATURE commands this leader proposed to raise the cluster feature version.");
    metrics.gauge(
        "keel_cluster_feature_version",
        "The cluster feature version as of the last entry this node applied.",
        kv::featureVersion);
    metrics.gauge(
        "keel_max_feature_version",
        "The highest feature version this node supports.",
        kv::maxFeatureVersion);
    this.thread = Thread.ofVirtual().name("keel-feature-gate").unstarted(this::run);
  }

  void start() {
    thread.start();
  }

  private void run() {
    try {
      while (running) {
        check();
        Thread.sleep(interval);
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  /**
   * Proposes a {@code FEATURE} command if this node leads and every member supports a version above
   * the cluster's. Returns the version the cluster is at once the command applied, or 0 if nothing
   * was proposed or the command did not apply.
   */
  int check() throws InterruptedException {
    if (!running || loop.status().role() != RaftNode.Role.LEADER) {
      return 0;
    }
    ReadResult<Versions> r =
        await(
            loop.read(
                Consistency.STALE,
                () -> new Versions(loop.clusterFeatureSupport(), kv.featureVersion())));
    if (!(r instanceof ReadResult.Value<Versions> v)
        || v.value().supported() <= v.value().cluster()) {
      return 0;
    }
    int from = v.value().cluster();
    int to = v.value().supported();
    raised.inc();
    Outcome o = await(loop.proposeControl(Command.feature(clock.millis(), to).encode()));
    if (!(o instanceof Outcome.Applied a)) {
      log.debug("feature_version_raise_failed", "to", to, "outcome", o);
      return 0;
    }
    int now = (int) Result.decode(a.result()).version();
    log.info("feature_version_raised", "from", from, "to", now);
    return now;
  }

  /** The future's value, or null if it did not complete normally in time. */
  private static <T> T await(CompletableFuture<T> f) throws InterruptedException {
    try {
      return f.get(WAIT_MS, TimeUnit.MILLISECONDS);
    } catch (ExecutionException | TimeoutException e) {
      return null;
    }
  }

  @Override
  public void close() {
    running = false;
    thread.interrupt();
  }
}
