package io.github.laiwf94.keel.server;

import io.github.laiwf94.keel.kv.Command;
import io.github.laiwf94.keel.kv.KvMachine;
import io.github.laiwf94.keel.kv.Result;
import io.github.laiwf94.keel.obs.Log;
import io.github.laiwf94.keel.obs.Metrics;
import io.github.laiwf94.keel.raft.RaftNode;
import io.github.laiwf94.keel.replica.Outcome;
import java.time.Clock;
import java.time.Duration;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Removes expired keys through the log. While this node leads, a virtual thread checks every {@code
 * interval} whether the earliest deadline in the state machine has passed, by the later of this
 * node's wall clock and the replicated clock, and if so proposes an {@code EXPIRE} stamped with the
 * wall clock that removes up to {@link #BATCH} keys. While full batches come back it proposes the
 * next one at once, so a backlog drains at one log entry per {@link #BATCH} keys.
 *
 * <p>Expired keys are already gone for reads and writes once the replicated clock passes their
 * deadline; the sweep only frees their memory and moves the clock forward when no other writes
 * arrive. Followers do nothing: they apply the leader's sweeps from the log.
 */
final class TtlSweeper implements AutoCloseable {
  /** Keys removed by one {@code EXPIRE}: bounded so applying one entry stays short. */
  static final int BATCH = 1_000;

  private static final long WAIT_MS = 10_000;

  private final NodeLoop loop;
  private final KvMachine kv;
  private final Clock clock;
  private final Duration interval;
  private final Log log;
  private final Metrics.Counter swept;
  private final Metrics.Counter sweeps;
  private final Thread thread;
  private volatile boolean running = true;

  TtlSweeper(
      NodeLoop loop, KvMachine kv, Clock clock, Duration interval, Log log, Metrics metrics) {
    this.loop = loop;
    this.kv = kv;
    this.clock = clock;
    this.interval = interval;
    this.log = log;
    this.swept = metrics.counter("keel_ttl_expired_total", "Expired keys removed by this leader.");
    this.sweeps =
        metrics.counter("keel_ttl_sweeps_total", "EXPIRE commands this leader has proposed.");
    this.thread = Thread.ofVirtual().name("keel-ttl-sweeper").unstarted(this::run);
  }

  void start() {
    thread.start();
  }

  private void run() {
    try {
      while (running) {
        sweep();
        Thread.sleep(interval);
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  /**
   * Proposes {@code EXPIRE} commands while this node leads and keys are due; returns how many keys
   * they removed.
   */
  long sweep() throws InterruptedException {
    long total = 0;
    while (running && loop.status().role() == RaftNode.Role.LEADER) {
      long now = clock.millis();
      ReadResult<Boolean> r = await(loop.read(Consistency.STALE, () -> due(now)));
      if (!(r instanceof ReadResult.Value<Boolean> v) || !v.value()) {
        return total;
      }
      sweeps.inc();
      Outcome o = await(loop.propose(Command.expire(now, BATCH).encode()));
      if (!(o instanceof Outcome.Applied a)) {
        log.debug("ttl_sweep_failed", "outcome", o);
        return total;
      }
      long removed = Result.decode(a.result()).version();
      swept.add(removed);
      total += removed;
      if (removed < BATCH) {
        return total;
      }
    }
    return total;
  }

  /** Whether a key's deadline has passed; runs on the loop thread. */
  private boolean due(long now) {
    OptionalLong next = kv.nextDeadline();
    return next.isPresent() && next.getAsLong() <= Math.max(now, kv.clock());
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
