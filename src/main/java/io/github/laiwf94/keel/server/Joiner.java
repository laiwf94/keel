package io.github.laiwf94.keel.server;

import io.github.laiwf94.keel.client.KeelClient;
import io.github.laiwf94.keel.client.KeelException;
import io.github.laiwf94.keel.codec.CodecException;
import io.github.laiwf94.keel.codec.JsonReader;
import io.github.laiwf94.keel.obs.Log;
import io.github.laiwf94.keel.raft.Configuration;
import io.github.laiwf94.keel.raft.Member;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadLocalRandom;
import javax.net.ssl.SSLContext;

/**
 * Brings a node started with {@code --join} into a running cluster: it calls {@code POST /v1/join}
 * on the given endpoints, which follow redirects to the leader, until the cluster answers that the
 * node votes. The leader adds the node as a learner, streams it the log or a snapshot, and promotes
 * it once it has caught up; the node's peers find it at the addresses it gave, and it adopts their
 * cluster id at the first handshake.
 *
 * <p>Runs only for a node that is not yet a voter in its own configuration: an empty data
 * directory, or one whose node was added as a learner and stopped before it was promoted. A node
 * whose directory holds a configuration without it was removed and stays out. Errors that only time
 * can fix (no leader yet, a node down, another server's change under way) are retried with backoff;
 * a refusal (wrong token, an id that another server holds, a cluster at a feature version above
 * what this node supports) stops the joiner and is logged.
 */
final class Joiner implements AutoCloseable {
  /** How long one call may take: longer than any node's own request timeout. */
  static final Duration CALL_TIMEOUT = Duration.ofSeconds(30);

  /** How long one call keeps retrying unreachable nodes and missing leaders before backing off. */
  static final Duration RETRY_FOR = Duration.ofSeconds(10);

  static final long MAX_BACKOFF_MS = 5_000;

  private final Member self;
  private final int maxFeatureVersion;
  private final Map<String, String> peerHints;
  private final NodeLoop loop;
  private final Log log;
  private final KeelClient client;
  private final Thread thread;
  private final CompletableFuture<String> result = new CompletableFuture<>();
  private volatile boolean closed;

  /**
   * @param peerHints filled with the peer address of every member the cluster names, for the
   *     transport to dial a peer the node's own configuration does not know yet
   * @param maxFeatureVersion the highest cluster feature version this node supports, which the
   *     leader checks against the cluster's before it adds the node
   */
  Joiner(
      KeelServer.Join join,
      String id,
      int maxFeatureVersion,
      NodeLoop loop,
      Log log,
      Optional<SSLContext> tls,
      Map<String, String> peerHints) {
    this.self = new Member(id, join.peerAddress(), join.clientAddress(), false);
    this.maxFeatureVersion = maxFeatureVersion;
    this.peerHints = peerHints;
    this.loop = loop;
    this.log = log;
    this.client =
        new KeelClient(
            new KeelClient.Options(
                join.endpoints(), Optional.of(join.adminToken()), CALL_TIMEOUT, RETRY_FOR, tls));
    this.thread = Thread.ofVirtual().name("keel-join-" + id).unstarted(this::run);
  }

  /** Whether a node whose log holds {@code config} still has to join: it is not a voter in it. */
  static boolean needed(String id, Configuration config) {
    return config.isEmpty() || config.member(id).map(m -> !m.voter()).orElse(false);
  }

  void start() {
    thread.start();
  }

  /**
   * Completes with {@code "joined"} once the node votes, or with {@code "refused: "} and the reason
   * when the cluster turned the node away; never completes while the joiner keeps trying.
   */
  CompletableFuture<String> result() {
    return result;
  }

  /**
   * What an answer to {@code POST /v1/join} says.
   *
   * @param voter whether this node votes in a committed configuration
   * @param peers the peer address of every member, by id
   */
  record Answer(boolean voter, Map<String, String> peers) {}

  /**
   * Reads an answer to {@code POST /v1/join} for node {@code id}.
   *
   * @throws CodecException if it is not the JSON such an answer is, or is about another node
   */
  static Answer parse(String id, String body) {
    Object v = JsonReader.parse(body.getBytes(StandardCharsets.UTF_8), 3, 100_000);
    if (!(v instanceof Map<?, ?> o) || !id.equals(o.get("id"))) {
      throw new CodecException("not an answer about " + id);
    }
    Map<String, String> peers = new HashMap<>();
    if (o.get("members") instanceof List<?> members) {
      for (Object e : members) {
        if (e instanceof Map<?, ?> m
            && m.get("id") instanceof String mid
            && m.get("peer") instanceof String peer) {
          peers.put(mid, peer);
        }
      }
    }
    return new Answer(Boolean.TRUE.equals(o.get("voter")), Map.copyOf(peers));
  }

  private boolean votes() {
    return loop.status().config().member(self.id()).map(Member::voter).orElse(false);
  }

  private void run() {
    long backoffMs = 100;
    int attempts = 0;
    log.info(
        "joining",
        "endpoints",
        client.current(),
        "peer",
        self.peerAddress(),
        "client",
        self.clientAddress());
    while (!closed) {
      attempts++;
      try {
        String body =
            client.join(self.id(), self.peerAddress(), self.clientAddress(), maxFeatureVersion);
        Answer answer = parse(self.id(), body);
        // Until the leader's log reaches it, this node has no configuration to find its peers in,
        // and could not answer the leader's first message without these addresses.
        peerHints.putAll(answer.peers());
        if (answer.voter()) {
          log.info("joined", "via", client.current(), "attempts", attempts);
          result.complete("joined");
          return;
        }
        log.info("join_pending", "answer", body);
        backoffMs = 100;
        pause(backoffMs);
      } catch (KeelException e) {
        if (e.status() >= 400 && e.status() < 500) {
          log.error("join_refused", "status", e.status(), "error", e.getMessage());
          result.complete("refused: " + e.getMessage());
          return;
        }
        if (votes()) {
          // The cluster promoted this node and it heard so, but the answer was lost.
          log.info("joined", "via", "replication", "attempts", attempts);
          result.complete("joined");
          return;
        }
        log.warn("join_retry", "error", e.getMessage(), "backoff_ms", backoffMs);
        pause(backoffMs);
        backoffMs = Math.min(backoffMs * 2, MAX_BACKOFF_MS);
      } catch (CodecException e) {
        log.warn("join_retry", "error", "unreadable answer: " + e.getMessage());
        pause(MAX_BACKOFF_MS);
      } catch (InterruptedException e) {
        return;
      }
    }
  }

  private void pause(long ms) {
    try {
      Thread.sleep(ms + ThreadLocalRandom.current().nextLong(ms / 4 + 1));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      closed = true;
    }
  }

  @Override
  public void close() {
    closed = true;
    thread.interrupt();
    try {
      thread.join(Duration.ofSeconds(5));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    client.close();
  }
}
