package io.github.laiwf94.keel.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.server.ProcessClusterAccess;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.BooleanSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * A three-node cluster of separate JVMs that runs the previous release and this one side by side
 * while five clients write and read, then is upgraded in place. The previous release's jar comes
 * from the system property {@code keel.previous.jar}, which {@code ./gradlew upgradeTest} sets from
 * {@code scripts/previous-jar.sh}. Every phase must take operations, and the whole history goes
 * through the same linearizability checker as the simulator's.
 *
 * <p>Phases, each held for a while under load:
 *
 * <ol>
 *   <li>Two old nodes and one new one. The new node leads two old followers over protocol version
 *       3, then an old node leads, replicating to the new one, and is killed with SIGKILL and
 *       restarted on the old release.
 *   <li>One old node and two new ones: one old node upgraded in place with SIGTERM. A new leader
 *       speaks version 5 to the new follower and 3 to the old one, and the cluster feature version
 *       stays at 1.
 *   <li>Every node new: the last old node upgraded in place, and the leader raises the cluster
 *       feature version on every node.
 * </ol>
 */
@Tag("upgrade")
class MixedVersionLinearizabilityTest {
  private static final Pattern FEATURE = Pattern.compile("\"feature_version\":(\\d+)");
  private static final Duration HOLD = Duration.ofMillis(1_500);
  // Fewer than this many answered operations in a phase means the clients were not getting in.
  private static final int MIN_PER_PHASE = 50;

  @TempDir Path tmp;

  @Test
  void historyAcrossMixedVersionsAndARollingUpgradeIsLinearizable() throws Exception {
    String property = System.getProperty("keel.previous.jar");
    assertTrue(
        property != null && !property.isBlank(),
        "keel.previous.jar is not set; run ./gradlew upgradeTest");
    Path previous = Path.of(property);
    assertTrue(Files.isRegularFile(previous), "no previous release jar at " + previous);

    RealClients clients = null;
    List<String> phases = new ArrayList<>();
    List<Integer> answered = new ArrayList<>();
    try (ProcessClusterAccess c =
        new ProcessClusterAccess(tmp, 3).release("n1", previous).release("n2", previous)) {
      try {
        c.startAll();
        c.leader();
        clients = new RealClients(5, c.endpoints(), List.of("a", "b", "c", "d"));
        RealClients k = clients;
        Runnable mark = () -> answered.add(k.completed());
        mark.run();

        // Phase 1: n1 and n2 old, n3 new.
        transfer(c, "n3");
        awaitProtocol(c, "n3", 3, "n1", "n2");
        assertEquals(1, featureVersion(c, "n3"), "feature version with two old members");
        Thread.sleep(HOLD.toMillis());
        phases.add("new n3 leads old n1 and n2");
        mark.run();

        transfer(c, "n1");
        Thread.sleep(HOLD.toMillis());
        phases.add("old n1 leads old n2 and new n3");
        mark.run();

        c.kill("n1");
        String next = c.leader("n1");
        c.start("n1");
        Thread.sleep(HOLD.toMillis());
        assertEquals(1, featureVersion(c, "n3"), "feature version with two old members");
        phases.add("old n1 killed and restarted, " + next + " leads");
        mark.run();

        // Phase 2: n2 upgraded in place; n1 old, n2 and n3 new.
        c.stop("n2");
        c.release("n2", null).start("n2");
        transfer(c, "n2");
        awaitProtocol(c, "n2", 5, "n3");
        awaitProtocol(c, "n2", 3, "n1");
        Thread.sleep(HOLD.toMillis());
        // At least three checks of the feature gate have run with an old member.
        assertEquals(1, featureVersion(c, "n2"), "feature version raised while n1 is old");
        phases.add("n2 upgraded and leads new n3 and old n1");
        mark.run();

        // Phase 3: n1 upgraded in place; every node new.
        c.stop("n1");
        c.release("n1", null).start("n1");
        await(
            () -> c.ids().stream().allMatch(id -> featureVersion(c, id) == 2),
            "every node to reach feature version 2");
        String leader = c.leader();
        awaitProtocol(
            c, leader, 5, c.ids().stream().filter(id -> !id.equals(leader)).toArray(String[]::new));
        Thread.sleep(HOLD.toMillis());
        phases.add("every node upgraded, feature version 2");
        mark.run();
      } catch (AssertionError | Exception e) {
        throw new AssertionError(e.getMessage() + c.logs(), e);
      } finally {
        if (clients != null) {
          clients.stop();
        }
      }
    }
    for (int i = 0; i < phases.size(); i++) {
      int n = answered.get(i + 1) - answered.get(i);
      assertTrue(n >= MIN_PER_PHASE, "only " + n + " operations answered in: " + phases.get(i));
      System.out.println(n + " operations answered: " + phases.get(i));
    }
    Optional<String> violation = clients.check();
    assertTrue(violation.isEmpty(), () -> violation.get());
  }

  /** Moves leadership to {@code to} through the current leader and waits until {@code to} leads. */
  private static void transfer(ProcessClusterAccess c, String to) throws Exception {
    long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
    while (System.nanoTime() < deadline) {
      String leader = c.leader();
      if (leader.equals(to)) {
        return;
      }
      c.transfer(leader, to);
      long wait = System.nanoTime() + Duration.ofSeconds(3).toNanos();
      while (System.nanoTime() < wait) {
        if (c.leader().equals(to)) {
          return;
        }
        Thread.sleep(20);
      }
    }
    throw new AssertionError(to + " did not become leader");
  }

  /**
   * Waits until {@code id}'s /metrics shows protocol version {@code v} to each of {@code peers}.
   */
  private static void awaitProtocol(ProcessClusterAccess c, String id, int v, String... peers)
      throws InterruptedException {
    await(
        () -> {
          try {
            String m = c.get(id, "/metrics").orElse("");
            for (String p : peers) {
              if (!m.contains("keel_peer_protocol_version{peer=\"" + p + "\"} " + v + "\n")) {
                return false;
              }
            }
            return true;
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
          }
        },
        id + " to speak protocol version " + v + " to " + String.join(", ", peers));
  }

  /** The cluster feature version a node of this release reports, or -1 if it does not answer. */
  private static long featureVersion(ProcessClusterAccess c, String id) {
    try {
      Optional<String> s = c.get(id, "/v1/status");
      if (s.isEmpty()) {
        return -1;
      }
      Matcher m = FEATURE.matcher(s.get());
      return m.find() ? Long.parseLong(m.group(1)) : -1;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return -1;
    }
  }

  private static void await(BooleanSupplier done, String what) throws InterruptedException {
    long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
    while (System.nanoTime() < deadline) {
      if (done.getAsBoolean()) {
        return;
      }
      Thread.sleep(50);
    }
    throw new AssertionError("timed out waiting for " + what);
  }
}
