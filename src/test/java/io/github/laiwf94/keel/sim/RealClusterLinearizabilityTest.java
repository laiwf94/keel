package io.github.laiwf94.keel.sim;

import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.server.ClusterAccess;
import java.net.URI;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Concurrent clients against real servers on real sockets, with the leader stopped and restarted
 * partway through. The recorded history goes through the same checker as the simulator's.
 */
class RealClusterLinearizabilityTest {
  @TempDir Path tmp;

  @Test
  void concurrentClientsSeeALinearizableStoreAcrossALeaderChange() throws Exception {
    RealClients clients;
    try (ClusterAccess c = new ClusterAccess(tmp, 3).startAll()) {
      c.leaderId();
      List<URI> eps = c.ids().stream().map(id -> URI.create(c.url(id))).toList();
      clients = new RealClients(5, eps, List.of("a", "b", "c"));
      Thread.sleep(1_500);
      String leader = c.leaderId();
      c.stop(leader);
      Thread.sleep(1_500);
      c.start(leader);
      Thread.sleep(1_000);
      clients.stop();
    }
    assertTrue(clients.completed() > 100, "only " + clients.completed() + " operations");
    Optional<String> violation = clients.check();
    assertTrue(violation.isEmpty(), () -> violation.get());
  }
}
