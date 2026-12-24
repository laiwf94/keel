package io.github.laiwf94.keel.server;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

/**
 * Records every change of role or term on a set of servers, polled every millisecond, with the
 * phase of the test it happened in. A test that fails on an unexpected election prints it, so the
 * failure shows when the election started, on which node, and what the test was doing then.
 */
final class RoleHistory implements AutoCloseable {
  private final Map<String, KeelServer> servers;
  private final long start = System.nanoTime();
  private final Map<String, String> last = new HashMap<>();
  private final List<String> changes = new ArrayList<>();
  private volatile String phase = "startup";
  private volatile boolean running = true;
  private final Thread thread;

  RoleHistory(Map<String, KeelServer> servers) {
    this.servers = new TreeMap<>(servers);
    thread =
        Thread.ofPlatform()
            .daemon()
            .name("role-history")
            .start(
                () -> {
                  while (running) {
                    sample();
                    try {
                      Thread.sleep(1);
                    } catch (InterruptedException e) {
                      return;
                    }
                  }
                });
  }

  private void sample() {
    this.servers.forEach(
        (id, s) -> {
          NodeStatus st = s.loop().status();
          String now = st.role().name().toLowerCase(Locale.ROOT) + " " + st.term();
          if (!now.equals(last.put(id, now))) {
            long ms = (System.nanoTime() - start) / 1_000_000;
            synchronized (changes) {
              changes.add(ms + " ms [" + phase + "] " + id + " " + now);
            }
          }
        });
  }

  /** Names what the test does from now on, for the changes recorded after this call. */
  void phase(String name) {
    phase = name;
  }

  /** The changes so far, one per line, such as {@code 120 ms [startup] n2 leader 1}. */
  String changes() {
    synchronized (changes) {
      return String.join("\n", changes);
    }
  }

  @Override
  public void close() {
    running = false;
    thread.interrupt();
    try {
      thread.join();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
