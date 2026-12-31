package io.github.laiwf94.keel.sim;

import io.github.laiwf94.keel.client.KeelClient;
import io.github.laiwf94.keel.client.KeelException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Clients on virtual threads that put, compare-and-put, delete and read (linearizable and lease) a
 * few keys of a real cluster until told to stop, recording every call and answer in a {@link
 * History} for {@link Linearizability}. An operation without a definite answer stays open.
 */
final class RealClients {
  private final List<Thread> threads = new ArrayList<>();
  private final AtomicBoolean stop = new AtomicBoolean();
  final History history = new History();

  /** Starts {@code n} clients, each with a session, against {@code endpoints}. */
  RealClients(int n, List<URI> endpoints, List<String> keys) {
    for (int i = 0; i < n; i++) {
      int id = i;
      threads.add(
          Thread.ofVirtual()
              .start(
                  () -> {
                    try (KeelClient k =
                        new KeelClient(
                            new KeelClient.Options(
                                endpoints,
                                Optional.empty(),
                                Duration.ofSeconds(1),
                                Duration.ofSeconds(3)))) {
                      run(id, k, history, keys, stop);
                    }
                  }));
    }
  }

  /** Operations with an answer so far. */
  int completed() {
    synchronized (history) {
      return history.completed();
    }
  }

  /** Stops the clients and waits for each to finish its operation in flight. */
  void stop() throws InterruptedException {
    stop.set(true);
    for (Thread t : threads) {
      t.join();
    }
  }

  /** The checker's verdict on the history; empty if it is linearizable. */
  Optional<String> check() {
    synchronized (history) {
      return Linearizability.check(history.ops);
    }
  }

  private static void run(
      int client, KeelClient k, History h, List<String> keys, AtomicBoolean stop) {
    Random r = new Random(client);
    Map<String, Long> lastSeen = new HashMap<>();
    try {
      k.openSession();
    } catch (KeelException | InterruptedException e) {
      throw new IllegalStateException(e);
    }
    for (int n = 0; !stop.get(); n++) {
      String key = keys.get(r.nextInt(keys.size()));
      String value = "c" + client + "-" + n;
      int pick = r.nextInt(10);
      History.Op op;
      try {
        if (pick < 3) {
          synchronized (h) {
            op = h.call(client, History.Kind.PUT, key, value, -1);
          }
          long v = k.put(key, value.getBytes(StandardCharsets.UTF_8));
          synchronized (h) {
            h.write(op, true, v);
          }
          lastSeen.put(key, v);
        } else if (pick < 5) {
          long expected = lastSeen.getOrDefault(key, 0L);
          synchronized (h) {
            op = h.call(client, History.Kind.PUT, key, value, expected);
          }
          try {
            long v = k.putIf(key, value.getBytes(StandardCharsets.UTF_8), expected);
            synchronized (h) {
              h.write(op, true, v);
            }
            lastSeen.put(key, v);
          } catch (KeelException.Conflict e) {
            synchronized (h) {
              h.write(op, false, e.currentVersion());
            }
            lastSeen.put(key, e.currentVersion());
          }
        } else if (pick < 6) {
          synchronized (h) {
            op = h.call(client, History.Kind.DELETE, key, null, -1);
          }
          long v = k.delete(key);
          synchronized (h) {
            h.write(op, true, v);
          }
          lastSeen.put(key, 0L);
        } else {
          synchronized (h) {
            op = h.call(client, History.Kind.GET, key, null, -1);
          }
          var v = k.get(key, pick < 8 ? "linearizable" : "lease");
          synchronized (h) {
            h.read(
                op,
                v.map(KeelClient.Versioned::text).orElse(null),
                v.map(KeelClient.Versioned::version).orElse(0L));
          }
        }
      } catch (KeelException e) {
        // No definite answer: the operation stays open in the history.
        if (e.status() == 410) {
          try {
            k.openSession();
          } catch (KeelException | InterruptedException ex) {
            return;
          }
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
    }
  }
}
