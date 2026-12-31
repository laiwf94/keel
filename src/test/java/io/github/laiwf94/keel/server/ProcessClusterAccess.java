package io.github.laiwf94.keel.server;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * Lets tests outside this package run keel nodes as separate JVMs, each from the test classpath
 * (this release) or from a jar of another release.
 */
public final class ProcessClusterAccess implements AutoCloseable {
  private final ProcessCluster cluster;

  public ProcessClusterAccess(Path root, int n) throws IOException {
    this.cluster = new ProcessCluster(root, n);
  }

  /** Starts {@code id} from {@code jar} from now on; null starts it from this release again. */
  public ProcessClusterAccess release(String id, Path jar) {
    if (jar == null) {
      cluster.jars.remove(id);
    } else {
      cluster.jars.put(id, jar);
    }
    return this;
  }

  public ProcessClusterAccess startAll() throws IOException {
    cluster.startAll();
    return this;
  }

  public Set<String> ids() {
    return cluster.ports.keySet();
  }

  public void start(String id) throws IOException {
    cluster.launch(id);
  }

  /** SIGTERM, and a wait for the node to exit. */
  public void stop(String id) throws InterruptedException {
    cluster.stop(id);
  }

  /** SIGKILL, and a wait for the node to exit. */
  public void kill(String id) throws InterruptedException {
    cluster.kill(id);
  }

  public boolean alive(String id) {
    return cluster.procs.containsKey(id) && cluster.procs.get(id).isAlive();
  }

  public List<URI> endpoints() {
    return cluster.endpoints();
  }

  /** Waits up to 30 s for a live node, other than those in {@code not}, that reports leader. */
  public String leader(String... not) throws InterruptedException {
    return cluster.leader(not);
  }

  /** Asks {@code node} to hand leadership to {@code to}; returns the HTTP status. */
  public int transfer(String node, String to) throws IOException, InterruptedException {
    HttpResponse<String> r = cluster.transfer(node, to);
    return r.statusCode();
  }

  /** The body of a GET on a node's {@code path}, or empty if the node does not answer. */
  public Optional<String> get(String id, String path) throws InterruptedException {
    return cluster.get(id, path);
  }

  /** Every node's log, each under a header, for a failure message. */
  public String logs() {
    return cluster.logs();
  }

  @Override
  public void close() {
    cluster.close();
  }
}
