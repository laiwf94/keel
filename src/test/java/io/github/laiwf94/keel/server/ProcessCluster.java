package io.github.laiwf94.keel.server;

import io.github.laiwf94.keel.client.KeelClient;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** keel nodes as separate JVMs on loopback ports, each logging to a file in {@code root}. */
final class ProcessCluster implements AutoCloseable {
  static final String ADMIN_TOKEN = "process cluster admin token";
  private static final Pattern ROLE = Pattern.compile("\"role\":\"([a-z_]+)\"");
  private static final Pattern TERM = Pattern.compile("\"term\":(\\d+)");

  final Path root;
  final Map<String, int[]> ports = new LinkedHashMap<>();
  final Map<String, Process> procs = new LinkedHashMap<>();
  final HttpClient http = HttpClient.newHttpClient();
  // Flags added to every node's command line.
  final List<String> extraArgs = new ArrayList<>();
  // Nodes that run another release: the jar each is started from instead of the test classpath.
  final Map<String, Path> jars = new LinkedHashMap<>();
  private final String members;

  ProcessCluster(Path root, int n) throws IOException {
    this.root = root;
    List<String> ms = new ArrayList<>();
    for (int i = 1; i <= n; i++) {
      int[] p = {LocalCluster.freePort(), LocalCluster.freePort()};
      ports.put("n" + i, p);
      ms.add("n" + i + "@127.0.0.1:" + p[0] + "@127.0.0.1:" + p[1]);
    }
    this.members = String.join(",", ms);
  }

  ProcessCluster startAll() throws IOException {
    for (String id : ports.keySet()) {
      launch(id);
    }
    return this;
  }

  /**
   * Starts {@code keel <args>} in a JVM of its own on the test classpath, logging to {@code log}.
   */
  static Process main(Path log, List<String> args) throws IOException {
    String java = ProcessHandle.current().info().command().orElse("java");
    ProcessBuilder pb =
        new ProcessBuilder(
            java, "-cp", System.getProperty("java.class.path"), "io.github.laiwf94.keel.Main");
    pb.command().addAll(args);
    pb.redirectErrorStream(true);
    pb.redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile()));
    return pb.start();
  }

  /** Starts {@code java -jar <jar> <args>} in a JVM of its own, logging to {@code log}. */
  static Process jar(Path jar, Path log, List<String> args) throws IOException {
    String java = ProcessHandle.current().info().command().orElse("java");
    ProcessBuilder pb = new ProcessBuilder(java, "-jar", jar.toString());
    pb.command().addAll(args);
    pb.redirectErrorStream(true);
    pb.redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile()));
    return pb.start();
  }

  /** The exit code and output of a command run to the end with {@link #main}. */
  record Run(int code, String output) {}

  /** Runs {@code keel <args>} in a JVM of its own and waits up to two minutes for it to exit. */
  static Run run(Path log, String... args) throws IOException, InterruptedException {
    Files.deleteIfExists(log);
    Process p = main(log, List.of(args));
    if (!p.waitFor(2, java.util.concurrent.TimeUnit.MINUTES)) {
      p.destroyForcibly().waitFor();
      throw new AssertionError("keel " + String.join(" ", args) + " did not exit");
    }
    return new Run(p.exitValue(), Files.readString(log, StandardCharsets.UTF_8));
  }

  Process launch(String id) throws IOException {
    int[] p = ports.get(id);
    List<String> args =
        new ArrayList<>(
            List.of(
                "server",
                "--id",
                id,
                "--members",
                members,
                "--peer-bind",
                "127.0.0.1:" + p[0],
                "--http-bind",
                "127.0.0.1:" + p[1],
                "--data",
                root.resolve(id).toString(),
                "--secret",
                "process crash test secret",
                "--admin-token",
                ADMIN_TOKEN,
                "--tick-ms",
                "10",
                "--snapshot-every",
                "200"));
    args.addAll(extraArgs);
    Path jar = jars.get(id);
    Process proc = jar == null ? main(logFile(id), args) : jar(jar, logFile(id), args);
    procs.put(id, proc);
    return proc;
  }

  /** Stops a node as a service manager would: SIGTERM, then a wait of up to 30 s for it to exit. */
  void stop(String id) throws InterruptedException {
    Process p = procs.get(id);
    p.destroy();
    if (!p.waitFor(30, java.util.concurrent.TimeUnit.SECONDS)) {
      p.destroyForcibly().waitFor();
      throw new AssertionError(id + " did not exit within 30 s of SIGTERM");
    }
  }

  /** Kills a node with SIGKILL and waits for it to exit. */
  void kill(String id) throws InterruptedException {
    procs.get(id).destroyForcibly().waitFor();
  }

  /** The body of a GET on a node's {@code path}, or empty if the node does not answer. */
  Optional<String> get(String id, String path) throws InterruptedException {
    try {
      HttpResponse<String> r =
          http.send(
              HttpRequest.newBuilder(url(id).resolve(path)).timeout(Duration.ofSeconds(2)).build(),
              HttpResponse.BodyHandlers.ofString());
      return r.statusCode() == 200 ? Optional.of(r.body()) : Optional.empty();
    } catch (IOException e) {
      return Optional.empty();
    }
  }

  Path logFile(String id) {
    return root.resolve(id + ".log");
  }

  String log(String id) throws IOException {
    return Files.readString(logFile(id), StandardCharsets.UTF_8);
  }

  /** Every node's log, each under a header, for a failure message. */
  String logs() {
    StringBuilder b = new StringBuilder();
    for (String id : ports.keySet()) {
      b.append("\n--- ").append(id).append(" ---\n");
      try {
        b.append(log(id));
      } catch (IOException e) {
        b.append("(no log: ").append(e.getMessage()).append(")\n");
      }
    }
    return b.toString();
  }

  URI url(String id) {
    return URI.create("http://127.0.0.1:" + ports.get(id)[1]);
  }

  List<URI> endpoints() {
    return ports.keySet().stream().map(this::url).toList();
  }

  KeelClient client() {
    return new KeelClient(
        new KeelClient.Options(
            endpoints(), Optional.empty(), Duration.ofSeconds(1), Duration.ofSeconds(30)));
  }

  /** A node's role and term from its status endpoint; empty if it does not answer. */
  record Status(String role, long term) {}

  Optional<Status> status(String id) throws InterruptedException {
    if (!procs.containsKey(id) || !procs.get(id).isAlive()) {
      return Optional.empty();
    }
    try {
      String body =
          http.send(
                  HttpRequest.newBuilder(url(id).resolve("/v1/status"))
                      .timeout(Duration.ofMillis(500))
                      .build(),
                  HttpResponse.BodyHandlers.ofString())
              .body();
      Matcher r = ROLE.matcher(body);
      Matcher t = TERM.matcher(body);
      if (!r.find() || !t.find()) {
        return Optional.empty();
      }
      return Optional.of(new Status(r.group(1), Long.parseLong(t.group(1))));
    } catch (IOException e) {
      return Optional.empty();
    }
  }

  /** Waits for a live node, other than those in {@code not}, that reports itself leader. */
  String leader(String... not) throws InterruptedException {
    List<String> skip = List.of(not);
    long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
    while (System.nanoTime() < deadline) {
      for (String id : procs.keySet()) {
        if (skip.contains(id)) {
          continue;
        }
        Optional<Status> s = status(id);
        if (s.isPresent() && s.get().role().equals("leader")) {
          return id;
        }
      }
      Thread.sleep(20);
    }
    throw new AssertionError("no leader");
  }

  /** POST /v1/leader on {@code node}, with {@code to} if it is not null. */
  HttpResponse<String> transfer(String node, String to) throws IOException, InterruptedException {
    String q = to == null ? "" : "?to=" + to;
    return http.send(
        HttpRequest.newBuilder(url(node).resolve("/v1/leader" + q))
            .header("Authorization", "Bearer " + ADMIN_TOKEN)
            .timeout(Duration.ofSeconds(10))
            .POST(HttpRequest.BodyPublishers.noBody())
            .build(),
        HttpResponse.BodyHandlers.ofString());
  }

  @Override
  public void close() {
    procs.values().forEach(Process::destroyForcibly);
    for (Process p : procs.values()) {
      try {
        p.waitFor();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
    http.close();
  }
}
