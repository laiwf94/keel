package io.github.laiwf94.keel.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * With 200 keep-alive connections idle, the JDK server by default closes each further connection as
 * soon as it answers on it, without saying so, and a client that sends its next request straight
 * away gets no answer (#95). keel raises the limit.
 *
 * <p>The JDK reads the limit once, when the first server in the JVM is made, and other tests make
 * plain JDK servers, so each case runs in a JVM of its own.
 */
class IdleConnectionsTest {
  static final int IDLE = 250;
  static final int BUSY = 40;
  static final int REQUESTS_EACH = 50;

  /** Exit status of {@link #main} when some requests got no answer. */
  static final int UNANSWERED = 3;

  @Test
  void aConnectionReusedAtOnceWhileManyAreIdleGetsItsAnswer() throws Exception {
    Run r = runInNewJvm(List.of());
    assertEquals(0, r.exit(), r.output());
    assertTrue(r.output().contains("limit " + HttpApi.MAX_IDLE_CONNECTIONS), r.output());
  }

  /** The JDK's own limit, which an operator can still set, fails the same run: the test bites. */
  @Test
  void withTheJdkLimitOfTwoHundredSomeRequestsGetNoAnswer() throws Exception {
    Run r = runInNewJvm(List.of("-D" + HttpApi.MAX_IDLE_CONNECTIONS_PROPERTY + "=200"));
    assertEquals(UNANSWERED, r.exit(), r.output());
    assertTrue(r.output().contains("header parser received no bytes"), r.output());
  }

  record Run(int exit, String output) {}

  static Run runInNewJvm(List<String> jvmArgs) throws Exception {
    List<String> cmd = new ArrayList<>();
    cmd.add(ProcessHandle.current().info().command().orElse("java"));
    cmd.addAll(jvmArgs);
    cmd.addAll(
        List.of("-cp", System.getProperty("java.class.path"), IdleConnectionsTest.class.getName()));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    byte[] out = p.getInputStream().readAllBytes();
    assertTrue(p.waitFor(60, TimeUnit.SECONDS), "the run finishes");
    return new Run(p.exitValue(), new String(out, StandardCharsets.UTF_8));
  }

  /**
   * Holds 250 connections idle from one client, then sends 40 x 50 requests back to back from
   * another. Prints the limit in force and any request that got no answer; exits 0 if all were
   * answered and {@link #UNANSWERED} otherwise.
   */
  public static void main(String[] args) throws Exception {
    HttpServer server =
        HttpApi.newServer(new InetSocketAddress(LocalCluster.LOOPBACK, 0), Optional.empty(), 1024);
    System.out.println("limit " + System.getProperty(HttpApi.MAX_IDLE_CONNECTIONS_PROPERTY));
    AtomicReference<CountDownLatch> together = new AtomicReference<>(new CountDownLatch(IDLE));
    server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
    server.createContext(
        "/",
        ex -> {
          ex.getRequestBody().readAllBytes();
          if (ex.getRequestURI().getPath().equals("/hold")) {
            // Hold the first requests until all are in, so each has a connection of its own.
            CountDownLatch all = together.get();
            all.countDown();
            try {
              all.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          }
          byte[] body = "ok".getBytes(StandardCharsets.UTF_8);
          ex.sendResponseHeaders(200, body.length);
          try (OutputStream o = ex.getResponseBody()) {
            o.write(body);
          }
        });
    server.start();
    String base = "http://127.0.0.1:" + server.getAddress().getPort();
    List<String> failed = new ArrayList<>();
    // Two clients, so the busy writers cannot take over the idle connections.
    try (HttpClient idle = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
        HttpClient busy = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
      List<Future<Integer>> held = new ArrayList<>();
      for (int i = 0; i < IDLE; i++) {
        held.add(pool.submit(() -> send(idle, base + "/hold")));
      }
      for (Future<Integer> f : held) {
        if (f.get() != 200) {
          throw new IllegalStateException("a held request failed");
        }
      }
      // 250 connections are idle now. Writers that send each request as soon as the last one is
      // answered, as a pipelined client does, must get every answer.
      List<Future<List<String>>> writers = new ArrayList<>();
      for (int i = 0; i < BUSY; i++) {
        writers.add(
            pool.submit(
                () -> {
                  List<String> lost = new ArrayList<>();
                  for (int n = 0; n < REQUESTS_EACH; n++) {
                    try {
                      if (send(busy, base + "/busy") != 200) {
                        lost.add("not 200");
                      }
                    } catch (IOException e) {
                      lost.add(e.toString());
                    }
                  }
                  return lost;
                }));
      }
      for (Future<List<String>> f : writers) {
        try {
          failed.addAll(f.get());
        } catch (ExecutionException e) {
          failed.add(String.valueOf(e.getCause()));
        }
      }
    } finally {
      server.stop(0);
    }
    System.out.println(
        failed.size()
            + " of "
            + BUSY * REQUESTS_EACH
            + " requests got no answer"
            + failed.stream().limit(1).map(f -> ", e.g. " + f).findFirst().orElse(""));
    System.exit(failed.isEmpty() ? 0 : UNANSWERED);
  }

  static int send(HttpClient http, String url) throws IOException, InterruptedException {
    return http.send(
            HttpRequest.newBuilder(URI.create(url))
                .PUT(HttpRequest.BodyPublishers.ofString("v"))
                .build(),
            HttpResponse.BodyHandlers.discarding())
        .statusCode();
  }
}
