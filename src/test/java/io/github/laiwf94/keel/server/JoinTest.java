package io.github.laiwf94.keel.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.client.KeelClient;
import io.github.laiwf94.keel.net.ClusterId;
import io.github.laiwf94.keel.raft.Configuration;
import io.github.laiwf94.keel.raft.Feature;
import io.github.laiwf94.keel.raft.Member;
import io.github.laiwf94.keel.raft.RaftNode;
import java.io.IOException;
import java.io.PrintStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Single-node bootstrap and {@code POST /v1/join} on real servers. */
class JoinTest {
  static final String ADMIN = "the admin token";

  @TempDir Path tmp;

  private static LocalCluster cluster(Path root, int n) throws IOException {
    LocalCluster c = new LocalCluster(root, n);
    c.adminToken = Optional.of(ADMIN);
    return c;
  }

  /** The configuration of {@code id} alone, as {@code --bootstrap} makes it. */
  private static Configuration alone(LocalCluster c, String id) {
    return new Configuration(List.of(c.config.member(id).orElseThrow()));
  }

  private static KeelServer start(LocalCluster c, String id, Configuration initial)
      throws IOException {
    KeelServer s =
        KeelServer.start(
            c.configFor(id, initial),
            new PrintStream(c.logs, true, StandardCharsets.UTF_8),
            () -> {});
    c.servers.put(id, s);
    return s;
  }

  /** Starts {@code id} with an empty directory, joining through {@code via} with {@code token}. */
  private static KeelServer startJoining(LocalCluster c, String id, String token, String... via)
      throws IOException {
    Member m = c.config.member(id).orElseThrow();
    List<URI> endpoints = new ArrayList<>();
    for (String v : via) {
      endpoints.add(URI.create(c.url(v)));
    }
    c.joins.put(
        id,
        new KeelServer.Join(
            endpoints, m.peerAddress(), m.clientAddress(), token, Optional.empty()));
    return start(c, id, Configuration.EMPTY);
  }

  private static String joined(LocalCluster c, KeelServer s) throws Exception {
    try {
      return s.joiner().orElseThrow().result().get(30, TimeUnit.SECONDS);
    } catch (java.util.concurrent.TimeoutException e) {
      throw new AssertionError("no answer to the join; logs:\n" + logTail(c), e);
    }
  }

  private static String logTail(LocalCluster c) {
    String all = c.logs.toString(StandardCharsets.UTF_8);
    return all.substring(Math.max(0, all.length() - 20_000));
  }

  private static KeelClient client(LocalCluster c, String... ids) {
    List<URI> endpoints = new ArrayList<>();
    for (String id : ids) {
      endpoints.add(URI.create(c.url(id)));
    }
    return new KeelClient(
        new KeelClient.Options(
            endpoints, Optional.empty(), Duration.ofSeconds(3), Duration.ofSeconds(20)));
  }

  private static HttpResponse<String> post(LocalCluster c, String at, String query, String token)
      throws IOException, InterruptedException {
    HttpRequest.Builder b =
        HttpRequest.newBuilder(URI.create(c.url(at) + "/v1/join" + query))
            .POST(HttpRequest.BodyPublishers.noBody());
    if (token != null) {
      b.header("Authorization", "Bearer " + token);
    }
    try (HttpClient http = HttpClient.newHttpClient()) {
      return http.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }
  }

  private static String query(Member m) {
    return "?id=" + m.id() + "&peer=" + m.peerAddress() + "&client=" + m.clientAddress();
  }

  @Test
  void aSingleNodeBootstrapsAndTwoNodesJoinItAtOnce() throws Exception {
    try (LocalCluster c = cluster(tmp, 3)) {
      KeelServer n1 = start(c, "n1", alone(c, "n1"));
      c.awaitLeader();
      try (KeelClient k = client(c, "n1")) {
        for (int i = 0; i < 40; i++) {
          k.put("before/" + i, ("v" + i).getBytes(StandardCharsets.UTF_8));
        }
      }
      // Neither joiner was given a member list. They start together, so one join waits for the
      // other's change to commit; n3 asks n2 first, which knows no leader yet and sends it on.
      KeelServer n2 = startJoining(c, "n2", ADMIN, "n1");
      KeelServer n3 = startJoining(c, "n3", ADMIN, "n2", "n1");
      assertEquals("joined", joined(c, n2));
      assertEquals("joined", joined(c, n3));

      Configuration config = n1.loop().status().config();
      assertEquals(List.of("n1", "n2", "n3"), config.voterIds());
      assertEquals(c.config.member("n3"), config.member("n3"), "the addresses n3 gave");
      String id = ClusterId.derive("test", alone(c, "n1"), ClusterIdentityTest.SECRET);
      for (KeelServer s : List.of(n1, n2, n3)) {
        assertEquals(Optional.of(id), s.transport().clusterId());
        assertEquals(0, s.transport().clusterMismatchCount());
      }

      // Asking again changes nothing and answers at once; a follower sends the caller on.
      Member m3 = config.member("n3").orElseThrow();
      HttpResponse<String> again = post(c, "n1", query(m3), ADMIN);
      assertEquals(200, again.statusCode(), again.body());
      assertTrue(again.body().contains("\"id\":\"n3\",\"voter\":true"), again.body());
      assertTrue(again.body().contains("\"cluster_id\":\"" + id + "\""), again.body());
      assertEquals(config, n1.loop().status().config());
      HttpResponse<String> moved = post(c, "n2", query(m3), ADMIN);
      assertEquals(307, moved.statusCode(), moved.body());
      assertEquals(
          c.url("n1") + "/v1/join" + query(m3),
          moved.headers().firstValue("Location").orElseThrow());

      try (KeelClient k = client(c, "n1")) {
        for (int i = 0; i < 40; i++) {
          k.put("after/" + i, ("w" + i).getBytes(StandardCharsets.UTF_8));
        }
      }
      // The joiners vote: without the founder they elect a leader and serve every write.
      c.stop("n1");
      KeelServer leader = c.awaitLeader();
      assertTrue(List.of("n2", "n3").contains(leader.loop().status().id()));
      try (KeelClient k = client(c, "n2", "n3")) {
        for (int i = 0; i < 40; i++) {
          assertEquals("v" + i, k.get("before/" + i, "linearizable").orElseThrow().text());
          assertEquals("w" + i, k.get("after/" + i, "linearizable").orElseThrow().text());
        }
      }
    }
  }

  @Test
  void joinIsSafeToRepeatAndChecksItsInput() throws Exception {
    try (LocalCluster c = cluster(tmp, 1)) {
      c.requestTimeout = Duration.ofMillis(500);
      KeelServer n1 = start(c, "n1", alone(c, "n1"));
      c.awaitLeader();
      Member self = c.config.member("n1").orElseThrow();

      HttpResponse<String> r = post(c, "n1", query(self), ADMIN);
      assertEquals(200, r.statusCode(), r.body());
      assertTrue(r.body().contains("\"voter\":true"), r.body());

      r = post(c, "n1", "?id=n1&peer=127.0.0.1:1&client=127.0.0.1:2", ADMIN);
      assertEquals(409, r.statusCode(), r.body());
      assertTrue(r.body().contains("a new server needs a new id"), r.body());
      assertEquals(401, post(c, "n1", query(self), null).statusCode());
      assertEquals(401, post(c, "n1", query(self), "not the token").statusCode());
      assertEquals(400, post(c, "n1", "?id=bad%20id&peer=a:1&client=b:2", ADMIN).statusCode());
      assertEquals(400, post(c, "n1", "?id=n9&peer=a:1", ADMIN).statusCode());
      try (HttpClient http = HttpClient.newHttpClient()) {
        HttpResponse<String> get =
            http.send(
                HttpRequest.newBuilder(URI.create(c.url("n1") + "/v1/join"))
                    .header("Authorization", "Bearer " + ADMIN)
                    .build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(405, get.statusCode());
      }

      // A server nobody can reach is added as a learner and never promoted: the answer comes after
      // the request timeout, says what it waits for, and a repeat does not add it twice.
      String n9 = "?id=n9&peer=127.0.0.1:1&client=127.0.0.1:2";
      for (int i = 0; i < 2; i++) {
        r = post(c, "n1", n9, ADMIN);
        assertEquals(202, r.statusCode(), r.body());
        assertTrue(r.body().contains("\"id\":\"n9\",\"voter\":false"), r.body());
        assertTrue(r.body().contains("\"waiting_for\":\"it to catch up"), r.body());
        assertEquals("1", r.headers().firstValue("Retry-After").orElseThrow());
      }
      Configuration config = n1.loop().status().config();
      assertEquals(List.of("n1"), config.voterIds());
      assertEquals(List.of("n1", "n9"), config.ids());
      assertEquals(
          io.github.laiwf94.keel.replica.Outcome.Applied.class,
          n1.loop().removeServer("n9").get(5, TimeUnit.SECONDS).getClass());
    }
  }

  /** Waits until {@code id} has applied the cluster's raise to feature version {@code v}. */
  private static void awaitFeatureVersion(LocalCluster c, String id, int v) throws Exception {
    String want = "\"feature_version\":" + v + ",";
    String last = "";
    try (HttpClient http = HttpClient.newHttpClient()) {
      for (int i = 0; i < 100; i++) {
        last =
            http.send(
                    HttpRequest.newBuilder(URI.create(c.url(id) + "/v1/status")).build(),
                    HttpResponse.BodyHandlers.ofString())
                .body();
        if (last.contains(want)) {
          return;
        }
        Thread.sleep(50);
      }
    }
    throw new AssertionError(id + " never reached feature version " + v + ": " + last);
  }

  @Test
  void aServerBelowTheClustersFeatureVersionCannotJoin() throws Exception {
    try (LocalCluster c = cluster(tmp, 3)) {
      c.requestTimeout = Duration.ofMillis(500);
      KeelServer n1 = start(c, "n1", alone(c, "n1"));
      c.awaitLeader();
      awaitFeatureVersion(c, "n1", Feature.LATEST);

      // A server of a release from before feature versions sends no version, and counts as 1.
      String n9 = "?id=n9&peer=127.0.0.1:1&client=127.0.0.1:2";
      String refused =
          "the cluster is at feature version "
              + Feature.LATEST
              + " and n9 supports versions up to 1; start it with a release that supports version "
              + Feature.LATEST;
      for (String q : List.of(n9, n9 + "&max_feature_version=1")) {
        HttpResponse<String> r = post(c, "n1", q, ADMIN);
        assertEquals(409, r.statusCode(), r.body());
        assertTrue(r.body().contains(refused), r.body());
      }
      for (String bad : List.of("0", "-1", "two")) {
        HttpResponse<String> r = post(c, "n1", n9 + "&max_feature_version=" + bad, ADMIN);
        assertEquals(400, r.statusCode(), r.body());
      }
      assertEquals(List.of("n1"), n1.loop().status().config().ids());
      // A server that supports the cluster's version is added, and waits to catch up.
      HttpResponse<String> r = post(c, "n1", n9 + "&max_feature_version=" + Feature.LATEST, ADMIN);
      assertEquals(202, r.statusCode(), r.body());
      assertEquals(List.of("n1", "n9"), n1.loop().status().config().ids());
      assertEquals(
          io.github.laiwf94.keel.replica.Outcome.Applied.class,
          n1.loop().removeServer("n9").get(5, TimeUnit.SECONDS).getClass());

      // A node held below the cluster's version by --max-feature-version is turned away and stays
      // out; one of this release joins.
      c.maxFeatures.put("n2", 1);
      KeelServer n2 = startJoining(c, "n2", ADMIN, "n1");
      String answer = joined(c, n2);
      assertTrue(answer.startsWith("refused: "), answer);
      assertTrue(answer.contains("and n2 supports versions up to 1"), answer);
      assertEquals(List.of("n1"), n1.loop().status().config().ids());
      KeelServer n3 = startJoining(c, "n3", ADMIN, "n1");
      assertEquals("joined", joined(c, n3));
      assertEquals(List.of("n1", "n3"), n1.loop().status().config().voterIds());
      assertEquals(RaftNode.Role.FOLLOWER, n2.loop().status().role());
    }
  }

  @Test
  void aJoinerWaitsForTheClusterAndOneWithTheWrongTokenStops() throws Exception {
    try (LocalCluster c = cluster(tmp, 3)) {
      // n2 starts first and keeps asking until n1 is up.
      KeelServer n2 = startJoining(c, "n2", ADMIN, "n1");
      Thread.sleep(300);
      assertFalse(n2.joiner().orElseThrow().result().isDone());
      KeelServer n1 = start(c, "n1", alone(c, "n1"));
      assertEquals("joined", joined(c, n2));

      KeelServer n3 = startJoining(c, "n3", "not the admin token", "n1");
      String refused = joined(c, n3);
      assertTrue(refused.startsWith("refused: "), refused);
      assertTrue(c.logs.toString(StandardCharsets.UTF_8).contains("join_refused"));
      assertEquals(List.of("n1", "n2"), n1.loop().status().config().ids());
      assertEquals(RaftNode.Role.FOLLOWER, n3.loop().status().role());

      // A node that joined does not ask again after a restart: its directory says it votes.
      c.stop("n2");
      KeelServer back = start(c, "n2", Configuration.EMPTY);
      assertTrue(back.joiner().isEmpty());
      assertEquals(List.of("n1", "n2"), back.loop().status().config().voterIds());
    }
  }

  @Test
  void onlyANodeThatDoesNotVoteYetJoins() {
    Member a = new Member("a", "h:1", "h:2", true);
    Member b = new Member("b", "h:3", "h:4", false);
    Configuration ab = new Configuration(List.of(a, b));
    assertTrue(Joiner.needed("b", Configuration.EMPTY), "an empty directory");
    assertTrue(Joiner.needed("b", ab), "a learner that stopped before its promotion");
    assertFalse(Joiner.needed("a", ab), "a voter");
    assertFalse(Joiner.needed("c", ab), "a node that was removed stays out");
  }

  @Test
  void anAnswerGivesTheVoteAndThePeersAddresses() {
    Joiner.Answer a =
        Joiner.parse(
            "n2",
            "{\"id\":\"n2\",\"voter\":false,\"waiting_for\":\"x\",\"members\":["
                + "{\"id\":\"n1\",\"peer\":\"h:1\",\"client\":\"h:2\",\"voter\":true},"
                + "{\"id\":\"n2\",\"peer\":\"h:3\",\"client\":\"h:4\",\"voter\":false},"
                + "{\"id\":7}]}");
    assertFalse(a.voter(), "the member list's voter fields are not this node's");
    assertEquals(java.util.Map.of("n1", "h:1", "n2", "h:3"), a.peers());
    assertTrue(Joiner.parse("n2", "{\"id\":\"n2\",\"voter\":true}").voter());
    for (String bad : List.of("{\"id\":\"n3\",\"voter\":true}", "[]", "{", "not json")) {
      org.junit.jupiter.api.Assertions.assertThrows(
          io.github.laiwf94.keel.codec.CodecException.class, () -> Joiner.parse("n2", bad), bad);
    }
  }
}
