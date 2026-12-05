package io.github.laiwf94.keel.net;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.raft.Configuration;
import io.github.laiwf94.keel.raft.Member;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;

class ClusterIdTest {
  static final byte[] SECRET = "correct horse battery staple".getBytes(StandardCharsets.UTF_8);
  static final Configuration ABC =
      Configuration.ofVoters(
          List.of(
              new Member("a", "a:7000", "a:8080", true),
              new Member("b", "b:7000", "b:8080", true),
              new Member("c", "c:7000", "c:8080", true)));

  @Test
  void foundingNodesDeriveTheSameIdWhateverTheOrderOfMembers() {
    String id = ClusterId.derive("keel", ABC, SECRET);
    assertTrue(id.matches("[0-9a-f]{" + ClusterId.DERIVED_CHARS + "}"), id);
    List<Member> reversed = new ArrayList<>(ABC.members());
    java.util.Collections.reverse(reversed);
    assertEquals(id, ClusterId.derive("keel", new Configuration(reversed), SECRET));
    assertEquals(id, ClusterId.validate(id));
  }

  @Test
  void clustersThatDifferInNameMembersOrSecretGetDifferentIds() {
    String id = ClusterId.derive("keel", ABC, SECRET);
    assertNotEquals(id, ClusterId.derive("other", ABC, SECRET));
    assertNotEquals(
        id,
        ClusterId.derive(
            "keel",
            Configuration.ofVoters(
                List.of(
                    new Member("a", "a:7000", "a:8080", true),
                    new Member("b", "b:7000", "b:8080", true),
                    new Member("c", "c:7001", "c:8080", true))),
            SECRET));
    assertNotEquals(
        id,
        ClusterId.derive(
            "keel", ABC, "another sixteen byte secret".getBytes(StandardCharsets.UTF_8)));
    assertThrows(
        IllegalArgumentException.class,
        () -> ClusterId.derive("keel", Configuration.EMPTY, SECRET));
  }

  @Test
  void idsAreShortPlainTokens() {
    assertEquals("c1", ClusterId.validate("c1"));
    assertEquals("a".repeat(64), ClusterId.validate("a".repeat(64)));
    for (String bad : new String[] {"", "a".repeat(65), "has space", "slash/", "é"}) {
      assertThrows(IllegalArgumentException.class, () -> ClusterId.validate(bad), bad);
    }
    assertThrows(IllegalArgumentException.class, () -> ClusterId.validate(null));
    assertThrows(IllegalArgumentException.class, () -> ClusterId.of("bad id"));
  }

  @Test
  void aBoundNodeTalksOnlyToItsOwnClusterOrUnboundNodes() throws IOException {
    ClusterId c = ClusterId.of("c1");
    assertEquals(Optional.of("c1"), c.get());
    assertTrue(c.compatible("c1"));
    assertTrue(c.compatible(""));
    assertFalse(c.compatible("c2"));
    c.adopt("c1");
    c.adopt("");
    ClusterId.ClusterMismatchException e =
        assertThrows(ClusterId.ClusterMismatchException.class, () -> c.adopt("c2"));
    assertTrue(e.getMessage().contains("cluster c2, this node to c1"), e.getMessage());
    assertEquals("c1", c.toString());
  }

  @Test
  void anUnboundNodeStoresTheFirstIdItAdoptsAndThenIsBound() throws IOException {
    List<String> stored = new CopyOnWriteArrayList<>();
    ClusterId c = ClusterId.of(Optional.empty(), stored::add);
    assertEquals(Optional.empty(), c.get());
    assertEquals("", c.wire());
    assertEquals("(unbound)", c.toString());
    assertTrue(c.compatible("anything"));
    c.adopt("");
    assertTrue(stored.isEmpty(), "an unbound peer gives nothing to adopt");
    c.adopt("c1");
    c.adopt("c1");
    assertEquals(List.of("c1"), stored);
    assertEquals(Optional.of("c1"), c.get());
    assertThrows(ClusterId.ClusterMismatchException.class, () -> c.adopt("c2"));
    assertEquals(List.of("c1"), stored);
  }

  @Test
  void anIdThatCannotBeStoredIsNotAdopted() throws IOException {
    List<String> stored = new CopyOnWriteArrayList<>();
    boolean[] fail = {true};
    ClusterId c =
        ClusterId.of(
            Optional.empty(),
            id -> {
              if (fail[0]) {
                throw new IOException("disk full");
              }
              stored.add(id);
            });
    assertThrows(IOException.class, () -> c.adopt("c1"));
    assertEquals(Optional.empty(), c.get());
    fail[0] = false;
    c.adopt("c2");
    assertEquals(List.of("c2"), stored);
  }

  @Test
  void aMalformedIdFromAPeerIsRefused() {
    List<String> stored = new CopyOnWriteArrayList<>();
    ClusterId c = ClusterId.of(Optional.empty(), stored::add);
    assertThrows(Handshake.AuthenticationException.class, () -> c.adopt("bad id"));
    assertTrue(stored.isEmpty());
    assertEquals(Optional.empty(), c.get());
  }

  @Test
  void concurrentHandshakesBindOnce() throws Exception {
    List<String> stored = new CopyOnWriteArrayList<>();
    ClusterId c = ClusterId.of(Optional.empty(), stored::add);
    List<Thread> threads = new ArrayList<>();
    List<Throwable> failures = new CopyOnWriteArrayList<>();
    for (int i = 0; i < 16; i++) {
      String id = i % 2 == 0 ? "c1" : "c2";
      threads.add(
          Thread.ofVirtual()
              .start(
                  () -> {
                    try {
                      c.adopt(id);
                    } catch (IOException e) {
                      failures.add(e);
                    }
                  }));
    }
    for (Thread t : threads) {
      t.join();
    }
    assertEquals(1, stored.size());
    String winner = stored.get(0);
    assertEquals(Optional.of(winner), c.get());
    // Every handshake for the other cluster failed; none for the winner did.
    assertEquals(8, failures.size());
    failures.forEach(f -> assertTrue(f instanceof ClusterId.ClusterMismatchException));
  }
}
