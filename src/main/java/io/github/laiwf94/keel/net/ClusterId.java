package io.github.laiwf94.keel.net;

import io.github.laiwf94.keel.codec.ByteWriter;
import io.github.laiwf94.keel.raft.Configuration;
import io.github.laiwf94.keel.raft.Member;
import java.io.IOException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Optional;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Pattern;

/**
 * The cluster a node belongs to, as the peer handshake sees it. Two nodes that both know their
 * cluster id talk only if the ids are equal.
 *
 * <p>A founding node knows its id from the start: it is {@linkplain #derive derived} at bootstrap
 * and stored with the node's data. A node that will join a running cluster may start without one;
 * it then takes the id of the first peer that completes a handshake with it, and {@link Binder}
 * stores it before the handshake finishes, so the node never acknowledges anything before its id is
 * durable. From then on it is bound for good.
 */
public final class ClusterId {
  /** The length of a derived id: 16 bytes as hex. */
  public static final int DERIVED_CHARS = 32;

  private static final Pattern FORMAT = Pattern.compile("[A-Za-z0-9._-]{1,64}");

  /** Stores an id the node adopts; it must be durable when this returns. */
  @FunctionalInterface
  public interface Binder {
    void bind(String id) throws IOException;
  }

  private final ReentrantLock lock = new ReentrantLock();
  private final Binder binder;
  private volatile String id;

  private ClusterId(String id, Binder binder) {
    this.id = id;
    this.binder = binder;
  }

  /** A node bound to {@code id}. */
  public static ClusterId of(String id) {
    return new ClusterId(validate(id), x -> {});
  }

  /**
   * A node bound to {@code id} if it is present; otherwise unbound, adopting the first peer's id
   * through {@code binder}.
   */
  public static ClusterId of(Optional<String> id, Binder binder) {
    return new ClusterId(id.map(ClusterId::validate).orElse(""), binder);
  }

  /** The id, or empty while the node does not know it yet. */
  public Optional<String> get() {
    String v = id;
    return v.isEmpty() ? Optional.empty() : Optional.of(v);
  }

  /** The id as the handshake sends it: empty while unbound. */
  String wire() {
    return id;
  }

  /**
   * Whether a peer that reports {@code peer} (empty if it does not know its id) may talk to this
   * node: yes unless both know their ids and they differ.
   */
  boolean compatible(String peer) {
    String v = id;
    return v.isEmpty() || peer.isEmpty() || v.equals(peer);
  }

  /**
   * Called once a peer reporting {@code peer} has proved it knows the cluster secret. An unbound
   * node adopts a known id and stores it.
   *
   * @throws ClusterMismatchException if the node is bound, or became bound meanwhile, to another id
   * @throws IOException if the id cannot be stored; the node stays unbound
   */
  void adopt(String peer) throws IOException {
    if (peer.isEmpty() || peer.equals(id)) {
      return;
    }
    lock.lock();
    try {
      if (id.isEmpty()) {
        if (!FORMAT.matcher(peer).matches()) {
          throw new Handshake.AuthenticationException("malformed cluster id from peer");
        }
        binder.bind(peer);
        id = peer;
      } else if (!id.equals(peer)) {
        throw new ClusterMismatchException(peer, id);
      }
    } finally {
      lock.unlock();
    }
  }

  /**
   * The id a founding node generates at bootstrap: an HMAC under the cluster secret of the cluster
   * name and the initial configuration. Every founding node starts with the same name, members and
   * secret, so they generate the same id without talking; two clusters that differ in any of them
   * get different ids. The id is a MAC, so it tells nothing about the secret, and it is computed
   * only once: later restarts read it from disk, so the secret can rotate.
   */
  public static String derive(String name, Configuration initial, byte[] secret) {
    if (initial.isEmpty()) {
      throw new IllegalArgumentException("only a founding node derives a cluster id");
    }
    ByteWriter w = new ByteWriter().writeString(name).writeInt(initial.members().size());
    for (Member m : initial.members()) {
      w.writeString(m.id())
          .writeString(m.peerAddress())
          .writeString(m.clientAddress())
          .writeBoolean(m.voter());
    }
    byte[] mac = Handshake.hmac(secret, "keel-cluster-id", w.toByteArray());
    return HexFormat.of().formatHex(Arrays.copyOf(mac, DERIVED_CHARS / 2));
  }

  /**
   * Checks the form of a cluster id: 1 to 64 letters, digits, dots, dashes or underscores.
   *
   * @throws IllegalArgumentException if it is malformed
   */
  public static String validate(String id) {
    if (id == null || !FORMAT.matcher(id).matches()) {
      throw new IllegalArgumentException(
          "a cluster id is 1 to 64 letters, digits, '.', '-' or '_': " + id);
    }
    return id;
  }

  @Override
  public String toString() {
    return id.isEmpty() ? "(unbound)" : id;
  }

  /** A peer belongs to another cluster. */
  static final class ClusterMismatchException extends Handshake.AuthenticationException {
    private static final long serialVersionUID = 1L;

    ClusterMismatchException(String peer, String self) {
      super("peer belongs to cluster " + peer + ", this node to " + self);
    }
  }
}
