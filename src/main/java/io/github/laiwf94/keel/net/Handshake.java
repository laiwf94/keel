package io.github.laiwf94.keel.net;

import io.github.laiwf94.keel.codec.ByteReader;
import io.github.laiwf94.keel.codec.ByteWriter;
import io.github.laiwf94.keel.raft.Member;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * Mutual challenge-response authentication between peers that share a cluster secret, followed by a
 * per-connection key for authenticating every frame.
 *
 * <pre>
 * dialer   -> listener : magic, version, dialer's cluster id, dialer id, listener id it
 *                        expects, ids of the dialer's secrets in order of preference, nonce_d
 * listener -> dialer   : listener id, listener's cluster id, chosen secret id, nonce_l,
 *                        HMAC(secret, "keel-listener" | transcript)
 * dialer   -> listener : HMAC(secret, "keel-dialer" | transcript)
 * key = HMAC(secret, "keel-session" | transcript)
 * transcript = cluster ids | node ids | offered secret ids | chosen secret id | nonces
 * </pre>
 *
 * Each side proves it knows the secret over the other side's fresh nonce, so a recorded handshake
 * cannot be replayed, and the distinct labels stop one side's proof from being reflected back as
 * the other's. Traffic is authenticated, not encrypted.
 *
 * <p>A node holds one or two secrets: its current one and, while the cluster secret is being
 * rotated, the next one. The dialer offers the ids of both, current first, and the listener picks
 * the first one it also holds, so two nodes talk as long as they share either secret. A secret's id
 * is a truncated HMAC of a fixed label under the secret, which tells nothing about the secret that
 * the proofs do not already. The offered and chosen ids are part of the transcript, so a party in
 * the middle cannot strip the preferred secret without breaking both proofs.
 *
 * <p>Each side sends its {@linkplain ClusterId cluster id}, or an empty one if it does not know it
 * yet. If both know theirs and they differ, the listener refuses the dialer before replying and the
 * dialer refuses a reply from another cluster. A side that does not know its id adopts the other's
 * once the other has proved it knows the secret, and stores it before it sends or accepts anything
 * more. The cluster ids are part of the transcript, so they cannot be changed in flight.
 */
final class Handshake {
  static final int MAGIC = 0x4b45454c; // "KEEL"
  static final int VERSION = 3;
  static final int NONCE_BYTES = 32;
  static final int SECRET_ID_BYTES = 8;
  static final int MAX_SECRETS = 2;
  static final int MIN_SECRET_BYTES = 16;
  static final int MAX_HANDSHAKE_BYTES = 512;

  /** The result of a successful handshake: who is on the other end and the frame key. */
  static final class Session {
    private final String peerId;
    private final byte[] key;
    private final int secretIndex;

    Session(String peerId, byte[] key, int secretIndex) {
      this.peerId = peerId;
      this.key = key;
      this.secretIndex = secretIndex;
    }

    /** Which of this node's secrets keys the session: 0 for the current one, 1 for the next. */
    int secretIndex() {
      return secretIndex;
    }

    String peerId() {
      return peerId;
    }

    byte[] key() {
      return key;
    }
  }

  private static final SecureRandom RANDOM = new SecureRandom();

  private Handshake() {}

  static Session dial(
      DataInputStream in,
      DataOutputStream out,
      String clusterId,
      String selfId,
      String expectedPeer,
      byte[] secret)
      throws IOException {
    return dial(in, out, ClusterId.of(clusterId), selfId, expectedPeer, List.of(secret));
  }

  /**
   * Dials with {@code secrets}, the current one first and then the next one during a rotation, and
   * returns the session keyed by the first of them the listener also holds.
   */
  static Session dial(
      DataInputStream in,
      DataOutputStream out,
      ClusterId clusterId,
      String selfId,
      String expectedPeer,
      List<byte[]> secrets)
      throws IOException {
    checkSecrets(secrets);
    String ownCluster = clusterId.wire();
    byte[] nonceD = nonce();
    List<byte[]> offered = ids(secrets);
    ByteWriter hello =
        new ByteWriter()
            .writeInt(MAGIC)
            .writeByte(VERSION)
            .writeString(ownCluster)
            .writeString(selfId)
            .writeString(expectedPeer)
            .writeByte(offered.size());
    offered.forEach(hello::writeRaw);
    writeFrame(out, hello.writeRaw(nonceD).toByteArray());
    ByteReader r = new ByteReader(readFrame(in));
    String peer = r.readString(64);
    String peerCluster = r.readString(64);
    byte[] chosen = readRaw(r, SECRET_ID_BYTES);
    byte[] nonceL = readRaw(r, NONCE_BYTES);
    byte[] proof = readRaw(r, 32);
    r.expectEnd();
    if (!peer.equals(expectedPeer)) {
      throw new AuthenticationException("expected " + expectedPeer + " but reached " + peer);
    }
    if (!clusterId.compatible(peerCluster)) {
      throw new ClusterId.ClusterMismatchException(peerCluster, ownCluster);
    }
    int index = indexOf(offered, chosen);
    if (index < 0) {
      throw new AuthenticationException(
          "listener " + peer + " chose a secret that was not offered");
    }
    byte[] secret = secrets.get(index);
    byte[] transcript =
        transcript(ownCluster, peerCluster, selfId, peer, offered, chosen, nonceD, nonceL);
    if (!MessageDigest.isEqual(proof, hmac(secret, "keel-listener", transcript))) {
      throw new AuthenticationException("listener " + peer + " does not know the cluster secret");
    }
    clusterId.adopt(peerCluster);
    writeFrame(out, hmac(secret, "keel-dialer", transcript));
    return new Session(peer, hmac(secret, "keel-session", transcript), index);
  }

  static Session accept(
      DataInputStream in, DataOutputStream out, String clusterId, String selfId, byte[] secret)
      throws IOException {
    return accept(in, out, ClusterId.of(clusterId), selfId, List.of(secret));
  }

  /**
   * Accepts a dialer that offers any of {@code secrets}; the first secret in the dialer's order of
   * preference that this node holds keys the session.
   */
  static Session accept(
      DataInputStream in,
      DataOutputStream out,
      ClusterId clusterId,
      String selfId,
      List<byte[]> secrets)
      throws IOException {
    checkSecrets(secrets);
    String ownCluster = clusterId.wire();
    ByteReader r = new ByteReader(readFrame(in));
    if (r.readInt() != MAGIC) {
      throw new AuthenticationException("not a keel peer");
    }
    int version = r.readByte();
    if (version != VERSION) {
      throw new AuthenticationException("unsupported protocol version " + version);
    }
    String cluster = r.readString(64);
    String dialer = r.readString(64);
    String target = r.readString(64);
    int count = r.readByte();
    if (count < 1 || count > MAX_SECRETS) {
      throw new AuthenticationException("peer offered " + count + " secrets");
    }
    List<byte[]> offered = new ArrayList<>(count);
    for (int i = 0; i < count; i++) {
      offered.add(readRaw(r, SECRET_ID_BYTES));
    }
    byte[] nonceD = readRaw(r, NONCE_BYTES);
    r.expectEnd();
    if (!clusterId.compatible(cluster)) {
      throw new ClusterId.ClusterMismatchException(cluster, ownCluster);
    }
    if (!target.equals(selfId)) {
      throw new AuthenticationException("peer expected " + target + ", this is " + selfId);
    }
    try {
      Member.validateId(dialer);
    } catch (IllegalArgumentException e) {
      throw new AuthenticationException("bad peer id");
    }
    List<byte[]> held = ids(secrets);
    byte[] secret = null;
    byte[] chosen = null;
    int index = -1;
    for (byte[] id : offered) {
      index = indexOf(held, id);
      if (index >= 0) {
        secret = secrets.get(index);
        chosen = id;
        break;
      }
    }
    if (secret == null) {
      throw new AuthenticationException("peer " + dialer + " shares no cluster secret");
    }
    byte[] nonceL = nonce();
    byte[] transcript =
        transcript(cluster, ownCluster, dialer, selfId, offered, chosen, nonceD, nonceL);
    writeFrame(
        out,
        new ByteWriter()
            .writeString(selfId)
            .writeString(ownCluster)
            .writeRaw(chosen)
            .writeRaw(nonceL)
            .writeRaw(hmac(secret, "keel-listener", transcript))
            .toByteArray());
    byte[] proof = readFrame(in);
    if (!MessageDigest.isEqual(proof, hmac(secret, "keel-dialer", transcript))) {
      throw new AuthenticationException("peer " + dialer + " does not know the cluster secret");
    }
    clusterId.adopt(cluster);
    return new Session(dialer, hmac(secret, "keel-session", transcript), index);
  }

  /**
   * Checks a node's secrets: one or two, each at least {@value #MIN_SECRET_BYTES} bytes, and not
   * the same secret twice.
   *
   * @throws IllegalArgumentException if they are unusable
   */
  static void checkSecrets(List<byte[]> secrets) {
    if (secrets.isEmpty() || secrets.size() > MAX_SECRETS) {
      throw new IllegalArgumentException("a node holds one or two cluster secrets");
    }
    for (byte[] s : secrets) {
      if (s.length < MIN_SECRET_BYTES) {
        throw new IllegalArgumentException(
            "the cluster secret must be at least " + MIN_SECRET_BYTES + " bytes");
      }
    }
    if (secrets.size() == 2 && MessageDigest.isEqual(secrets.get(0), secrets.get(1))) {
      throw new IllegalArgumentException("the next cluster secret is the same as the current one");
    }
  }

  /** The public id of a secret: the first bytes of an HMAC of a fixed label under it. */
  static byte[] secretId(byte[] secret) {
    return Arrays.copyOf(hmac(secret, "keel-secret-id", new byte[0]), SECRET_ID_BYTES);
  }

  private static List<byte[]> ids(List<byte[]> secrets) {
    List<byte[]> ids = new ArrayList<>(secrets.size());
    for (byte[] s : secrets) {
      ids.add(secretId(s));
    }
    return ids;
  }

  private static int indexOf(List<byte[]> ids, byte[] id) {
    for (int i = 0; i < ids.size(); i++) {
      if (MessageDigest.isEqual(ids.get(i), id)) {
        return i;
      }
    }
    return -1;
  }

  private static byte[] transcript(
      String dialerCluster,
      String listenerCluster,
      String dialer,
      String listener,
      List<byte[]> offered,
      byte[] chosen,
      byte[] nonceD,
      byte[] nonceL) {
    ByteWriter w =
        new ByteWriter()
            .writeString(dialerCluster)
            .writeString(listenerCluster)
            .writeString(dialer)
            .writeString(listener)
            .writeByte(offered.size());
    offered.forEach(w::writeRaw);
    return w.writeRaw(chosen).writeRaw(nonceD).writeRaw(nonceL).toByteArray();
  }

  private static byte[] nonce() {
    byte[] b = new byte[NONCE_BYTES];
    RANDOM.nextBytes(b);
    return b;
  }

  static byte[] hmac(byte[] key, String label, byte[] data) {
    try {
      Mac mac = Mac.getInstance("HmacSHA256");
      mac.init(new SecretKeySpec(key, "HmacSHA256"));
      mac.update(label.getBytes(StandardCharsets.US_ASCII));
      return mac.doFinal(data);
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException("HmacSHA256 is unavailable", e);
    }
  }

  private static byte[] readRaw(ByteReader r, int n) {
    byte[] b = new byte[n];
    for (int i = 0; i < n; i++) {
      b[i] = (byte) r.readByte();
    }
    return b;
  }

  private static void writeFrame(DataOutputStream out, byte[] payload) throws IOException {
    out.writeInt(payload.length);
    out.write(payload);
    out.flush();
  }

  private static byte[] readFrame(DataInputStream in) throws IOException {
    int len = in.readInt();
    if (len < 0 || len > MAX_HANDSHAKE_BYTES) {
      throw new AuthenticationException("handshake frame of " + len + " bytes");
    }
    byte[] b = new byte[len];
    in.readFully(b);
    return b;
  }

  /** The other side failed authentication or spoke an unexpected protocol. */
  static class AuthenticationException extends IOException {
    private static final long serialVersionUID = 1L;

    AuthenticationException(String message) {
      super(message);
    }
  }
}
