package io.github.laiwf94.keel.net;

import io.github.laiwf94.keel.codec.ByteReader;
import io.github.laiwf94.keel.codec.ByteWriter;
import io.github.laiwf94.keel.raft.Member;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.SocketException;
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
 * dialer   -> listener : magic, highest version, lowest version, dialer's cluster id, dialer id,
 *                        listener id it expects, ids of the dialer's secrets in order of
 *                        preference, nonce_d
 * listener -> dialer   : chosen version, listener id, listener's cluster id, chosen secret id,
 *                        nonce_l, HMAC(secret, "keel-listener" | transcript)
 * dialer   -> listener : HMAC(secret, "keel-dialer" | transcript)
 * key = HMAC(secret, "keel-session" | transcript)
 * transcript = versions offered and chosen | cluster ids | node ids | offered secret ids |
 *              chosen secret id | nonces
 * </pre>
 *
 * <p><b>Protocol versions.</b> The dialer offers the range of peer protocol versions it speaks and
 * the listener chooses the highest version both speak, or refuses the dialer if there is none. The
 * session then carries the {@linkplain Session#version() chosen version}, and everything sent on
 * the connection must be understood by a node of that version. The offered range and the choice are
 * part of the transcript, so a party in the middle cannot lower the version without breaking both
 * proofs. Every future version must keep the hello's layout up to the nonce and the reply's leading
 * version byte, so that a node can always read the range a newer node offers and answer it.
 *
 * <p>Version {@value #LEGACY_VERSION} came before negotiation: its hello has a single version byte
 * and no lowest version, its reply no version, and its transcript no versions. A listener that
 * speaks it reads such a hello as version {@value #LEGACY_VERSION}. A node of that version refuses
 * a hello with a higher version byte by closing the connection, so a dialer that is {@linkplain
 * Refused refused} before any reply may dial again with the legacy hello, which is how a node
 * reaches a peer that has not been upgraded yet during a rolling upgrade. Once a release no longer
 * speaks version {@value #LEGACY_VERSION}, neither side accepts or sends the legacy hello.
 *
 * <p>Each side proves it knows the secret over the other side's fresh nonce, so a recorded
 * handshake cannot be replayed, and the distinct labels stop one side's proof from being reflected
 * back as the other's. Traffic is authenticated, not encrypted.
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

  /** The last protocol version without negotiation, with its own hello, reply and transcript. */
  static final int LEGACY_VERSION = 3;

  /** The lowest peer protocol version this release speaks. */
  static final int MIN_VERSION = 3;

  /** The highest peer protocol version this release speaks, and the one it prefers. */
  static final int MAX_VERSION = 5;

  /** The range of protocol versions a node speaks, inclusive at both ends. */
  record Versions(int min, int max) {
    static final Versions SUPPORTED = new Versions(MIN_VERSION, MAX_VERSION);

    Versions {
      if (min < 1 || max > 255 || min > max) {
        throw new IllegalArgumentException("bad protocol version range " + min + ".." + max);
      }
    }

    boolean contains(int version) {
      return version >= min && version <= max;
    }

    /** Whether this range includes the legacy version, which only the legacy hello can carry. */
    boolean speaksLegacy() {
      return contains(LEGACY_VERSION);
    }

    /** The highest negotiated version (above the legacy one) in both ranges, or -1 if none. */
    int highestCommon(int otherMin, int otherMax) {
      int v = Math.min(max, otherMax);
      return v >= Math.max(Math.max(min, otherMin), LEGACY_VERSION + 1) ? v : -1;
    }
  }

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
    private final int version;

    Session(String peerId, byte[] key, int secretIndex, int version) {
      this.peerId = peerId;
      this.key = key;
      this.secretIndex = secretIndex;
      this.version = version;
    }

    /** The protocol version both sides speak on this connection. */
    int version() {
      return version;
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
    return dial(
        in, out, clusterId, selfId, expectedPeer, secrets, Versions.SUPPORTED, false, nonce());
  }

  /**
   * Dials offering the protocol versions in {@code versions}. With {@code legacy} it sends the
   * hello of version {@value #LEGACY_VERSION} instead, which {@code versions} must include; a
   * dialer does that only after a listener refused its negotiating hello without a reply.
   *
   * @throws Refused if the listener closed the connection before it replied
   */
  static Session dial(
      DataInputStream in,
      DataOutputStream out,
      ClusterId clusterId,
      String selfId,
      String expectedPeer,
      List<byte[]> secrets,
      Versions versions,
      boolean legacy,
      byte[] nonceD)
      throws IOException {
    checkSecrets(secrets);
    if (legacy ? !versions.speaksLegacy() : versions.max() <= LEGACY_VERSION) {
      throw new IllegalArgumentException(
          (legacy ? "no legacy hello" : "only the legacy hello") + " for versions " + versions);
    }
    String ownCluster = clusterId.wire();
    List<byte[]> offered = ids(secrets);
    writeFrame(out, hello(versions, legacy, ownCluster, selfId, expectedPeer, offered, nonceD));
    byte[] replyFrame;
    try {
      replyFrame = readFrame(in);
    } catch (EOFException | SocketException e) {
      throw new Refused(expectedPeer, e);
    }
    ByteReader r = new ByteReader(replyFrame);
    int version = legacy ? LEGACY_VERSION : r.readByte();
    if (!legacy && (version <= LEGACY_VERSION || !versions.contains(version))) {
      throw new AuthenticationException(
          "listener chose protocol version " + version + ", not in " + versions);
    }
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
        transcript(
            legacy ? null : new int[] {versions.min(), versions.max(), version},
            ownCluster,
            peerCluster,
            selfId,
            peer,
            offered,
            chosen,
            nonceD,
            nonceL);
    if (!MessageDigest.isEqual(proof, hmac(secret, "keel-listener", transcript))) {
      throw new AuthenticationException("listener " + peer + " does not know the cluster secret");
    }
    clusterId.adopt(peerCluster);
    writeFrame(out, hmac(secret, "keel-dialer", transcript));
    return new Session(peer, hmac(secret, "keel-session", transcript), index, version);
  }

  /** The dialer's first frame. */
  static byte[] hello(
      Versions versions,
      boolean legacy,
      String cluster,
      String selfId,
      String expectedPeer,
      List<byte[]> offered,
      byte[] nonceD) {
    ByteWriter hello = new ByteWriter().writeInt(MAGIC);
    if (legacy) {
      hello.writeByte(LEGACY_VERSION);
    } else {
      hello.writeByte(versions.max()).writeByte(versions.min());
    }
    hello.writeString(cluster).writeString(selfId).writeString(expectedPeer);
    hello.writeByte(offered.size());
    offered.forEach(hello::writeRaw);
    return hello.writeRaw(nonceD).toByteArray();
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
    return accept(in, out, clusterId, selfId, secrets, Versions.SUPPORTED);
  }

  /**
   * Accepts a dialer that speaks a protocol version in {@code versions}, choosing the highest
   * version both speak.
   */
  static Session accept(
      DataInputStream in,
      DataOutputStream out,
      ClusterId clusterId,
      String selfId,
      List<byte[]> secrets,
      Versions versions)
      throws IOException {
    checkSecrets(secrets);
    String ownCluster = clusterId.wire();
    ByteReader r = new ByteReader(readFrame(in));
    if (r.readInt() != MAGIC) {
      throw new AuthenticationException("not a keel peer");
    }
    int dialerMax = r.readByte();
    boolean legacy = dialerMax == LEGACY_VERSION;
    int dialerMin = legacy ? LEGACY_VERSION : dialerMax > LEGACY_VERSION ? r.readByte() : -1;
    int version;
    if (legacy) {
      version = versions.speaksLegacy() ? LEGACY_VERSION : -1;
    } else if (dialerMin < 1 || dialerMin > dialerMax) {
      throw new AuthenticationException("unsupported protocol version " + dialerMax);
    } else {
      version = versions.highestCommon(dialerMin, dialerMax);
    }
    if (version < 0) {
      throw new AuthenticationException(
          "peer speaks protocol versions "
              + (legacy ? LEGACY_VERSION : dialerMin + ".." + dialerMax)
              + ", this node "
              + versions.min()
              + ".."
              + versions.max());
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
        transcript(
            legacy ? null : new int[] {dialerMin, dialerMax, version},
            cluster,
            ownCluster,
            dialer,
            selfId,
            offered,
            chosen,
            nonceD,
            nonceL);
    ByteWriter reply = new ByteWriter();
    if (!legacy) {
      reply.writeByte(version);
    }
    writeFrame(
        out,
        reply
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
    return new Session(dialer, hmac(secret, "keel-session", transcript), index, version);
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

  /**
   * The transcript both proofs cover. {@code versions} holds the dialer's lowest and highest
   * versions and the chosen one, or is null for the legacy version, whose transcript has none.
   */
  private static byte[] transcript(
      int[] versions,
      String dialerCluster,
      String listenerCluster,
      String dialer,
      String listener,
      List<byte[]> offered,
      byte[] chosen,
      byte[] nonceD,
      byte[] nonceL) {
    ByteWriter w = new ByteWriter();
    if (versions != null) {
      w.writeByte(versions[0]).writeByte(versions[1]).writeByte(versions[2]);
    }
    w.writeString(dialerCluster)
        .writeString(listenerCluster)
        .writeString(dialer)
        .writeString(listener)
        .writeByte(offered.size());
    offered.forEach(w::writeRaw);
    return w.writeRaw(chosen).writeRaw(nonceD).writeRaw(nonceL).toByteArray();
  }

  static byte[] nonce() {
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

  /**
   * The listener closed the connection after the hello without replying: it refused the dialer,
   * which may be because it does not read this hello at all.
   */
  static final class Refused extends AuthenticationException {
    private static final long serialVersionUID = 1L;

    Refused(String peer, IOException cause) {
      super(peer + " closed the connection before replying to the hello");
      initCause(cause);
    }
  }

  /** The other side failed authentication or spoke an unexpected protocol. */
  static class AuthenticationException extends IOException {
    private static final long serialVersionUID = 1L;

    AuthenticationException(String message) {
      super(message);
    }
  }
}
