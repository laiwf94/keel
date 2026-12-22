package io.github.laiwf94.keel.storage;

import io.github.laiwf94.keel.codec.ByteReader;
import io.github.laiwf94.keel.codec.ByteWriter;
import io.github.laiwf94.keel.codec.CodecException;
import io.github.laiwf94.keel.codec.JsonReader;
import io.github.laiwf94.keel.codec.StreamReader;
import io.github.laiwf94.keel.obs.Json;
import io.github.laiwf94.keel.raft.Codec;
import io.github.laiwf94.keel.raft.Configuration;
import io.github.laiwf94.keel.raft.Entry;
import io.github.laiwf94.keel.raft.EntryType;
import io.github.laiwf94.keel.raft.Member;
import io.github.laiwf94.keel.raft.SnapshotData;
import io.github.laiwf94.keel.raft.SnapshotMeta;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.security.DigestInputStream;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * The backup file: the state of a cluster at one committed log index, as the latest snapshot at or
 * below that index plus the log entries from the snapshot up to it.
 *
 * <pre>
 * head      "KBAK" and a 4-byte format version (1)
 * manifest  4-byte length and UTF-8 JSON: cluster id, node, time, index and term, snapshot index,
 *           term and size, entry count and the members at the index
 * meta      4-byte length and the snapshot's index, term and configuration, as in the snapshot file
 * data      8-byte length and the state machine bytes; none when the snapshot index is 0
 * entries   4-byte count, then each entry as a 4-byte length and the log codec's bytes
 * trailer   "KEND" and the SHA-256 of every byte before the trailer
 * </pre>
 *
 * Every size is known before the first byte is written, so a server can send the exact length of a
 * backup up front and a client that receives fewer bytes knows the copy is short. The SHA-256 at
 * the end covers everything else, so a file that was cut, padded or changed anywhere is refused.
 * The manifest repeats the numbers of the binary sections for people and tools that read only the
 * start of a file, and the reader refuses a file whose manifest disagrees with them.
 *
 * <p>{@link #write} streams the snapshot bytes from wherever they are kept, so writing a backup
 * holds at most one 64 KiB buffer and one entry in memory, whatever the size of the snapshot.
 * {@link #read} streams them to a {@link Visitor} the same way.
 */
public final class Backup {
  static final byte[] MAGIC = {'K', 'B', 'A', 'K'};
  static final byte[] END = {'K', 'E', 'N', 'D'};
  public static final int FORMAT = 1;

  /** The largest manifest a reader accepts; a real one is under 20 KiB with 64 members. */
  static final int MAX_MANIFEST_BYTES = 64 << 10;

  /** Configuration bytes of 64 members with the longest ids and addresses, plus the numbers. */
  static final int MAX_META_BYTES = 64 * (4 + 64 + 4 + 255 + 4 + 255 + 1) + 4 + 16;

  private static final int SHA256_BYTES = 32;
  private static final int BUFFER = 64 << 10;

  private Backup() {}

  /**
   * What a backup holds and where it came from.
   *
   * @param clusterId the cluster's id, empty if the node did not know it
   * @param node the node that wrote the backup
   * @param createdAtMs when the node wrote it, in milliseconds since the epoch
   * @param index the last log index the backup covers, committed and confirmed by ReadIndex
   * @param term the term of the entry at {@code index}
   * @param snapshotIndex the index of the snapshot in the backup, 0 for none
   * @param snapshotTerm its term
   * @param snapshotBytes its state machine bytes
   * @param entries the log entries after the snapshot, {@code index - snapshotIndex} of them
   * @param config the cluster's configuration at {@code index}
   */
  public record Manifest(
      String clusterId,
      String node,
      long createdAtMs,
      long index,
      long term,
      long snapshotIndex,
      long snapshotTerm,
      long snapshotBytes,
      long entries,
      Configuration config) {
    public Manifest {
      Objects.requireNonNull(clusterId, "clusterId");
      Objects.requireNonNull(node, "node");
      Objects.requireNonNull(config, "config");
      if (createdAtMs < 0
          || term < 0
          || snapshotIndex < 0
          || snapshotTerm < 0
          || snapshotBytes < 0
          || entries < 0) {
        throw new IllegalArgumentException("negative number in backup manifest");
      }
      if (index != snapshotIndex + entries) {
        throw new IllegalArgumentException(
            "index "
                + index
                + " is not snapshot "
                + snapshotIndex
                + " plus "
                + entries
                + " entries");
      }
      if (snapshotIndex == 0 && (snapshotTerm != 0 || snapshotBytes != 0)) {
        throw new IllegalArgumentException("no snapshot at index 0, so no term or bytes");
      }
      if (term < snapshotTerm || (entries == 0 && term != snapshotTerm)) {
        throw new IllegalArgumentException("term " + term + " does not follow the snapshot's");
      }
    }

    byte[] toJson() {
      Map<String, Object> m = new LinkedHashMap<>();
      m.put("format", FORMAT);
      m.put("cluster_id", clusterId);
      m.put("node", node);
      m.put("created_at_ms", createdAtMs);
      m.put("index", index);
      m.put("term", term);
      m.put("snapshot_index", snapshotIndex);
      m.put("snapshot_term", snapshotTerm);
      m.put("snapshot_bytes", snapshotBytes);
      m.put("entries", entries);
      List<Object> members = new ArrayList<>();
      for (Member mem : config.members()) {
        Map<String, Object> o = new LinkedHashMap<>();
        o.put("id", mem.id());
        o.put("peer", mem.peerAddress());
        o.put("client", mem.clientAddress());
        o.put("voter", mem.voter());
        members.add(o);
      }
      m.put("members", members);
      return Json.toJson(m).getBytes(StandardCharsets.UTF_8);
    }

    static Manifest fromJson(byte[] json) {
      Object parsed = JsonReader.parse(json, 3, 2048);
      if (!(parsed instanceof Map<?, ?> m)) {
        throw new CodecException("backup manifest is not a JSON object");
      }
      long format = number(m, "format");
      if (format != FORMAT) {
        throw new CodecException("backup manifest format " + format + ", expected " + FORMAT);
      }
      List<Member> members = new ArrayList<>();
      if (!(m.get("members") instanceof List<?> list)) {
        throw new CodecException("backup manifest has no members list");
      }
      for (Object o : list) {
        if (!(o instanceof Map<?, ?> mem)) {
          throw new CodecException("backup manifest member is not an object");
        }
        if (!(mem.get("voter") instanceof Boolean voter)) {
          throw new CodecException("backup manifest member has no voter flag");
        }
        try {
          members.add(new Member(text(mem, "id"), text(mem, "peer"), text(mem, "client"), voter));
        } catch (IllegalArgumentException e) {
          throw new CodecException("backup manifest member: " + e.getMessage());
        }
      }
      try {
        return new Manifest(
            text(m, "cluster_id"),
            text(m, "node"),
            number(m, "created_at_ms"),
            number(m, "index"),
            number(m, "term"),
            number(m, "snapshot_index"),
            number(m, "snapshot_term"),
            number(m, "snapshot_bytes"),
            number(m, "entries"),
            new Configuration(members));
      } catch (IllegalArgumentException e) {
        throw new CodecException("backup manifest: " + e.getMessage());
      }
    }

    private static long number(Map<?, ?> m, String field) {
      if (!(m.get(field) instanceof Long v)) {
        throw new CodecException("backup manifest has no number " + field);
      }
      return v;
    }

    private static String text(Map<?, ?> m, String field) {
      if (!(m.get(field) instanceof String v)) {
        throw new CodecException("backup manifest has no string " + field);
      }
      return v;
    }
  }

  /**
   * The state to back up, taken on the node's thread at one applied index: the snapshot it then
   * held and the entries after it. The snapshot's data holds a reference taken for the backup, so
   * storage replacing the snapshot meanwhile does not close it; {@link #release} drops it.
   *
   * @param snapshot the snapshot's metadata; index 0 if the node has none
   * @param data the snapshot's bytes, empty if the node has none
   * @param entries the entries from the snapshot index plus one to the backup index, in order
   */
  public record Point(SnapshotMeta snapshot, Optional<SnapshotData> data, List<Entry> entries) {
    public Point {
      Objects.requireNonNull(snapshot, "snapshot");
      Objects.requireNonNull(data, "data");
      entries = List.copyOf(entries);
      if ((snapshot.index() == 0) != data.isEmpty()) {
        throw new IllegalArgumentException("snapshot bytes are present exactly when index > 0");
      }
      long next = snapshot.index() + 1;
      long term = snapshot.term();
      for (Entry e : entries) {
        if (e.index() != next++ || e.term() < term) {
          throw new IllegalArgumentException("entries do not follow the snapshot in order");
        }
        term = e.term();
      }
    }

    /** The last index the backup covers. */
    public long index() {
      return snapshot.index() + entries.size();
    }

    /** The term of the entry at {@link #index}. */
    public long term() {
      return entries.isEmpty() ? snapshot.term() : entries.get(entries.size() - 1).term();
    }

    /** The configuration at {@link #index}: the last one in the entries, or the snapshot's. */
    public Configuration config() {
      return configAt(snapshot, entries);
    }

    /** Drops the reference to the snapshot bytes taken for the backup. */
    public void release() {
      data.ifPresent(SnapshotData::release);
    }

    /** The manifest of a backup of this point. */
    public Manifest manifest(String clusterId, String node, long createdAtMs) {
      return new Manifest(
          clusterId,
          node,
          createdAtMs,
          index(),
          term(),
          snapshot.index(),
          snapshot.term(),
          data.map(SnapshotData::size).orElse(0L),
          entries.size(),
          config());
    }
  }

  private static Configuration configAt(SnapshotMeta snapshot, List<Entry> entries) {
    for (int i = entries.size() - 1; i >= 0; i--) {
      Entry e = entries.get(i);
      if (e.type() == EntryType.CONFIG) {
        return Configuration.decode(e.data());
      }
    }
    return snapshot.config();
  }

  /** The exact number of bytes {@link #write} produces for {@code point} with {@code manifest}. */
  public static long size(Point point, Manifest manifest) {
    long n = MAGIC.length + 4L;
    n += 4L + manifest.toJson().length;
    n += 4L + metaBytes(point.snapshot()).length;
    n += 8L + manifest.snapshotBytes();
    n += 4L;
    for (Entry e : point.entries()) {
      n += 4L + entryBytes(e);
    }
    return n + END.length + SHA256_BYTES;
  }

  private static byte[] metaBytes(SnapshotMeta meta) {
    ByteWriter w = new ByteWriter(256);
    Codec.writeSnapshotMeta(w, meta);
    return w.toByteArray();
  }

  /** The length of an entry in the log codec: index, term, type, and length-prefixed data. */
  private static int entryBytes(Entry e) {
    return 8 + 8 + 1 + 4 + e.data().length;
  }

  /**
   * Writes a backup of {@code point} to {@code out} and returns its SHA-256 in hex. Does not close
   * {@code out} or release the point.
   */
  public static String write(OutputStream out, Point point, Manifest manifest) throws IOException {
    MessageDigest sha = sha256();
    DigestOutputStream d = new DigestOutputStream(out, sha);
    ByteWriter w = new ByteWriter(BUFFER);
    w.writeRaw(MAGIC).writeInt(FORMAT);
    w.writeBytes(manifest.toJson());
    w.writeBytes(metaBytes(point.snapshot()));
    w.writeLong(manifest.snapshotBytes());
    w.drainTo(d);
    if (point.data().isPresent()) {
      long copied;
      try (InputStream in = point.data().get().open()) {
        copied = in.transferTo(d);
      }
      if (copied != manifest.snapshotBytes()) {
        throw new IOException(
            "snapshot gave " + copied + " bytes, expected " + manifest.snapshotBytes());
      }
    }
    w.writeInt(point.entries().size());
    for (Entry e : point.entries()) {
      w.writeInt(entryBytes(e));
      Codec.writeEntry(w, e);
      if (w.size() >= BUFFER) {
        w.drainTo(d);
      }
    }
    w.drainTo(d);
    d.flush();
    byte[] digest = sha.digest();
    out.write(END);
    out.write(digest);
    out.flush();
    return HexFormat.of().formatHex(digest);
  }

  /**
   * Receives a backup's contents as {@link #read} checks them. Nothing is known to be intact until
   * {@code read} returns, since the checksum comes last: a visitor writes what it receives
   * somewhere it can throw away.
   */
  public interface Visitor {
    /** The manifest, before anything else. */
    default void manifest(Manifest manifest) throws IOException {}

    /**
     * The snapshot, if the backup has one: its metadata and a stream of exactly its bytes. What the
     * visitor leaves unread is skipped.
     */
    default void snapshot(SnapshotMeta meta, InputStream data) throws IOException {}

    /** Each entry after the snapshot, in order. */
    default void entry(Entry entry) throws IOException {}
  }

  /** A backup that {@link #read} found whole: its manifest and its SHA-256 in hex. */
  public record Verified(Manifest manifest, String sha256) {}

  /**
   * Reads a whole backup from {@code in}, hands its parts to {@code visitor} and checks it: the
   * head, the manifest against every section, the entries' order and terms, the SHA-256, and that
   * nothing follows the trailer.
   *
   * @throws CodecException if the backup is cut short, damaged or inconsistent
   * @throws IOException if {@code in} or the visitor fails
   */
  public static Verified read(InputStream in, Visitor visitor) throws IOException {
    MessageDigest sha = sha256();
    DigestInputStream digested =
        new DigestInputStream(new java.io.BufferedInputStream(in, BUFFER), sha);
    StreamReader r = new StreamReader(digested);
    for (byte b : MAGIC) {
      if (r.readByte() != (b & 0xff)) {
        throw new CodecException("not a keel backup");
      }
    }
    int format = r.readInt();
    if (format != FORMAT) {
      throw new CodecException("backup format " + format + " is not supported");
    }
    Manifest manifest = Manifest.fromJson(r.readBytes(MAX_MANIFEST_BYTES));
    visitor.manifest(manifest);

    ByteReader metaReader = new ByteReader(r.readBytes(MAX_META_BYTES));
    SnapshotMeta meta = Codec.readSnapshotMeta(metaReader);
    metaReader.expectEnd();
    if (meta.index() != manifest.snapshotIndex() || meta.term() != manifest.snapshotTerm()) {
      throw new CodecException(
          "snapshot "
              + meta.index()
              + "@"
              + meta.term()
              + " disagrees with the manifest's "
              + manifest.snapshotIndex()
              + "@"
              + manifest.snapshotTerm());
    }
    long dataBytes = r.readNonNegativeLong();
    if (dataBytes != manifest.snapshotBytes()) {
      throw new CodecException(
          dataBytes + " snapshot bytes, the manifest says " + manifest.snapshotBytes());
    }
    if (meta.index() > 0) {
      Bounded data = new Bounded(digested, dataBytes);
      visitor.snapshot(meta, data);
      data.skipRest();
    }

    int count = r.readInt();
    if (count < 0 || count != manifest.entries()) {
      throw new CodecException(count + " entries, the manifest says " + manifest.entries());
    }
    List<Entry> configs = new ArrayList<>();
    long next = meta.index() + 1;
    long term = meta.term();
    for (int i = 0; i < count; i++) {
      ByteReader er = new ByteReader(r.readBytes(Codec.MAX_ENTRY_BYTES + 64));
      Entry e = Codec.readEntry(er);
      er.expectEnd();
      if (e.index() != next || e.term() < term) {
        throw new CodecException(
            "entry " + e.index() + "@" + e.term() + " does not follow " + (next - 1) + "@" + term);
      }
      if (e.type() == EntryType.CONFIG) {
        configs.clear();
        configs.add(e);
      }
      next++;
      term = e.term();
      visitor.entry(e);
    }
    if (term != manifest.term()) {
      throw new CodecException("last term " + term + ", the manifest says " + manifest.term());
    }
    Configuration config;
    try {
      config = configAt(meta, configs);
    } catch (IllegalArgumentException | CodecException e) {
      throw new CodecException("bad configuration entry: " + e.getMessage());
    }
    if (!config.equals(manifest.config())) {
      throw new CodecException("the manifest's members disagree with the log's configuration");
    }

    byte[] digest = sha.digest();
    digested.on(false);
    for (byte b : END) {
      if (r.readByte() != (b & 0xff)) {
        throw new CodecException("backup trailer is missing");
      }
    }
    byte[] stored = new byte[SHA256_BYTES];
    for (int i = 0; i < stored.length; i++) {
      stored[i] = (byte) r.readByte();
    }
    if (!MessageDigest.isEqual(digest, stored)) {
      throw new CodecException("backup SHA-256 does not match its contents");
    }
    if (!r.atEnd()) {
      throw new CodecException("bytes follow the backup trailer");
    }
    return new Verified(manifest, HexFormat.of().formatHex(digest));
  }

  /** Reads and checks a whole backup without keeping any of it. */
  public static Verified verify(InputStream in) throws IOException {
    return read(in, new Visitor() {});
  }

  private static MessageDigest sha256() {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 is unavailable", e);
    }
  }

  /** Exactly {@code remaining} bytes of the underlying stream, which is not closed. */
  private static final class Bounded extends FilterInputStream {
    private long remaining;

    Bounded(InputStream in, long remaining) {
      super(in);
      this.remaining = remaining;
    }

    @Override
    public int read() throws IOException {
      if (remaining == 0) {
        return -1;
      }
      int b = in.read();
      if (b < 0) {
        throw new CodecException("truncated input: " + remaining + " snapshot bytes expected");
      }
      remaining--;
      return b;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
      if (remaining == 0) {
        return -1;
      }
      int n = in.read(b, off, (int) Math.min(len, remaining));
      if (n < 0) {
        throw new CodecException("truncated input: " + remaining + " snapshot bytes expected");
      }
      remaining -= n;
      return n;
    }

    @Override
    public long skip(long n) throws IOException {
      byte[] buf = new byte[(int) Math.min(BUFFER, Math.max(1, Math.min(n, remaining)))];
      long skipped = 0;
      while (skipped < n && remaining > 0) {
        int got = read(buf, 0, (int) Math.min(buf.length, n - skipped));
        skipped += got;
      }
      return skipped;
    }

    @Override
    public int available() throws IOException {
      return (int) Math.min(in.available(), remaining);
    }

    @Override
    public boolean markSupported() {
      return false;
    }

    @Override
    public void close() {
      // The backup continues after the snapshot; the reader owns the stream.
    }

    void skipRest() throws IOException {
      skip(remaining);
    }
  }
}
