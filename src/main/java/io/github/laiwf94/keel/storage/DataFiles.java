package io.github.laiwf94.keel.storage;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.TreeMap;
import java.util.zip.CRC32C;

/**
 * Values kept in append-only files on disk, with an in-memory key directory that maps each key to
 * the file and offset of its latest record. The heap holds keys and a small fixed-size {@link Slot}
 * per key; value bytes stay on disk and are read back, with their checksum checked, when asked for.
 *
 * <p>The directory holds files named after their id, such as {@code 00000001.data}. Each starts
 * with a 16-byte header: a magic number ({@code KDAT}), a format version, the file's id and a
 * CRC32C of those 12 bytes. Records follow, each a length, a CRC32C of the payload and the payload:
 * a flags byte, the version, the value, the key's UTF-8 bytes and the key's length. A record with
 * the tombstone flag has no value and says the key was removed. Records are only ever appended: a
 * put writes a new record and points the key at it, leaving the old one as dead bytes in its file,
 * and a remove writes a tombstone. Once the current file would grow past {@link
 * Options#maxFileBytes} the next record starts a new file with the next id, so every file but the
 * last is immutable.
 *
 * <p>The files are not the durable copy of the state: the replicated log and the snapshot are. So
 * records are written through a buffer and never forced, and {@link #open} starts from an empty
 * directory, deleting the files a previous run left; the state machine is rebuilt into them from
 * the snapshot and the log. A record is whole, so it could be read back by a scan of the files in
 * id order, the last record of a key deciding its value.
 *
 * <p>The key directory is sorted by the comparator given to {@link #open}, so keys can be read in
 * order and from any key. Dead bytes are counted per file, for merging.
 *
 * <p>Not thread-safe: one thread, the state machine's, calls every method except {@link #size},
 * {@link #diskBytes}, {@link #liveBytes} and {@link #fileCount}, which monitoring may read from
 * anywhere.
 */
public final class DataFiles implements Closeable {
  /** {@code KDAT}. */
  static final int MAGIC = 0x4B444154;

  static final int VERSION = 1;
  static final int HEADER = 16;

  /** Length and CRC in front of every payload. */
  static final int RECORD_HEAD = 8;

  /** Flags and version at the start of every payload, key length at its end. */
  static final int PAYLOAD_FIXED = 1 + 8 + 4;

  static final byte TOMBSTONE = 1;
  private static final String SUFFIX = ".data";

  /**
   * How the files are cut and buffered.
   *
   * @param maxFileBytes the size past which the next record starts a new file; a record larger than
   *     this gets a file of its own
   * @param bufferBytes appends gather in a buffer this large before they are written to the file
   */
  public record Options(long maxFileBytes, int bufferBytes) {
    public static final Options DEFAULTS = new Options(256L << 20, 256 << 10);

    public Options {
      if (maxFileBytes < HEADER + RECORD_HEAD + PAYLOAD_FIXED || maxFileBytes > MAX_OFFSET) {
        throw new IllegalArgumentException("maxFileBytes out of range: " + maxFileBytes);
      }
      if (bufferBytes < 64) {
        throw new IllegalArgumentException("bufferBytes must be at least 64");
      }
    }
  }

  // A slot packs its file id and offset into one long: 40 bits of offset, 23 of file id.
  private static final int OFFSET_BITS = 40;
  private static final long MAX_OFFSET = (1L << OFFSET_BITS) - 1;
  private static final int MAX_FILE_ID = (1 << 23) - 1;

  /**
   * Where a key's value is: the file and offset of its record, the payload's length and the value's
   * length, and the version stored with it. A slot is never changed once made; a new put makes a
   * new one. A slot with a deadline is an instance of a subclass, so keys without one pay nothing
   * for the field.
   */
  public static class Slot {
    private final long position;
    private final long version;
    private final int payloadLength;
    private final int valueLength;

    Slot(long position, long version, int payloadLength, int valueLength) {
      this.position = position;
      this.version = version;
      this.payloadLength = payloadLength;
      this.valueLength = valueLength;
    }

    public long version() {
      return version;
    }

    /** The value's length in bytes. */
    public int valueLength() {
      return valueLength;
    }

    /** The time at which the key expires, or 0 if it does not. Held in memory only. */
    public long expiresAt() {
      return 0;
    }

    /** The id of the file holding the record. */
    public int file() {
      return (int) (position >>> OFFSET_BITS);
    }

    /** The record's offset in its file. */
    public long offset() {
      return position & MAX_OFFSET;
    }

    int recordLength() {
      return RECORD_HEAD + payloadLength;
    }

    Slot withExpiry(long at) {
      return at == 0
          ? new Slot(position, version, payloadLength, valueLength)
          : new ExpiringSlot(position, version, payloadLength, valueLength, at);
    }
  }

  private static final class ExpiringSlot extends Slot {
    private final long expiresAt;

    ExpiringSlot(long position, long version, int payloadLength, int valueLength, long at) {
      super(position, version, payloadLength, valueLength);
      this.expiresAt = at;
    }

    @Override
    public long expiresAt() {
      return expiresAt;
    }
  }

  /** One data file: its channel, how much of it is on disk, and how much of it is dead. */
  private static final class DataFile {
    final int id;
    final Path path;
    final FileChannel channel;
    long size;
    long deadBytes;

    DataFile(int id, Path path, FileChannel channel, long size) {
      this.id = id;
      this.path = path;
      this.channel = channel;
      this.size = size;
    }
  }

  private final Path dir;
  private final Options options;
  private final Comparator<String> order;
  private final TreeMap<Integer, DataFile> files = new TreeMap<>();
  private TreeMap<String, Slot> keys;
  private DataFile active;
  private final ByteBuffer buffer;
  // Bytes of the active file that are in the buffer, not yet in the file.
  private long activeFlushed;
  private final CRC32C crc = new CRC32C();
  private Rebuild rebuilding;
  private long disk;
  private long live;
  // Copies of the counts for monitoring, which may read them from any thread.
  private volatile int size;
  private volatile long diskBytes;
  private volatile long liveBytes;
  private volatile int fileCount;
  private boolean closed;

  private DataFiles(Path dir, Options options, Comparator<String> order) {
    this.dir = dir;
    this.options = options;
    this.order = order;
    this.keys = new TreeMap<>(order);
    this.buffer = ByteBuffer.allocate(options.bufferBytes());
  }

  /**
   * Opens {@code dir}, creating it if needed and deleting any data files in it, with keys sorted by
   * {@code order}.
   */
  public static DataFiles open(Path dir, Options options, Comparator<String> order) {
    Objects.requireNonNull(order, "order");
    DataFiles d = new DataFiles(dir, options, order);
    try {
      Files.createDirectories(dir);
      for (Path p : list(dir)) {
        Files.delete(p);
      }
      d.startFile(1);
    } catch (IOException e) {
      d.closeQuietly();
      throw new StorageException("cannot open data files in " + dir + ": " + e.getMessage(), e);
    }
    return d;
  }

  /** The data files in {@code dir}, in id order. */
  static List<Path> list(Path dir) throws IOException {
    List<Path> out = new ArrayList<>();
    try (DirectoryStream<Path> s = Files.newDirectoryStream(dir, "*" + SUFFIX)) {
      for (Path p : s) {
        out.add(p);
      }
    }
    Collections.sort(out);
    return out;
  }

  static String fileName(int id) {
    return String.format(Locale.ROOT, "%08d%s", id, SUFFIX);
  }

  public Path directory() {
    return dir;
  }

  /** The key's slot, or null if the key has none. */
  public Slot get(String key) {
    return keys.get(key);
  }

  /** The keys and their slots in key order. Read-only; valid until the next change. */
  public NavigableMap<String, Slot> keys() {
    return Collections.unmodifiableNavigableMap(keys);
  }

  /**
   * Appends {@code value} as the key's value at {@code version}, with a deadline of {@code
   * expiresAt} (0 for none) held in the key directory, and returns its slot.
   */
  public Slot put(String key, byte[] value, long version, long expiresAt) {
    checkWritable();
    Slot s = append(key, value, version, (byte) 0).withExpiry(expiresAt);
    replace(key, s);
    return s;
  }

  /** Writes a tombstone for the key and drops it from the directory; false if it had no slot. */
  public boolean remove(String key) {
    checkWritable();
    Slot old = keys.get(key);
    if (old == null) {
      return false;
    }
    Slot tomb = append(key, null, 0, TOMBSTONE);
    // A tombstone is dead from the start: it is needed only while older records of the key are.
    fileOf(tomb).deadBytes += tomb.recordLength();
    keys.remove(key);
    dropped(old);
    publish();
    return true;
  }

  private void replace(String key, Slot s) {
    Slot old = keys.put(key, s);
    live += s.recordLength();
    if (old != null) {
      dropped(old);
    }
    publish();
  }

  private void dropped(Slot old) {
    DataFile f = fileOf(old);
    if (f != null) {
      f.deadBytes += old.recordLength();
      live -= old.recordLength();
    }
  }

  /** Reads the value in {@code slot}, which must be {@code key}'s, checking its CRC and key. */
  public byte[] read(String key, Slot slot) {
    int recordLength = slot.recordLength();
    ByteBuffer rec = ByteBuffer.allocate(recordLength);
    DataFile f = fileOf(slot);
    if (f == null) {
      throw new StorageException("no data file " + slot.file() + " for key " + key);
    }
    long offset = slot.offset();
    try {
      if (f == active && offset >= activeFlushed) {
        // The record is still in the buffer, whole: appends flush before a record that would
        // straddle the buffer's start.
        int from = (int) (offset - activeFlushed);
        rec.put(buffer.array(), from, recordLength);
      } else {
        while (rec.hasRemaining()) {
          if (f.channel.read(rec, offset + rec.position()) < 0) {
            throw new StorageException(
                "data file " + f.path + " ends inside the record at offset " + offset);
          }
        }
      }
    } catch (IOException e) {
      throw new StorageException("cannot read " + f.path + ": " + e.getMessage(), e);
    }
    rec.flip();
    int length = rec.getInt();
    int stored = rec.getInt();
    crc.reset();
    crc.update(rec.array(), RECORD_HEAD, recordLength - RECORD_HEAD);
    if (length != slot.payloadLength || stored != (int) crc.getValue()) {
      throw new StorageException(
          "corrupt record in " + f.path + " at offset " + offset + " for key " + key);
    }
    byte flags = rec.get();
    long version = rec.getLong();
    int keyLength = rec.getInt(recordLength - 4);
    int valueLength = length - PAYLOAD_FIXED - keyLength;
    if (flags != 0 || version != slot.version() || valueLength != slot.valueLength()) {
      throw new StorageException(
          "record in " + f.path + " at offset " + offset + " is not the value of key " + key);
    }
    byte[] value = new byte[valueLength];
    rec.get(value);
    String storedKey = new String(rec.array(), rec.position(), keyLength, StandardCharsets.UTF_8);
    if (!storedKey.equals(key)) {
      throw new StorageException(
          "record in "
              + f.path
              + " at offset "
              + offset
              + " holds key "
              + storedKey
              + ", not "
              + key);
    }
    return value;
  }

  private DataFile fileOf(Slot s) {
    return files.get(s.file());
  }

  private Slot append(String key, byte[] value, long version, byte flags) {
    byte[] k = key.getBytes(StandardCharsets.UTF_8);
    int valueLength = value == null ? 0 : value.length;
    int payload = PAYLOAD_FIXED + valueLength + k.length;
    int record = RECORD_HEAD + payload;
    long size = activeSize();
    if (size > HEADER && size + record > options.maxFileBytes()) {
      flush();
      startFileOrThrow(active.id + 1);
      size = activeSize();
    }
    if (buffer.remaining() < record) {
      flush();
    }
    crc.reset();
    boolean direct = buffer.remaining() < record;
    ByteBuffer out = direct ? ByteBuffer.allocate(record) : buffer;
    int start = out.position();
    out.putInt(payload).putInt(0).put(flags).putLong(version);
    if (value != null) {
      out.put(value);
    }
    out.put(k).putInt(k.length);
    crc.update(out.array(), start + RECORD_HEAD, payload);
    out.putInt(start + 4, (int) crc.getValue());
    if (direct) {
      out.flip();
      writeFully(out, size);
      activeFlushed += record;
    }
    active.size = size + record;
    disk += record;
    return new Slot(((long) active.id << OFFSET_BITS) | size, version, payload, valueLength);
  }

  private long activeSize() {
    return activeFlushed + buffer.position();
  }

  /** Writes the buffer to the active file. */
  private void flush() {
    if (buffer.position() == 0) {
      return;
    }
    buffer.flip();
    writeFully(buffer, activeFlushed);
    activeFlushed += buffer.limit();
    buffer.clear();
  }

  private void writeFully(ByteBuffer b, long at) {
    try {
      long pos = at;
      while (b.hasRemaining()) {
        pos += active.channel.write(b, pos);
      }
    } catch (IOException e) {
      throw new StorageException("cannot write " + active.path + ": " + e.getMessage(), e);
    }
  }

  private void startFileOrThrow(int id) {
    try {
      startFile(id);
    } catch (IOException e) {
      throw new StorageException("cannot start data file " + id + ": " + e.getMessage(), e);
    }
  }

  private void startFile(int id) throws IOException {
    if (id > MAX_FILE_ID) {
      throw new StorageException("data file ids are used up in " + dir);
    }
    Path p = dir.resolve(fileName(id));
    FileChannel ch =
        FileChannel.open(
            p, StandardOpenOption.CREATE_NEW, StandardOpenOption.READ, StandardOpenOption.WRITE);
    ByteBuffer h = ByteBuffer.allocate(HEADER);
    h.putInt(MAGIC).putInt(VERSION).putInt(id);
    crc.reset();
    crc.update(h.array(), 0, 12);
    h.putInt((int) crc.getValue()).flip();
    while (h.hasRemaining()) {
      ch.write(h, h.position());
    }
    DataFile f = new DataFile(id, p, ch, HEADER);
    files.put(id, f);
    active = f;
    activeFlushed = HEADER;
    disk += HEADER;
    publish();
  }

  private void checkWritable() {
    if (closed) {
      throw new IllegalStateException("data files are closed");
    }
    if (rebuilding != null) {
      throw new IllegalStateException("a rebuild is in progress");
    }
  }

  private void publish() {
    size = keys.size();
    diskBytes = disk;
    liveBytes = live;
    fileCount = files.size();
  }

  /** Keys with a slot. */
  public int size() {
    return size;
  }

  /** Bytes in every data file, live and dead. */
  public long diskBytes() {
    return diskBytes;
  }

  /** Bytes of the records the key directory points at. */
  public long liveBytes() {
    return liveBytes;
  }

  /** Data files in the directory. */
  public int fileCount() {
    return fileCount;
  }

  /** Dead bytes in each file, by id, for merging. */
  public Map<Integer, Long> deadBytes() {
    Map<Integer, Long> out = new TreeMap<>();
    for (DataFile f : files.values()) {
      out.put(f.id, f.deadBytes);
    }
    return out;
  }

  /**
   * Starts filling a new key directory from nothing, in new files, for a state machine that is
   * replacing its whole state. Until {@link Rebuild#commit} the current keys stay as they were and
   * readable; {@link Rebuild#abort} drops what the rebuild wrote. No put or remove may run
   * meanwhile.
   */
  public Rebuild rebuild() {
    checkWritable();
    flush();
    startFileOrThrow(active.id + 1);
    rebuilding = new Rebuild(active.id);
    return rebuilding;
  }

  /** A key directory being filled from nothing; see {@link #rebuild}. */
  public final class Rebuild {
    private final int firstFile;
    private final TreeMap<String, Slot> newKeys = new TreeMap<>(order);
    private long newLive;
    private boolean done;

    private Rebuild(int firstFile) {
      this.firstFile = firstFile;
    }

    public Slot get(String key) {
      return newKeys.get(key);
    }

    public int size() {
      return newKeys.size();
    }

    /** Appends the key's value; a key put twice keeps the second. */
    public Slot put(String key, byte[] value, long version) {
      checkOpen();
      Slot s = append(key, value, version, (byte) 0);
      Slot old = newKeys.put(key, s);
      newLive += s.recordLength();
      if (old != null) {
        fileOf(old).deadBytes += old.recordLength();
        newLive -= old.recordLength();
      }
      return s;
    }

    /** Gives the key, which must have been put, a deadline of {@code at}, held in memory only. */
    public void expire(String key, long at) {
      checkOpen();
      Slot s = newKeys.get(key);
      if (s == null) {
        throw new IllegalArgumentException("no such key: " + key);
      }
      newKeys.put(key, s.withExpiry(at));
    }

    /** Makes the new keys the current ones and deletes every file from before the rebuild. */
    public void commit() {
      checkOpen();
      done = true;
      rebuilding = null;
      keys = newKeys;
      live = newLive;
      publish();
      deleteFiles(files.headMap(firstFile, false).values());
    }

    /** Deletes what the rebuild wrote and leaves the current keys as they were. */
    public void abort() {
      if (done) {
        return;
      }
      done = true;
      rebuilding = null;
      buffer.clear();
      deleteFiles(files.tailMap(firstFile, true).values());
      startFileOrThrow(nextId());
    }

    private void checkOpen() {
      if (done || closed) {
        throw new IllegalStateException("the rebuild is over");
      }
    }
  }

  private int nextId() {
    return files.isEmpty() ? active.id + 1 : Math.max(files.lastKey(), active.id) + 1;
  }

  private void deleteFiles(Collection<DataFile> doomed) {
    List<DataFile> list = new ArrayList<>(doomed);
    for (DataFile f : list) {
      files.remove(f.id);
      disk -= f.size;
      try {
        f.channel.close();
        Files.deleteIfExists(f.path);
      } catch (IOException e) {
        throw new StorageException("cannot delete " + f.path + ": " + e.getMessage(), e);
      }
    }
    publish();
  }

  /** Writes out the buffer, so every record is in its file. */
  public void flushBuffer() {
    if (!closed) {
      flush();
    }
  }

  @Override
  public void close() {
    if (closed) {
      return;
    }
    try {
      flush();
    } finally {
      closeQuietly();
    }
  }

  private void closeQuietly() {
    closed = true;
    for (DataFile f : files.values()) {
      try {
        f.channel.close();
      } catch (IOException e) {
        // Closing after a failure, or on the way out: nothing the caller could do about it.
      }
    }
  }
}
