package io.github.laiwf94.keel.kv;

import io.github.laiwf94.keel.storage.DataFiles;
import java.util.AbstractMap;
import java.util.Iterator;
import java.util.Map;
import java.util.TreeMap;

/**
 * Where {@link KvMachine} keeps its keys and values, in {@link KvMachine#KEY_ORDER}: all in the
 * heap ({@link Heap}), or keys in the heap and values in {@link DataFiles} ({@link Disk}).
 *
 * <p>A value {@link #get} or an iterator returns may read its bytes from disk when asked for them,
 * so only the state machine's thread may use it; {@link KvMachine} hands out {@link #load loaded}
 * copies.
 */
interface KvStore {
  /** The key's value, expired or not, or null. */
  KvMachine.Value get(String key);

  /** Sets the key's value at {@code version}, with a deadline of {@code expiresAt} or 0. */
  void put(String key, byte[] bytes, long version, long expiresAt);

  /** Removes the key; false if it was absent. */
  boolean remove(String key);

  int size();

  /** The entries from {@code key} on, in key order. */
  Iterator<Map.Entry<String, KvMachine.Value>> from(String key, boolean inclusive);

  /** {@code v} with its bytes in memory, safe to hand to another thread. */
  KvMachine.Value load(KvMachine.Value v);

  /** Starts building a whole new set of keys to replace this one's. */
  Rebuild rebuild();

  /** A new set of keys being built; nothing changes in the store until {@link #commit}. */
  interface Rebuild {
    KvMachine.Value get(String key);

    void put(String key, byte[] bytes, long version);

    /** Gives a key already put a deadline. */
    void expire(String key, long at);

    int size();

    void commit();

    /** Drops what was built; does nothing after {@link #commit}. */
    void abort();
  }

  /** Every key and value in a sorted map in the heap. */
  final class Heap implements KvStore {
    private final TreeMap<String, KvMachine.Value> data = new TreeMap<>(KvMachine.KEY_ORDER);

    @Override
    public KvMachine.Value get(String key) {
      return data.get(key);
    }

    @Override
    public void put(String key, byte[] bytes, long version, long expiresAt) {
      data.put(key, KvMachine.Value.of(bytes, version, expiresAt));
    }

    @Override
    public boolean remove(String key) {
      return data.remove(key) != null;
    }

    @Override
    public int size() {
      return data.size();
    }

    @Override
    public Iterator<Map.Entry<String, KvMachine.Value>> from(String key, boolean inclusive) {
      return data.tailMap(key, inclusive).entrySet().iterator();
    }

    @Override
    public KvMachine.Value load(KvMachine.Value v) {
      return v;
    }

    @Override
    public Rebuild rebuild() {
      TreeMap<String, KvMachine.Value> next = new TreeMap<>(KvMachine.KEY_ORDER);
      return new Rebuild() {
        @Override
        public KvMachine.Value get(String key) {
          return next.get(key);
        }

        @Override
        public void put(String key, byte[] bytes, long version) {
          next.put(key, KvMachine.Value.of(bytes, version, 0));
        }

        @Override
        public void expire(String key, long at) {
          KvMachine.Value v = next.get(key);
          next.put(key, KvMachine.Value.of(v.bytes(), v.version(), at));
        }

        @Override
        public int size() {
          return next.size();
        }

        @Override
        public void commit() {
          data.clear();
          data.putAll(next);
        }

        @Override
        public void abort() {}
      };
    }
  }

  /** Keys and slots in the heap, values in data files on disk. */
  final class Disk implements KvStore {
    private final DataFiles files;

    Disk(DataFiles files) {
      this.files = files;
    }

    /** A value whose bytes are read from its data file when asked for. */
    private final class Stored extends KvMachine.Value {
      private final String key;
      private final DataFiles.Slot slot;

      Stored(String key, DataFiles.Slot slot) {
        super(null, slot.version());
        this.key = key;
        this.slot = slot;
      }

      @Override
      public long expiresAt() {
        return slot.expiresAt();
      }

      @Override
      public byte[] bytes() {
        return files.read(key, slot);
      }

      @Override
      int length() {
        return slot.valueLength();
      }
    }

    private KvMachine.Value view(String key, DataFiles.Slot s) {
      return s == null ? null : new Stored(key, s);
    }

    @Override
    public KvMachine.Value get(String key) {
      return view(key, files.get(key));
    }

    @Override
    public void put(String key, byte[] bytes, long version, long expiresAt) {
      files.put(key, bytes, version, expiresAt);
    }

    @Override
    public boolean remove(String key) {
      return files.remove(key);
    }

    @Override
    public int size() {
      return files.size();
    }

    @Override
    public Iterator<Map.Entry<String, KvMachine.Value>> from(String key, boolean inclusive) {
      Iterator<Map.Entry<String, DataFiles.Slot>> it =
          files.keys().tailMap(key, inclusive).entrySet().iterator();
      return new Iterator<>() {
        @Override
        public boolean hasNext() {
          return it.hasNext();
        }

        @Override
        public Map.Entry<String, KvMachine.Value> next() {
          Map.Entry<String, DataFiles.Slot> e = it.next();
          return new AbstractMap.SimpleImmutableEntry<>(
              e.getKey(), new Stored(e.getKey(), e.getValue()));
        }
      };
    }

    @Override
    public KvMachine.Value load(KvMachine.Value v) {
      return v instanceof Stored s ? KvMachine.Value.of(s.bytes(), s.version(), s.expiresAt()) : v;
    }

    @Override
    public Rebuild rebuild() {
      DataFiles.Rebuild r = files.rebuild();
      return new Rebuild() {
        @Override
        public KvMachine.Value get(String key) {
          return view(key, r.get(key));
        }

        @Override
        public void put(String key, byte[] bytes, long version) {
          r.put(key, bytes, version);
        }

        @Override
        public void expire(String key, long at) {
          r.expire(key, at);
        }

        @Override
        public int size() {
          return r.size();
        }

        @Override
        public void commit() {
          r.commit();
        }

        @Override
        public void abort() {
          r.abort();
        }
      };
    }
  }
}
