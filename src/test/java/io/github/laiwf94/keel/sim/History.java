package io.github.laiwf94.keel.sim;

import io.github.laiwf94.keel.kv.Command;
import io.github.laiwf94.keel.kv.KvMachine;
import java.util.ArrayList;
import java.util.List;

/**
 * A record of client operations with their call and return points. Points come from one counter so
 * ordering is exact. An operation that never got an answer keeps {@link #OPEN} as its return point:
 * it may have taken effect at any time after its call, or not at all.
 */
final class History {
  static final long OPEN = Long.MAX_VALUE;

  enum Kind {
    PUT(1),
    DELETE(2),
    GET(0),
    /** A read of every key in a range, in one page. Checked by {@link MapModel} only. */
    RANGE(3),
    /** A transaction of compares and writes on several keys. Checked by {@link MapModel} only. */
    TXN(4);

    /**
     * The number {@link Linearizability} stores for this kind. A field rather than a switch: the
     * checker codes the kind of every operation of a history, the kinds come in no predictable
     * order, and the branches of a switch on them cost a third of the time it took to read a key's
     * operations.
     */
    final byte code;

    Kind(int code) {
      this.code = (byte) code;
    }
  }

  /** Version that matches any version; used when an open write's version is unknown. */
  static final long ANY = -2;

  /** A key, value and version a range read returned. */
  record Item(String key, String value, long version) {
    @Override
    public String toString() {
      return key + "=" + value + "@" + version;
    }
  }

  static final class Op {
    final int id;
    final int client;
    final Kind kind;
    final String key;
    final String value;
    final long expected;
    final long call;
    long ret = OPEN;
    boolean ok;
    long version;
    String readValue;

    // Known only to the multi-key model (MapModel); a history without them is checked per key.
    /** A put's time to live in milliseconds, 0 for none. */
    long ttlMs;

    /** The range of a RANGE. */
    KvMachine.Range range;

    /** What a RANGE returned, in key order. */
    List<Item> items = List.of();

    /** The clauses and writes of a TXN. A failed TXN reports the failed clause as its version. */
    List<Command.Compare> compares = List.of();

    List<Command.Mutation> mutations = List.of();

    // Times on the replicated clock's scale (the simulator's milliseconds), when they are known.
    /** The timestamp the command carried, or -1. The clock is at least this once it applies. */
    long stamp = -1;

    /** The time of the answer, or {@link #OPEN}: the clock could not have passed it by then. */
    long answeredAt = OPEN;

    /** The replicated clock a read observed on the replica that served it, or -1. */
    long clock = -1;

    Op(int id, int client, Kind kind, String key, String value, long expected, long call) {
      this.id = id;
      this.client = client;
      this.kind = kind;
      this.key = key;
      this.value = value;
      this.expected = expected;
      this.call = call;
    }

    @Override
    public String toString() {
      String out = ret == OPEN ? "?" : (ok ? "ok" : "conflict") + "@" + version;
      if (kind == Kind.GET && ret != OPEN) {
        out = readValue + "@" + version;
      } else if (kind == Kind.RANGE && ret != OPEN) {
        out = items.toString();
      } else if (kind == Kind.TXN && ret != OPEN) {
        out = ok ? "ok@" + version : "compare " + version + " failed";
      }
      if (clock >= 0) {
        out += " clock " + clock;
      }
      return "c"
          + client
          + " "
          + kind
          + "("
          + args()
          + ") ["
          + call
          + ","
          + (ret == OPEN ? "inf" : ret)
          + "] -> "
          + out;
    }

    private String args() {
      if (kind == Kind.RANGE) {
        return "[" + range.start() + "," + range.end().orElse("") + ") prefix " + range.prefix();
      }
      if (kind == Kind.TXN) {
        StringBuilder b = new StringBuilder();
        for (Command.Compare c : compares) {
          b.append(c.key()).append(' ').append(c.relation()).append(' ');
          b.append(
              c.target() == Command.Target.VERSION ? Long.toString(c.version()) : text(c.value()));
          b.append("; ");
        }
        b.append("then");
        for (Command.Mutation m : mutations) {
          b.append(m.delete() ? " delete " + m.key() : " " + m.key() + "=" + text(m.value()));
          if (m.ttlMs() > 0) {
            b.append(" ttl ").append(m.ttlMs());
          }
        }
        return b.toString();
      }
      return key
          + (value == null ? "" : "=" + value)
          + (ttlMs == 0 ? "" : " ttl " + ttlMs)
          + (expected == -1 ? "" : " if " + expected);
    }

    private static String text(byte[] bytes) {
      return new String(bytes, java.nio.charset.StandardCharsets.UTF_8);
    }
  }

  final List<Op> ops = new ArrayList<>();
  private long clock;

  Op call(int client, Kind kind, String key, String value, long expected) {
    Op op = new Op(ops.size(), client, kind, key, value, expected, ++clock);
    ops.add(op);
    return op;
  }

  /** Starts a read of every key in {@code range}. */
  Op callRange(int client, KvMachine.Range range) {
    Op op = call(client, Kind.RANGE, null, null, -1);
    op.range = range;
    return op;
  }

  /** Starts a transaction. */
  Op callTxn(int client, List<Command.Compare> compares, List<Command.Mutation> mutations) {
    Op op = call(client, Kind.TXN, null, null, -1);
    op.compares = List.copyOf(compares);
    op.mutations = List.copyOf(mutations);
    return op;
  }

  /** A range read returned {@code items}, in key order. */
  void range(Op op, List<Item> items) {
    op.ok = true;
    op.items = List.copyOf(items);
    op.ret = ++clock;
  }

  /**
   * A write finished: {@code ok} if it applied, else it hit a version conflict. For a transaction,
   * {@code version} is the version it wrote, or the position of the first clause that failed.
   */
  void write(Op op, boolean ok, long version) {
    op.ok = ok;
    op.version = version;
    op.ret = ++clock;
  }

  /** A read returned {@code value} (null if absent) at {@code version} (0 if absent). */
  void read(Op op, String value, long version) {
    op.ok = true;
    op.readValue = value;
    op.version = version;
    op.ret = ++clock;
  }

  int completed() {
    return (int) ops.stream().filter(o -> o.ret != OPEN).count();
  }
}
