package io.github.laiwf94.keel.sim;

import io.github.laiwf94.keel.kv.Command;
import io.github.laiwf94.keel.kv.KvMachine;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * The linearizability model for histories that cannot be checked one key at a time: range reads and
 * transactions read or write several keys at one point, and a key with a time to live disappears
 * when the replicated clock passes its deadline, which any command on any key can move. {@link
 * Linearizability#check} hands such a history here, and the whole map is one partition.
 *
 * <p>The search is Wing and Gong with Lowe's cache, as in {@link LinearizabilityReference}, over
 * sets of states. A state is every key's value and version, plus two numbers that hold across keys:
 * a lower bound on the replicated clock, and the highest version a linearized write is known to
 * have made. Versions are log indexes, so writes that succeed must report rising versions in the
 * order they are linearized, whatever keys they touch.
 *
 * <p>Time to live. The replicated clock is the largest command timestamp applied. The simulator
 * stamps commands with its own time, so at the point an operation takes effect the clock is at
 * least the floor of the state and the command's own stamp, and at most the time it was answered; a
 * read reports the exact clock of the replica that served it. A key put with a TTL at a clock in
 * {@code [lo, hi]} expires at a deadline in {@code [lo + ttl, hi + ttl]}, and is gone exactly when
 * the clock has reached its deadline. Where an operation that looks at the key cannot tell from the
 * bounds whether that has happened, the model forks: in one state the key is still there and both
 * its deadline and the clock are narrowed to keep the clock below it; in the other it is gone for
 * good and the clock floor rises to the earliest deadline it could have had. The bounds lose some
 * precision, never a correct behaviour: anything the store may do, the model allows.
 *
 * <p>An open operation (no answer) may take effect at any point after its call, or never, which the
 * search covers by placing it last. An open write's version is unknown until a read reports it, as
 * in {@link Linearizability}.
 */
final class MapModel {
  private MapModel() {}

  /** A deadline that is never reached: the key has no TTL. Also an unknown upper bound. */
  static final long NEVER = Long.MAX_VALUE;

  /** Whether {@code ops} need this model rather than the per-key search. */
  static boolean needed(List<History.Op> ops) {
    for (History.Op op : ops) {
      if (op.kind == History.Kind.RANGE || op.kind == History.Kind.TXN || op.ttlMs > 0) {
        return true;
      }
    }
    return false;
  }

  /**
   * A key's value and version, and the bounds on its deadline: {@code dLo == NEVER} for a key
   * without a TTL, {@code dHi == NEVER} when no upper bound is known.
   */
  record Cell(String value, long version, long dLo, long dHi) {
    boolean expires() {
      return dLo != NEVER;
    }

    @Override
    public String toString() {
      String v = value + "@" + (version == History.ANY ? "?" : Long.toString(version));
      return expires() ? v + " expires in [" + dLo + "," + (dHi == NEVER ? "inf" : dHi) + "]" : v;
    }
  }

  /**
   * The store at a point of a linearization: the keys present (an expired key may still be here
   * until an operation looks at it), the least the clock can be, and the highest version written.
   */
  record State(Map<String, Cell> cells, long floor, long last) {
    static final State EMPTY = new State(Map.of(), 0, 0);
  }

  /** A state being changed by one operation, with the bounds on the clock when it applies. */
  private static final class View {
    final Map<String, Cell> cells;
    long lo;
    long hi;
    long last;

    View(Map<String, Cell> cells, long lo, long hi, long last) {
      this.cells = cells;
      this.lo = lo;
      this.hi = hi;
      this.last = last;
    }

    View copy() {
      return new View(new HashMap<>(cells), lo, hi, last);
    }

    State state() {
      return new State(Map.copyOf(cells), lo, last);
    }

    /** The key's version: 0 if it is absent, {@link History#ANY} if not known yet. */
    long version(String key) {
      Cell c = cells.get(key);
      return c == null ? 0 : c.version();
    }

    /** Whether the key's version could be {@code v}; binds an unknown one to it. */
    boolean versionIs(String key, long v) {
      Cell c = cells.get(key);
      if (c == null) {
        return v == 0;
      }
      if (c.version() == History.ANY) {
        if (v <= 0) {
          return false;
        }
        cells.put(key, new Cell(c.value(), v, c.dLo(), c.dHi()));
        last = Math.max(last, v);
        return true;
      }
      return c.version() == v;
    }

    /** Writes {@code value} at {@code version}, with a deadline if {@code ttlMs} is positive. */
    void put(String key, String value, long version, long ttlMs) {
      if (ttlMs > 0) {
        long dHi = hi > NEVER - ttlMs ? NEVER : hi + ttlMs;
        cells.put(key, new Cell(value, version, lo + ttlMs, dHi));
      } else {
        cells.put(key, new Cell(value, version, NEVER, NEVER));
      }
    }
  }

  /** Every state {@code op} can lead to from {@code s}; empty if it fits none. */
  static List<State> step(State s, History.Op op) {
    long lo;
    long hi;
    if (op.kind == History.Kind.GET || op.kind == History.Kind.RANGE) {
      if (op.clock >= 0) {
        if (op.clock < s.floor()) {
          return List.of(); // the clock never goes back
        }
        lo = op.clock;
        hi = op.clock;
      } else {
        lo = s.floor();
        hi = op.answeredAt;
      }
    } else {
      lo = Math.max(s.floor(), op.stamp);
      hi = op.answeredAt;
    }
    if (lo > hi) {
      return List.of();
    }
    List<View> views = new ArrayList<>(2);
    views.add(new View(new HashMap<>(s.cells()), lo, hi, s.last()));
    List<View> out = new ArrayList<>(2);
    boolean open = op.ret == History.OPEN;
    switch (op.kind) {
      case GET -> get(op, resolve(views, op.key), out);
      case RANGE -> range(op, views, out);
      case PUT, DELETE -> {
        if (open) {
          openWrite(op, views.get(0), out);
        } else {
          write(op, views.get(0), out);
        }
      }
      case TXN -> txn(op, views, out);
    }
    List<State> states = new ArrayList<>(out.size());
    for (View v : out) {
      states.add(v.state());
    }
    return states;
  }

  /**
   * Splits each view on whether {@code key} has expired by the clock of the operation, where the
   * bounds allow both, and narrows the bounds to fit each case.
   */
  private static List<View> resolve(List<View> views, String key) {
    List<View> out = new ArrayList<>(views.size() + 1);
    for (View v : views) {
      Cell c = v.cells.get(key);
      if (c == null || !c.expires()) {
        out.add(v);
        continue;
      }
      boolean live = v.lo < c.dHi(); // the clock can be below the deadline
      boolean gone = c.dLo() <= v.hi; // the clock can have reached it
      if (gone) {
        View g = live ? v.copy() : v;
        g.cells.remove(key);
        g.lo = Math.max(g.lo, c.dLo());
        out.add(g);
      }
      if (live) {
        v.cells.put(key, new Cell(c.value(), c.version(), Math.max(c.dLo(), v.lo + 1), c.dHi()));
        if (c.dHi() != NEVER) {
          v.hi = Math.min(v.hi, c.dHi() - 1);
        }
        out.add(v);
      }
    }
    return out;
  }

  private static void get(History.Op op, List<View> views, List<View> out) {
    for (View v : views) {
      Cell c = v.cells.get(op.key);
      boolean fits =
          op.readValue == null
              ? c == null && op.version == 0
              : c != null && op.readValue.equals(c.value()) && v.versionIs(op.key, op.version);
      if (fits) {
        out.add(v);
      }
    }
  }

  private static void range(History.Op op, List<View> views, List<View> out) {
    List<String> keys = new ArrayList<>();
    for (String k : views.get(0).cells.keySet()) {
      if (op.range.contains(k)) {
        keys.add(k);
      }
    }
    keys.sort(KvMachine.KEY_ORDER);
    for (String k : keys) {
      views = resolve(views, k);
    }
    for (View v : views) {
      List<String> live = new ArrayList<>();
      for (String k : keys) {
        if (v.cells.containsKey(k)) {
          live.add(k);
        }
      }
      if (live.size() != op.items.size()) {
        continue;
      }
      boolean fits = true;
      for (int i = 0; i < live.size() && fits; i++) {
        History.Item item = op.items.get(i);
        String k = live.get(i);
        fits =
            item.key().equals(k)
                && Objects.equals(item.value(), v.cells.get(k).value())
                && v.versionIs(k, item.version());
      }
      if (fits) {
        out.add(v);
      }
    }
  }

  /** An answered put or delete: applied at the version it reports, or a conflict. */
  private static void write(History.Op op, View v, List<View> out) {
    boolean conditional = op.expected != -1;
    // An unconditional put replaces the key whether or not it has expired.
    List<View> views =
        conditional || op.kind == History.Kind.DELETE ? resolve(List.of(v), op.key) : List.of(v);
    for (View w : views) {
      if (!op.ok) {
        if (conditional && op.expected != op.version && w.versionIs(op.key, op.version)) {
          out.add(w);
        }
        continue;
      }
      if (conditional && !w.versionIs(op.key, op.expected)) {
        continue;
      }
      if (op.kind == History.Kind.DELETE) {
        // A delete reports the version it removed, 0 if the key was absent.
        if (w.versionIs(op.key, op.version)) {
          w.cells.remove(op.key);
          out.add(w);
        }
      } else if (op.version > w.last) {
        w.put(op.key, op.value, op.version, op.ttlMs);
        w.last = op.version;
        out.add(w);
      }
    }
  }

  /** An unanswered put or delete: a conditional one may or may not have matched. */
  private static void openWrite(History.Op op, View v, List<View> out) {
    List<View> views = op.expected == -1 ? List.of(v) : resolve(List.of(v), op.key);
    for (View w : views) {
      long current = w.version(op.key);
      boolean applies = op.expected == -1 || current == op.expected;
      if (current == History.ANY && op.expected != -1) {
        out.add(w.copy()); // it did not match
        applies = op.expected > 0;
      }
      if (applies) {
        if (op.kind == History.Kind.DELETE) {
          w.cells.remove(op.key);
        } else {
          w.put(op.key, op.value, History.ANY, op.ttlMs);
        }
      }
      out.add(w);
    }
  }

  private static final int FAILS = 0;
  private static final int HOLDS = 1;
  private static final int UNKNOWN = 2;

  /** Whether a clause holds in {@code v}: {@link #HOLDS}, {@link #FAILS} or {@link #UNKNOWN}. */
  private static int test(View v, Command.Compare cmp) {
    Cell c = v.cells.get(cmp.key());
    if (cmp.target() == Command.Target.VALUE) {
      if (c == null) {
        return FAILS; // a value clause on an absent key never holds
      }
      byte[] value = c.value().getBytes(StandardCharsets.UTF_8);
      return cmp.relation().holds(Arrays.compareUnsigned(value, cmp.value())) ? HOLDS : FAILS;
    }
    long version = c == null ? 0 : c.version();
    if (version == History.ANY) {
      // Unknown, but a present key's version is at least 1.
      if (cmp.version() > 0) {
        return UNKNOWN;
      }
      version = 1;
    }
    return cmp.relation().holds(Long.compare(version, cmp.version())) ? HOLDS : FAILS;
  }

  /** Whether the clause can hold in {@code v}; binds an unknown version an EQUAL clause names. */
  private static boolean canHold(View v, Command.Compare cmp) {
    int t = test(v, cmp);
    if (t == UNKNOWN && cmp.relation() == Command.Relation.EQUAL) {
      return v.versionIs(cmp.key(), cmp.version());
    }
    return t != FAILS;
  }

  private static void txn(History.Op op, List<View> views, List<View> out) {
    List<String> keys = new ArrayList<>();
    for (Command.Compare c : op.compares) {
      if (!keys.contains(c.key())) {
        keys.add(c.key());
        views = resolve(views, c.key());
      }
    }
    boolean open = op.ret == History.OPEN;
    for (View v : views) {
      if (open) {
        boolean canApply = true;
        boolean canFail = false;
        for (Command.Compare c : op.compares) {
          int t = test(v, c);
          canApply &= t != FAILS;
          canFail |= t != HOLDS;
        }
        if (canFail) {
          out.add(canApply ? v.copy() : v);
        }
        if (canApply) {
          mutate(v, op.mutations, History.ANY);
          out.add(v);
        }
      } else if (op.ok) {
        boolean fits = op.version > v.last;
        for (int i = 0; i < op.compares.size() && fits; i++) {
          fits = canHold(v, op.compares.get(i));
        }
        if (fits) {
          mutate(v, op.mutations, op.version);
          v.last = op.version;
          out.add(v);
        }
      } else {
        int failed = (int) op.version;
        boolean fits = op.version >= 0 && op.version < op.compares.size();
        for (int i = 0; i < failed && fits; i++) {
          fits = canHold(v, op.compares.get(i));
        }
        if (fits && test(v, op.compares.get(failed)) != HOLDS) {
          out.add(v);
        }
      }
    }
  }

  private static void mutate(View v, List<Command.Mutation> mutations, long version) {
    for (Command.Mutation m : mutations) {
      if (m.delete()) {
        v.cells.remove(m.key());
      } else {
        v.put(m.key(), new String(m.value(), StandardCharsets.UTF_8), version, m.ttlMs());
      }
    }
  }

  // The search.

  /**
   * A configuration: the answered operations placed, by return rank, and the state set. Every rank
   * below {@code first} is placed, so only the few placed beyond it are kept, as bits from {@code
   * first}: a failed search can leave tens of thousands of these behind.
   */
  private static final class Placed {
    private final int first;
    private final long[] beyond;
    private final Set<State> states;

    private Placed(int first, long[] beyond, Set<State> states) {
      this.first = first;
      this.beyond = beyond;
      this.states = states;
    }

    static Placed of(BitSet placed, Set<State> states) {
      int first = placed.nextClearBit(0);
      return new Placed(first, placed.get(first, placed.length()).toLongArray(), states);
    }

    @Override
    public boolean equals(Object o) {
      return o instanceof Placed p
          && p.first == first
          && Arrays.equals(p.beyond, beyond)
          && p.states.equals(states);
    }

    @Override
    public int hashCode() {
      return (first * 31 + Arrays.hashCode(beyond)) * 31 + states.hashCode();
    }
  }

  /** The sets of unanswered operations applied by the failed searches of one configuration. */
  private static final class Failures {
    private final int words;
    private long[] sets;
    private int count;

    Failures(int words) {
      this.words = words;
      this.sets = new long[words];
    }

    void add(BitSet applied) {
      if ((count + 1) * words > sets.length) {
        sets = Arrays.copyOf(sets, 2 * sets.length);
      }
      long[] bits = applied.toLongArray();
      System.arraycopy(bits, 0, sets, count * words, bits.length);
      count++;
    }

    /** Whether one of them applied no more than {@code applied}. */
    boolean covers(BitSet applied) {
      long[] bits = applied.toLongArray();
      for (int c = 0; c < count; c++) {
        boolean subset = true;
        for (int w = 0; w < words && subset; w++) {
          long have = w < bits.length ? bits[w] : 0;
          subset = (sets[c * words + w] & ~have) == 0;
        }
        if (subset) {
          return true;
        }
      }
      return false;
    }
  }

  /** A step of the search: the state set it reached, and the moves left to try from there. */
  private static final class Frame {
    final Set<State> states;
    final int move; // how it was reached: a return rank, or -1 - i for open operation i
    int[] moves;
    int next;

    Frame(Set<State> states, int move) {
      this.states = states;
      this.move = move;
    }
  }

  /**
   * A description of why {@code ops} is not linearizable, or empty if it is.
   *
   * <p>A depth-first search places one operation at a time. Its moves from a configuration are the
   * answered operations called before the earliest answer not yet placed, in call order, then the
   * unanswered ones called before it. An unanswered operation never has to be placed, so it is
   * tried only once the answered ones are, and the search succeeds as soon as every answered
   * operation is placed. A configuration whose search failed is remembered with the unanswered
   * operations it had applied: reached again with the same answered operations and states and at
   * least those applied, it has no more choices than before and is pruned. Lowe's cache, which
   * keeps the set of every operation placed, would instead search each subset of them again, which
   * a run where many writes went unanswered while the cluster was down cannot afford.
   */
  static Optional<String> check(List<History.Op> ops) {
    List<History.Op> answered = new ArrayList<>();
    List<History.Op> opens = new ArrayList<>();
    for (History.Op op : ops) {
      if (op.ret != History.OPEN) {
        answered.add(op);
      } else if (op.kind != History.Kind.GET && op.kind != History.Kind.RANGE) {
        opens.add(op); // an unanswered read changes nothing and constrains nothing
      }
    }
    answered.sort((a, b) -> Long.compare(a.ret, b.ret));
    opens.sort((a, b) -> Long.compare(a.call, b.call));
    int n = answered.size();
    History.Op[] byRank = answered.toArray(new History.Op[0]);
    Integer[] boxed = new Integer[n];
    for (int r = 0; r < n; r++) {
      boxed[r] = r;
    }
    Arrays.sort(boxed, (a, b) -> Long.compare(byRank[a].call, byRank[b].call));
    int[] byCall = new int[n]; // return ranks in call order
    int[] callPos = new int[n];
    for (int i = 0; i < n; i++) {
      byCall[i] = boxed[i];
      callPos[boxed[i]] = i;
    }

    // An unanswered write can take effect only before the next answered write of its client: that
    // one carries a later sequence number of the same session, after which the store refuses the
    // earlier request as stale. If the session expired instead, the client registered again before
    // its next write, and the expired session's requests can no longer apply.
    int[] deadline = new int[opens.size()];
    for (int i = 0; i < opens.size(); i++) {
      History.Op open = opens.get(i);
      deadline[i] = -1;
      for (int r = 0; r < n; r++) {
        History.Op op = byRank[r];
        if (op.client == open.client
            && op.kind != History.Kind.GET
            && op.kind != History.Kind.RANGE
            && op.call > open.call) {
          deadline[i] = r; // the first by return is the first by call: a client runs one at a time
          break;
        }
      }
    }

    BitSet placed = new BitSet(n); // by return rank
    BitSet placedByCall = new BitSet(n);
    BitSet applied = new BitSet(opens.size());
    Map<Placed, Failures> failed = new HashMap<>();
    Map<Set<State>, Set<State>> interned = new HashMap<>(); // so that equal sets are kept once
    int words = Math.max(1, (opens.size() + 63) / 64);
    List<Frame> stack = new ArrayList<>();
    stack.add(new Frame(Set.of(State.EMPTY), Integer.MIN_VALUE));
    int deepest = -1;
    String report = "";
    while (true) {
      Frame f = stack.get(stack.size() - 1);
      if (f.moves == null) {
        int first = placed.nextClearBit(0);
        if (first >= n) {
          return Optional.empty();
        }
        f.moves =
            moves(
                byRank, byCall, opens, deadline, placed, placedByCall, applied, byRank[first].ret);
      }
      if (f.next < f.moves.length) {
        int move = f.moves[f.next++];
        History.Op op = move >= 0 ? byRank[move] : opens.get(-1 - move);
        Set<State> next = stepAll(f.states, op);
        if (next.isEmpty()) {
          continue;
        }
        place(move, placed, placedByCall, applied, callPos, true);
        Failures known = failed.get(Placed.of(placed, next));
        if (known != null && known.covers(applied)) {
          place(move, placed, placedByCall, applied, callPos, false);
          continue;
        }
        stack.add(new Frame(next, move));
        continue;
      }
      // Every move from here failed.
      if (stack.size() > deepest) {
        deepest = stack.size();
        report = report(byRank[placed.nextClearBit(0)], f, byRank, opens, placed.cardinality());
      }
      Set<State> states = interned.computeIfAbsent(f.states, k -> k);
      failed.computeIfAbsent(Placed.of(placed, states), k -> new Failures(words)).add(applied);
      stack.remove(stack.size() - 1);
      if (stack.isEmpty()) {
        return Optional.of(report);
      }
      place(f.move, placed, placedByCall, applied, callPos, false);
    }
  }

  /** The moves from a configuration whose earliest answer not yet placed is at {@code bound}. */
  private static int[] moves(
      History.Op[] byRank,
      int[] byCall,
      List<History.Op> opens,
      int[] deadline,
      BitSet placed,
      BitSet placedByCall,
      BitSet applied,
      long bound) {
    int[] out = new int[8];
    int k = 0;
    for (int i = placedByCall.nextClearBit(0); i < byCall.length; i++) {
      History.Op op = byRank[byCall[i]];
      if (op.call > bound) {
        break;
      }
      if (!placedByCall.get(i)) {
        if (k == out.length) {
          out = Arrays.copyOf(out, 2 * k);
        }
        out[k++] = byCall[i];
      }
    }
    for (int i = applied.nextClearBit(0); i < opens.size(); i = applied.nextClearBit(i + 1)) {
      if (opens.get(i).call > bound) {
        break;
      }
      if (deadline[i] >= 0 && placed.get(deadline[i])) {
        continue; // too late: the client's next write has taken effect
      }
      if (k == out.length) {
        out = Arrays.copyOf(out, 2 * k);
      }
      out[k++] = -1 - i;
    }
    return Arrays.copyOf(out, k);
  }

  private static void place(
      int move, BitSet placed, BitSet placedByCall, BitSet applied, int[] callPos, boolean on) {
    if (move >= 0) {
      placed.set(move, on);
      placedByCall.set(callPos[move], on);
    } else {
      applied.set(-1 - move, on);
    }
  }

  /**
   * Every state {@code op} can lead to from any of {@code states}, without those another one {@link
   * #covers covers}.
   */
  private static Set<State> stepAll(Set<State> states, History.Op op) {
    Set<State> out = new HashSet<>();
    for (State s : states) {
      out.addAll(step(s, op));
    }
    if (out.size() < 2) {
      return out;
    }
    List<State> all = new ArrayList<>(out);
    Set<State> kept = new HashSet<>();
    for (State a : all) {
      boolean covered = false;
      for (State b : all) {
        // Two different states never cover each other: that would make every field equal.
        if (!b.equals(a) && covers(b, a)) {
          covered = true;
          break;
        }
      }
      if (!covered) {
        kept.add(a);
      }
    }
    return kept;
  }

  /**
   * Whether {@code b} allows everything {@code a} does from here on: the same keys, values and
   * versions, every deadline at least as loosely bounded, and a clock floor and a last version no
   * higher. Every bound the model checks is then at least as easy to meet in {@code b}, and every
   * step keeps that so, so the search can drop {@code a}.
   */
  static boolean covers(State b, State a) {
    if (b.floor() > a.floor() || b.last() > a.last() || b.cells().size() != a.cells().size()) {
      return false;
    }
    for (Map.Entry<String, Cell> e : a.cells().entrySet()) {
      Cell x = e.getValue();
      Cell y = b.cells().get(e.getKey());
      if (y == null
          || y.version() != x.version()
          || !y.value().equals(x.value())
          || y.dLo() > x.dLo()
          || y.dHi() < x.dHi()) {
        return false;
      }
    }
    return true;
  }

  /** What the search saw where it got furthest: the answer it could not reach, and why. */
  private static String report(
      History.Op stuck, Frame f, History.Op[] byRank, List<History.Op> opens, int placed) {
    StringBuilder b = new StringBuilder("not linearizable across keys: after ");
    b.append(placed).append(" answered operations, none of the moves left explains\n  ");
    b.append(stuck).append("\nstates:");
    for (State s : f.states) {
      b.append("\n  ").append(new java.util.TreeMap<>(s.cells()));
      b.append(" clock >= ").append(s.floor()).append(", last write @").append(s.last());
    }
    b.append("\nmoves tried:");
    for (int move : f.moves) {
      b.append("\n  ").append(move >= 0 ? byRank[move] : opens.get(-1 - move));
    }
    return b.toString();
  }
}
