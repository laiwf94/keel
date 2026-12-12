package io.github.laiwf94.keel.sim;

import java.lang.ref.SoftReference;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ForkJoinTask;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * Checks that a key-value history is linearizable: that every operation can be placed at one point
 * between its call and return so that the sequence obeys the store's sequential specification.
 *
 * <p>This is the algorithm of Wing and Gong as improved by Lowe ("Testing for linearizability",
 * 2017): a depth-first search over the call/return list that linearizes pending calls one at a time
 * and backtracks when a return is reached before its call was linearized, with a cache of visited
 * configurations. Porcupine and Knossos use the same approach. Five things keep it fast on long
 * histories:
 *
 * <ul>
 *   <li>P-compositionality (Horn and Kroening, "Faster linearizability checking via
 *       P-compositionality", 2015): a history of a map is linearizable exactly when the history of
 *       each key is, so each key is a partition, checked on its own and in parallel.
 *   <li>Compact, hashed configurations: a visited configuration is the return-order prefix of
 *       answered operations that is linearized, a window of at most one operation per concurrent
 *       client beyond it, and the state set. The cost of a step does not grow with the length of
 *       the history, as copying a bit set of every operation did.
 *   <li>Only finished configurations are cached. One still being searched is an ancestor on the
 *       stack, and the only ancestors a move can lead back to are found by looking down the stack.
 *       A search that never backtracks hashes nothing, and one that fails hashes each configuration
 *       once, when it is done.
 *   <li>An early cut-off on unanswered operations: unanswered reads and writes nobody could observe
 *       are dropped, the search stops once every answered operation is placed, unanswered writes
 *       are tried last, and a configuration reached with more of them applied than before is
 *       pruned, so they no longer multiply the work of a failing search.
 *   <li>Pins: an answered read or applied write that runs alone, called after every operation
 *       before it returned, leaves one configuration that every linearization goes through. A
 *       search that fails below a pin it reached with nothing unanswered applied fails everywhere,
 *       so it stops there instead of backtracking through the whole history, and a long key is cut
 *       at pins into stretches that are searched in parallel.
 * </ul>
 *
 * <p>The rest is the cost of a step. Most steps are first moves, which a forward pass makes with
 * one state and no stack, handing over to the full search only where it gets stuck ({@link
 * Search.Stretch}). Its moves need not be the search's: it places a read or a conflict that fits at
 * once, since that leaves the state as it is, and otherwise the write that comes first in the log,
 * and so gets stuck about once in 2,500 operations instead of once in 25. Each operation of a key
 * is read once, into arrays by its position in the input, and both the forward pass and the walks
 * read them there through each rank's position; the operations it may try at each point are found
 * for every return by looking back a few ranks, the cache and the stack are arrays, and a set of
 * states is a small sorted array, so that a step is a few array reads and allocates at most the
 * state it produces. A state's hash is computed only once a search caches it, and unanswered writes
 * are compared by numbers rather than by their values: for a long history each value is a string
 * somewhere else in memory, and reading it is usually a cache miss. For the same reason a report of
 * a violation reads only the operations it shows.
 *
 * <p>{@link LinearizabilityReference} keeps the search as it was before, as an oracle.
 *
 * <p>The model is a register that also tracks versions. Versions are log indexes, so a put must
 * produce a version above the current one and a conditional write must see exactly the version it
 * expected. An open operation (no reply) has a known effect but an unknown version, written as
 * {@link History#ANY}; the first later operation that reports a concrete version binds it. Because
 * an open conditional write on a state with an unknown version may or may not have matched, the
 * model is nondeterministic, and the search runs over sets of states (the powerset construction
 * Porcupine also uses).
 *
 * <p>Range reads, transactions and keys with a time to live break the partition by key: the first
 * two read or write several keys at one point, and an expiring key changes when the replicated
 * clock moves, which a command on any key can do. A history with any of them is checked by {@link
 * MapModel}, over the whole map at once.
 */
final class Linearizability {
  private Linearizability() {}

  /**
   * A value and its version. The hash is computed on first use and kept, since the search hashes
   * states a lot once it backtracks, but a search that never does should not pay for it: hashing
   * the value reads the string, which for a long history is usually a cache miss.
   */
  static final class State {
    static final State ABSENT = new State(null, 0);

    private final String value;
    private final long version;
    private int hash; // 0 until computed, like String's

    State(String value, long version) {
      this.value = value;
      this.version = version;
    }

    String value() {
      return value;
    }

    long version() {
      return version;
    }

    boolean known() {
      return version != History.ANY;
    }

    /** Whether the stored version could be {@code v}. */
    boolean couldBe(long v) {
      return !known() || version == v;
    }

    @Override
    public boolean equals(Object o) {
      return o instanceof State s && s.version == version && Objects.equals(s.value, value);
    }

    @Override
    public int hashCode() {
      int h = hash;
      if (h == 0) {
        h = Objects.hashCode(value) * 31 + Long.hashCode(version);
        hash = h; // a benign race: every thread computes the same value
      }
      return h;
    }

    @Override
    public String toString() {
      return value + "@" + (known() ? Long.toString(version) : "?");
    }

    /** A total order, used to keep a set of states as a sorted array. */
    static int compare(State a, State b) {
      int ha = a.hashCode();
      int hb = b.hashCode();
      if (ha != hb) {
        return Integer.compare(ha, hb);
      }
      if (a.version != b.version) {
        return Long.compare(a.version, b.version);
      }
      if (a.value == null || b.value == null) {
        return a.value == null ? (b.value == null ? 0 : -1) : 1;
      }
      return a.value.compareTo(b.value);
    }
  }

  /** Every state {@code op} can lead to from {@code s} given what it observed; empty if none. */
  static List<State> step(State s, History.Op op) {
    boolean open = op.ret == History.OPEN;
    String value = op.kind == History.Kind.GET ? op.readValue : op.value;
    if (forks(s, op.kind, open, op.expected)) {
      return List.of(effect(op.kind, value, History.ANY), s);
    }
    State next = next(s, op.kind, open, op.ok, op.expected, op.version, value);
    return next == null ? List.of() : List.of(next);
  }

  /**
   * Whether an operation leads from {@code s} to two states: an open conditional write on a state
   * whose version is unknown may or may not have matched.
   */
  private static boolean forks(State s, History.Kind kind, boolean open, long expected) {
    return open && kind != History.Kind.GET && expected != -1 && !s.known();
  }

  /**
   * The state an operation leads to from {@code s} when it does not {@link #forks fork}, or null if
   * it does not fit. The operation is given by its fields: {@code value} is what a put wrote or a
   * read returned.
   */
  private static State next(
      State s,
      History.Kind kind,
      boolean open,
      boolean ok,
      long expected,
      long version,
      String value) {
    if (kind == History.Kind.GET) {
      if (open) {
        return s;
      }
      boolean fits = Objects.equals(s.value(), value) && s.couldBe(version);
      return fits ? withVersion(s, version) : null;
    }
    if (open) {
      // A conditional write on a known state applies only if the condition holds.
      boolean applies = expected == -1 || s.version() == expected;
      return applies ? effect(kind, value, History.ANY) : s;
    }
    if (!ok) {
      // A conflict reports the version it found, which differs from the one expected.
      boolean fits = s.couldBe(version) && expected != version;
      return fits ? withVersion(s, version) : null;
    }
    if (expected != -1 && !s.couldBe(expected)) {
      return null;
    }
    if (kind == History.Kind.DELETE) {
      // A delete reports the version it removed.
      boolean fits = s.couldBe(version) && (expected == -1 || expected == version);
      return fits ? State.ABSENT : null;
    }
    long before = s.known() ? s.version() : expected;
    boolean newer = before == -1 || version > before;
    return newer ? effect(kind, value, version) : null;
  }

  private static State withVersion(State s, long version) {
    return s.version() == version ? s : new State(s.value(), version);
  }

  private static State effect(History.Kind kind, String value, long version) {
    return kind == History.Kind.PUT ? new State(value, version) : State.ABSENT;
  }

  private static final State[] NO_STATES = new State[0];

  /**
   * Applies an operation to every state in {@code states}; empty if it fits none of them. A set of
   * states is a sorted array without duplicates ({@link State#compare}), so that equal sets are
   * equal arrays. The usual case, one state in and one out, allocates at most the new state.
   */
  private static State[] stepAll(
      State[] states,
      History.Kind kind,
      boolean open,
      boolean ok,
      long expected,
      long version,
      String value) {
    if (states.length == 1) {
      State s = states[0];
      if (forks(s, kind, open, expected)) {
        return sorted(new State[] {effect(kind, value, History.ANY), s}, 2);
      }
      State t = next(s, kind, open, ok, expected, version, value);
      return t == null ? NO_STATES : t.equals(s) ? states : new State[] {t};
    }
    State[] out = new State[2 * states.length];
    int n = 0;
    for (State s : states) {
      if (forks(s, kind, open, expected)) {
        out[n++] = effect(kind, value, History.ANY);
        out[n++] = s;
      } else {
        State t = next(s, kind, open, ok, expected, version, value);
        if (t != null) {
          out[n++] = t;
        }
      }
    }
    return sorted(out, n);
  }

  /** The first {@code n} states of {@code out}, sorted and without duplicates. */
  private static State[] sorted(State[] out, int n) {
    int m = 0;
    for (int i = 0; i < n; i++) {
      State v = out[i];
      int j = m - 1;
      while (j >= 0 && State.compare(out[j], v) > 0) {
        j--;
      }
      if (j >= 0 && State.compare(out[j], v) == 0) {
        continue; // a duplicate
      }
      System.arraycopy(out, j + 1, out, j + 2, m - j - 1);
      out[j + 1] = v;
      m++;
    }
    return m == 0 ? NO_STATES : m == out.length ? out : Arrays.copyOf(out, m);
  }

  /**
   * Returns a description of the first key, in key order, whose history is not linearizable. Keys
   * of a long history are checked in parallel, since each is a partition of its own. A history with
   * range reads, transactions or TTLs is checked as a whole by {@link MapModel}.
   */
  static Optional<String> check(List<History.Op> ops) {
    return check(ops, true);
  }

  /**
   * As {@link #check(List)}; without the {@code forward} pass, each stretch is searched by one
   * {@link Search.Walk}, which gives the same answer and the same report more slowly.
   */
  static Optional<String> check(List<History.Op> ops, boolean forward) {
    if (MapModel.needed(ops)) {
      return MapModel.check(ops);
    }
    Partition f = new Partition(ops.toArray());
    int keys = f.names.size();
    Integer[] order = new Integer[keys];
    for (int k = 0; k < keys; k++) {
      order[k] = k;
    }
    Arrays.sort(order, Comparator.comparing(f.names::get));
    // Each key is set up and searched by one task, so that a thread with no key of its own to set
    // up, when there are fewer keys than threads, takes part in the searches of the keys that are
    // ready instead of waiting for the rest to be set up.
    List<String> names = f.names;
    // An array splits evenly between threads; a TreeMap of a few keys may not split at all.
    Stream<Integer> stream = Arrays.stream(order);
    if (keys > 1 && f.parallel) {
      stream = stream.parallel();
    }
    return stream
        .map(k -> new Search(f, f.start[k], f.start[k + 1], forward).verdict(names.get(k)))
        .toList()
        .stream()
        .flatMap(Optional::stream)
        .findFirst();
  }

  /**
   * The operations of each key, by position in the input and in input order: those of key k are
   * {@code members[start[k]]} to {@code members[start[k + 1] - 1]}. Only the keys are read here;
   * each key's search reads the rest of its own operations, in input order, which is the order they
   * lie in memory when a history is built one operation at a time, so that the reads stream instead
   * of jumping. A long history is read in parallel in chunks of {@code 2^BITS}. Each chunk numbers
   * the keys it meets on its own, starting from the keys of the first few operations, and its
   * numbers are mapped to the global ones afterwards if they differ; each then counts its
   * operations of each key, and places them, at offsets that follow from all the counts.
   */
  private static final class Partition {
    static final int BITS = 13;

    final Object[] ops; // History.Op, as ArrayList.toArray copies them without a check of each
    final List<String> names;
    final boolean parallel;
    final int[] start;
    final int[] members;

    Partition(Object[] ops) {
      this.ops = ops;
      int n = ops.length;
      int chunks = (n + (1 << BITS) - 1) >>> BITS;
      parallel = n >= PARALLEL_FROM;
      Keys seed = new Keys();
      for (int i = 0; i < Math.min(n, 256); i++) {
        seed.id(((History.Op) ops[i]).key);
      }
      int[] keyOf = new int[n];
      Keys[] local = new Keys[chunks];
      int[][] counts = new int[chunks][];
      chunks(chunks, c -> local[c] = read(c, seed.copy(), keyOf));
      for (int c = 0; c < chunks; c++) {
        int[] ids = new int[local[c].names.size()];
        boolean same = true;
        for (int k = 0; k < ids.length; k++) {
          ids[k] = seed.id(local[c].names.get(k));
          same &= ids[k] == k;
        }
        for (int i = c << BITS, to = Math.min(n, (c + 1) << BITS); i < to && !same; i++) {
          keyOf[i] = ids[keyOf[i]];
        }
      }
      names = seed.names;
      int keys = names.size();
      chunks(
          chunks,
          c -> {
            int[] count = new int[keys];
            for (int i = c << BITS, to = Math.min(n, (c + 1) << BITS); i < to; i++) {
              count[keyOf[i]]++;
            }
            counts[c] = count;
          });
      // Each chunk's count becomes where its first operation of each key goes.
      start = new int[keys + 1];
      for (int k = 0; k < keys; k++) {
        int at = start[k];
        for (int[] count : counts) {
          int size = count[k];
          count[k] = at;
          at += size;
        }
        start[k + 1] = at;
      }
      members = new int[n];
      chunks(
          chunks,
          c -> {
            int[] at = counts[c];
            for (int i = c << BITS, to = Math.min(n, (c + 1) << BITS); i < to; i++) {
              members[at[keyOf[i]]++] = i;
            }
          });
    }

    private void chunks(int chunks, java.util.function.IntConsumer task) {
      IntStream range = IntStream.range(0, chunks);
      (parallel ? range.parallel() : range).forEach(task);
    }

    private Keys read(int c, Keys keys, int[] keyOf) {
      for (int i = c << BITS, to = Math.min(ops.length, (c + 1) << BITS); i < to; i++) {
        keyOf[i] = keys.id(((History.Op) ops[i]).key);
      }
      return keys;
    }
  }

  /** Below this many operations, checking keys in parallel costs more than it saves. */
  private static final int PARALLEL_FROM = 10_000;

  /** Numbers keys in the order they first appear: an open-addressing table of names. */
  private static final class Keys {
    final List<String> names = new ArrayList<>();
    private String[] slots = new String[16];
    private int[] ids = new int[16];

    int id(String key) {
      int mask = slots.length - 1;
      int i = (key.hashCode() * 0x9E3779B9) >>> Integer.numberOfLeadingZeros(mask);
      while (slots[i] != null) {
        if (slots[i].equals(key)) {
          return ids[i];
        }
        i = (i + 1) & mask;
      }
      slots[i] = key;
      ids[i] = names.size();
      names.add(key);
      if (names.size() * 2 > slots.length) {
        String[] old = slots;
        slots = new String[old.length * 2];
        ids = new int[old.length * 2];
        for (int k = 0; k < names.size(); k++) {
          put(names.get(k), k);
        }
      }
      return names.size() - 1;
    }

    Keys copy() {
      Keys k = new Keys();
      k.names.addAll(names);
      k.slots = slots.clone();
      k.ids = ids.clone();
      return k;
    }

    private void put(String key, int id) {
      int mask = slots.length - 1;
      int i = (key.hashCode() * 0x9E3779B9) >>> Integer.numberOfLeadingZeros(mask);
      while (slots[i] != null) {
        i = (i + 1) & mask;
      }
      slots[i] = key;
      ids[i] = id;
    }
  }

  /**
   * One visit of a configuration: the unanswered operations applied at the time, and the classes of
   * interchangeable unanswered operations its search ever found itself without an available one of
   * ({@code shortOf}).
   */
  private static final class Seen {
    final long[] applied; // shared with other visits, never changed
    long[] shortOf; // null while empty
    Seen next; // an earlier finished visit of the same configuration

    Seen(long[] applied) {
      this.applied = applied;
    }

    boolean isShortOf(int c) {
      return shortOf != null && (shortOf[c >>> 6] & (1L << c)) != 0;
    }

    void markShortOf(int c, int words) {
      if (shortOf == null) {
        shortOf = new long[words];
      }
      shortOf[c >>> 6] |= 1L << c;
    }

    void addShortOf(Seen from) {
      if (from.shortOf == null) {
        return;
      }
      if (shortOf == null) {
        shortOf = from.shortOf.clone();
        return;
      }
      for (int i = 0; i < shortOf.length; i++) {
        shortOf[i] |= from.shortOf[i];
      }
    }

    /** Marks every class, when a visit this one depends on has not finished yet. */
    void markAll(int words) {
      if (words > 0) {
        shortOf = new long[words];
        Arrays.fill(shortOf, -1L);
      }
    }
  }

  private static final long[] NO_BITS = new long[0];

  /** Kinds by {@link #code}: stored as bytes, which cost less to store than references. */
  private static final History.Kind[] KINDS = {
    History.Kind.GET, History.Kind.PUT, History.Kind.DELETE
  };

  private static byte code(History.Kind kind) {
    return kind.code;
  }

  private static final int[] NONE = new int[0];

  /**
   * The value of an unanswered put that no answered read returned. Only reads look at values, so
   * such puts are interchangeable, and sharing one value lets states that differ only in which of
   * them was applied compare equal. Simulated clients never write a NUL.
   */
  private static final String UNREAD = "\0unread";

  /**
   * Sorts {@code idx} by {@code key[idx[i]]}, keeping equal keys in their order. It returns at once
   * if the input is already sorted, as calls usually are, and otherwise runs a least significant
   * digit radix sort over the range the keys span, in as few passes of at most 13 bits as it takes.
   */
  static void sortBy(int[] idx, long[] key) {
    int n = idx.length;
    boolean sorted = true;
    long min = Long.MAX_VALUE;
    long max = Long.MIN_VALUE;
    for (int i = 0; i < n; i++) {
      long k = key[idx[i]];
      sorted &= i == 0 || key[idx[i - 1]] <= k;
      min = Math.min(min, k);
      max = Math.max(max, k);
    }
    if (sorted) {
      return;
    }
    if (n <= 32) {
      for (int i = 1; i < n; i++) {
        int v = idx[i];
        int j = i - 1;
        while (j >= 0 && key[idx[j]] > key[v]) {
          idx[j + 1] = idx[j];
          j--;
        }
        idx[j + 1] = v;
      }
      return;
    }
    int bits = 64 - Long.numberOfLeadingZeros(max - min); // the range, read as unsigned
    int passes = (bits + 12) / 13;
    int digit = (bits + passes - 1) / passes;
    int radix = 1 << digit;
    int[] from = idx;
    int[] to = new int[n];
    int[] count = new int[radix + 1];
    for (int p = 0; p < passes; p++) {
      int shift = p * digit;
      Arrays.fill(count, 0);
      for (int v : from) {
        count[(int) (((key[v] - min) >>> shift) & (radix - 1)) + 1]++;
      }
      for (int d = 0; d < radix; d++) {
        count[d + 1] += count[d];
      }
      for (int v : from) {
        to[count[(int) (((key[v] - min) >>> shift) & (radix - 1))]++] = v;
      }
      int[] t = from;
      from = to;
      to = t;
    }
    if (passes % 2 == 1) {
      System.arraycopy(from, 0, idx, 0, n); // the result is in the scratch array
    }
  }

  /**
   * The first {@code n} of {@code from} sorted, where each holds a key above {@code low} bits of
   * index and the keys, less the least of them, {@code base >>> low}, have {@code bits} bits: a
   * least significant digit radix sort over those bits, in as few passes of at most 13 bits as it
   * takes. Returns the array that holds the result, from or a new one.
   */
  static long[] sortPacked(long[] from, int n, int low, int bits, long base) {
    return sortPacked(from, n, low, bits, base, new long[n]);
  }

  /**
   * As {@link #sortPacked(long[], int, int, int, long)}, through {@code to}, of at least {@code n}
   * longs, which may hold anything; returns from or to.
   */
  static long[] sortPacked(long[] from, int n, int low, int bits, long base, long[] to) {
    int passes = (bits + 12) / 13;
    int digit = passes == 0 ? 0 : (bits + passes - 1) / passes;
    int radix = 1 << digit;
    int mask = radix - 1;
    // Every pass's counts in one read of the input, since they do not depend on the order: at
    // count[p * (radix + 1) + d + 1] the longs whose digit p is d.
    int stride = radix + 1;
    int[] count = new int[passes * stride];
    if (passes == 2) { // the common case: one loop with no inner one
      int high = low + digit;
      for (int i = 0; i < n; i++) {
        long k = from[i] - base;
        count[(int) ((k >>> low) & mask) + 1]++;
        count[stride + (int) ((k >>> high) & mask) + 1]++;
      }
    } else {
      for (int i = 0; i < n; i++) {
        long k = from[i] - base;
        for (int p = 0; p < passes; p++) {
          count[p * stride + (int) ((k >>> (low + p * digit)) & mask) + 1]++;
        }
      }
    }
    for (int p = 0; p < passes; p++) {
      int shift = low + p * digit;
      int at = p * stride;
      for (int d = 0; d < radix; d++) {
        count[at + d + 1] += count[at + d];
      }
      for (int i = 0; i < n; i++) {
        long v = from[i];
        to[count[at + (int) (((v - base) >>> shift) & mask)]++] = v;
      }
      long[] t = from;
      from = to;
      to = t;
    }
    return from;
  }

  /** How far back {@link #candidates} looks without a branch; see there. */
  static final int NEAR = 4;

  /** The ranks after the prefix that the forward pass's window can hold placed. */
  private static final int WINDOW = 64;

  /**
   * The operations running at the return of each of the {@code n} answered operations of a key,
   * given by {@code call} and {@code ret} in return order: the ranks running at the return of rank
   * p are {@code out[candStart[p]]} to {@code out[candStart[p + 1] - 1]}, where out is the array
   * returned, and candStart, of n + 1 ints, is filled. They are p and the higher ranks called
   * before it returns. Since returns grow with rank, the ranks at whose returns a rank r runs are
   * lo[r] to r, where lo[r] is the lowest rank that returns after r is called, and that is just
   * below r: counting how many of the {@link #NEAR} ranks below r return after its call gives it,
   * unless all of them do. So list p holds p, the ranks r up to p + NEAR with lo[r] <= p, then any
   * farther ones in rank order. Each list is then put in call order, ties by rank, which is the
   * order of a sweep over the calls and returns in time.
   *
   * <p>The work is done without branches where it can be, since which way they go depends on the
   * history and cannot be predicted: written as branches, the look-backs and the sort cost more
   * than everything else in the setup of a key.
   */
  static int[] candidates(long[] call, long[] ret, int n, int[] candStart) {
    return candidates(call, ret, 0, n, candStart);
  }

  /**
   * As {@link #candidates(long[], long[], int, int[])}, for the ranks {@code from} to {@code to -
   * 1} alone: the list of rank p is {@code out[candStart[p - from]]} to {@code out[candStart[p -
   * from + 1] - 1]}, and candStart has {@code to - from + 1} ints. The range must not be crossed:
   * {@code from} is 0 or every rank from it on is called after rank {@code from - 1} returns, and
   * {@code to} is the number of ranks or no rank from it on is called before rank {@code to - 1}
   * returns. Both hold where the ranges begin and end after pins, so that the lists of the
   * stretches between pins can be made each on its own, in parallel, and are the same as in the
   * lists of the whole history.
   */
  static int[] candidates(long[] call, long[] ret, int from, int to, int[] candStart) {
    return candidates(call, lows(call, ret, from, to), from, to, candStart);
  }

  /**
   * For the ranks {@code from} to {@code to - 1}, with the same conditions as {@link
   * #candidates(long[], long[], int, int, int[])}: lo[r - from] is the lowest rank, less from, that
   * returns after rank r is called, followed by {@link #NEAR} entries of {@code Integer.MAX_VALUE}
   * and then the most ranks any rank runs past. Rank r is among the ranks running at the return of
   * rank p >= from exactly when r == p, or r > p and lo[r - from] <= p - from; when no rank runs
   * past more than NEAR, those are among the NEAR ranks after p.
   */
  static int[] lows(long[] call, long[] ret, int from, int to) {
    int n = to - from; // ranks are counted from `from`
    int b = from;
    int[] lo = new int[n + NEAR + 1];
    int farthest = 0; // the most ranks any rank runs past
    for (int r = 0; r < n; r++) {
      long c = call[b + r];
      int p = r;
      if (r >= NEAR) {
        p -=
            (ret[b + r - 1] > c ? 1 : 0)
                + (ret[b + r - 2] > c ? 1 : 0)
                + (ret[b + r - 3] > c ? 1 : 0)
                + (ret[b + r - 4] > c ? 1 : 0);
      }
      if (r < NEAR || p == r - NEAR) {
        while (p > 0 && ret[b + p - 1] > c) {
          p--;
        }
        farthest = Math.max(farthest, r - p);
      }
      lo[r] = p;
    }
    Arrays.fill(lo, n, n + NEAR, Integer.MAX_VALUE); // past the last rank: never a candidate
    lo[n + NEAR] = farthest;
    return lo;
  }

  /**
   * Whether no rank of {@code from} to {@code to - 1} runs past more than {@link #NEAR} others,
   * with the same conditions as {@link #lows}: whether its most is at most NEAR, which is whether
   * every rank r from {@code from + NEAR + 1} on is called after rank r - NEAR - 1 returns, since
   * returns grow with rank. Then the candidates of rank p are p and those of the NEAR ranks after
   * it that are called before p returns.
   */
  static boolean near(long[] call, long[] ret, int from, int to) {
    boolean near = true;
    for (int r = from + NEAR + 1; r < to; r++) {
      near &= ret[r - NEAR - 1] <= call[r];
    }
    return near;
  }

  /**
   * The highest candidate of each of the {@code n} ranks of a range, counted from its first, given
   * its {@link #lows}: out[p] is the highest r with lo[r] <= p, which is p or a rank after it, and
   * it never falls as p grows. The candidates of p are p and the ranks r after it up to out[p] with
   * lo[r] <= p.
   */
  static int[] reach(int[] lo, int n) {
    int[] out = new int[n];
    for (int r = 0; r < n; r++) {
      out[lo[r]] = r; // the highest so far with this lo, as r grows
    }
    int highest = 0;
    for (int p = 0; p < n; p++) {
      highest = Math.max(highest, out[p]);
      out[p] = highest;
    }
    return out;
  }

  /** The lists of {@link #candidates(long[], long[], int, int, int[])}, given {@link #lows}. */
  private static int[] candidates(long[] call, int[] lo, int from, int to, int[] candStart) {
    int n = to - from; // ranks are counted from `from` below, except where they are written out
    int b = from;
    int farthest = lo[n + NEAR];
    int[] far = farthest > NEAR ? new int[n + 1] : null; // how many far ranks each list has
    if (far != null) {
      for (int r = NEAR + 1; r < n; r++) {
        if (lo[r] < r - NEAR) {
          far[lo[r]]++;
          far[r - NEAR]--;
        }
      }
    }
    int start = 0;
    int farHere = 0;
    for (int p = 0; p < n; p++) {
      candStart[p] = start;
      if (far != null) {
        farHere += far[p];
      }
      start +=
          1
              + (lo[p + 1] <= p ? 1 : 0)
              + (lo[p + 2] <= p ? 1 : 0)
              + (lo[p + 3] <= p ? 1 : 0)
              + (lo[p + 4] <= p ? 1 : 0)
              + farHere;
    }
    candStart[n] = start;
    // Each list writes its near ranks unconditionally, moving on only past those that belong;
    // what it writes past its end is overwritten by the lists after it, or by the far ranks.
    int[] out = new int[start + NEAR + 1]; // room for what the last lists write past their end
    for (int p = 0; p < n; p++) {
      int k = candStart[p];
      int q = b + p;
      out[k++] = q;
      out[k] = q + 1;
      k += lo[p + 1] <= p ? 1 : 0;
      out[k] = q + 2;
      k += lo[p + 2] <= p ? 1 : 0;
      out[k] = q + 3;
      k += lo[p + 3] <= p ? 1 : 0;
      out[k] = q + 4;
      k += lo[p + 4] <= p ? 1 : 0;
      if (far != null) {
        far[p] = k; // where its far ranks go
      }
    }
    if (far != null) {
      for (int r = NEAR + 1; r < n; r++) {
        for (int p = lo[r]; p < r - NEAR; p++) {
          out[far[p]++] = b + r;
        }
      }
    }
    Arrays.fill(out, start, out.length, b); // the last lists wrote ranks past the last one there
    for (int p = 0; p < n; p++) {
      int at = candStart[p];
      int size = candStart[p + 1] - at;
      if (size <= 2) {
        // One compare and swap, without a branch, which does nothing to a list of one.
        int x = out[at];
        int y = out[at + 1];
        int swap = (size == 2 ? 1 : 0) & (call[x] > call[y] ? 1 : 0);
        out[at] = swap == 1 ? y : x;
        out[at + 1] = swap == 1 ? x : y;
      } else {
        for (int i = at + 1; i < at + size; i++) { // by insertion, which keeps ties in order
          int v = out[i];
          int j = i - 1;
          while (j >= at && call[out[j]] > call[v]) {
            out[j + 1] = out[j];
            j--;
          }
          out[j + 1] = v;
        }
      }
    }
    return out;
  }

  /**
   * The candidate lists of a range of ranks from {@code base}: the ranks running at the return of
   * rank p, in call order, are {@code cand[start[p - base]]} to {@code cand[start[p - base + 1] -
   * 1]} (see {@link #candidates}). They include p, and every rank is >= p.
   */
  private static final class Lists {
    private final int base;
    private final int[] start;
    private final int[] cand;

    Lists(int base, int[] start, int[] cand) {
      this.base = base;
      this.start = start;
      this.cand = cand;
    }

    int base() {
      return base;
    }

    int[] start() {
      return start;
    }

    int[] cand() {
      return cand;
    }
  }

  /** A growable list of ints. */
  private static final class Ints {
    int[] items = new int[8];
    int size;

    void add(int v) {
      if (size == items.length) {
        items = Arrays.copyOf(items, 2 * size);
      }
      items[size++] = v;
    }
  }

  /**
   * The fields of a key's operations by position, which {@link Search} reads them into, and the
   * other arrays of a key's setup with one entry per operation at most. Each array has at least as
   * many entries as the key has operations, and only those are written and read.
   *
   * <p>They are kept from one check to the next ({@link #take}, {@link #release}). Allocating them
   * fresh, every array zeroed before the setup writes every entry anyway, took 0.17 ms of each
   * key's setup of 33,000 operations, on its critical path, three keys at once: about 6% of the
   * check of a 100,000-operation history. Up to {@link #KEPT} sets are kept, through soft
   * references, so that a heap that needs the space gets it back, and none for keys of fewer than
   * {@link #KEEP_FROM} operations, which allocate little.
   */
  private static final class Columns {
    static final int KEPT = 16;
    static final int KEEP_FROM = 4096;

    /** The sets kept, the most recently released last. */
    private static final ArrayDeque<SoftReference<Columns>> kept = new ArrayDeque<>();

    final long[] calls;
    final byte[] flags;
    final long[] expecteds;
    final long[] versions;
    final String[] values;
    // The answered ones' return times above their positions, in input order: those of each
    // piece read from where it starts, then joined.
    final long[] packed;
    final long[] scratch; // for the sort by return
    final long[] call; // Search.call
    final long[] ret; // Search.ret
    final byte[] rankFlags; // Search.rankFlags
    final boolean[] pin; // Search.pin

    private Columns(int size) {
      calls = new long[size];
      flags = new byte[size];
      expecteds = new long[size];
      versions = new long[size];
      values = new String[size];
      packed = new long[size];
      scratch = new long[size];
      call = new long[size];
      ret = new long[size];
      rankFlags = new byte[size];
      pin = new boolean[size];
    }

    /** Arrays for a key of {@code m} operations: a kept set if one fits, else new ones. */
    static Columns take(int m) {
      if (m < KEEP_FROM) {
        return new Columns(m);
      }
      synchronized (kept) {
        for (var it = kept.descendingIterator(); it.hasNext(); ) {
          Columns c = it.next().get();
          // Not much larger than needed: a set twice the size would keep it from a longer key.
          if (c != null && c.calls.length >= m && c.calls.length <= 2 * m) {
            it.remove();
            return c;
          }
        }
      }
      return new Columns(m + m / 16); // room for a key a little longer next time
    }

    /**
     * Keeps these arrays for a later key, once the search that used them is over, without the
     * values they refer to, so that they keep no history alive.
     */
    void release() {
      if (calls.length < KEEP_FROM) {
        return;
      }
      Arrays.fill(values, null);
      synchronized (kept) {
        kept.removeIf(r -> r.get() == null);
        if (kept.size() == KEPT) {
          kept.removeFirst();
        }
        kept.addLast(new SoftReference<>(this));
      }
    }

    /** Reads the operations at positions {@code from} to {@code to - 1} from lo of mine. */
    Piece read(Object[] ops, int[] mine, int lo, int low, int from, int to) {
      Piece p = new Piece(from);
      int answers = from;
      boolean inOrder = true;
      long previous = Long.MIN_VALUE;
      long firstReturn = Long.MAX_VALUE;
      long lastReturn = Long.MIN_VALUE;
      for (int j = from; j < to; j++) {
        History.Op op = (History.Op) ops[mine[lo + j]];
        long t = op.ret;
        History.Kind k = op.kind;
        boolean read = k == History.Kind.GET;
        calls[j] = op.call;
        boolean applied = op.ok;
        flags[j] =
            (byte)
                (code(k)
                    | (applied ? Search.OK : 0)
                    | (read || applied ? Search.SETTLES : 0)
                    | (t != History.OPEN ? Search.ANSWERED : 0));
        expecteds[j] = op.expected;
        versions[j] = op.version;
        // Both read first, so that the choice can be made without a branch.
        String readValue = op.readValue;
        String written = op.value;
        values[j] = read ? readValue : written;
        if (t != History.OPEN) {
          firstReturn = Math.min(firstReturn, t);
          lastReturn = Math.max(lastReturn, t);
          long v = (t << low) | j;
          packed[answers++] = v;
          inOrder &= previous <= v;
          previous = v;
        } else if (!read) {
          p.writes.add(j);
        }
      }
      p.answers = answers - from;
      p.inOrder = inOrder;
      p.firstReturn = firstReturn;
      p.lastReturn = lastReturn;
      return p;
    }
  }

  /** What {@link Columns#read} found in a piece of a key's operations. */
  private static final class Piece {
    final int from; // where its packed longs start
    final Ints writes = new Ints(); // unanswered, by position
    int answers;
    boolean inOrder;
    long firstReturn;
    long lastReturn;

    Piece(int from) {
      this.from = from;
    }

    /**
     * This piece and the {@code next}, with the next's packed longs moved down after this one's.
     */
    Piece join(Piece next, long[] packed) {
      Piece p = new Piece(from);
      System.arraycopy(packed, next.from, packed, from + answers, next.answers);
      p.inOrder =
          inOrder
              && next.inOrder
              && (answers == 0
                  || next.answers == 0
                  || packed[from + answers - 1] <= packed[from + answers]);
      p.answers = answers + next.answers;
      p.firstReturn = Math.min(firstReturn, next.firstReturn);
      p.lastReturn = Math.max(lastReturn, next.lastReturn);
      for (int i = 0; i < writes.size; i++) {
        p.writes.add(writes.items[i]);
      }
      for (int i = 0; i < next.writes.size; i++) {
        p.writes.add(next.writes.items[i]);
      }
      return p;
    }
  }

  /** What {@link Search#classes} works out; see the fields of the same names in Search. */
  private static final class Classes {
    final int[] classOf;
    final int[] firstOfClass;
    final int[][] members;
    final boolean[] alone;
    final boolean[] loose;
    final int[] effectOf;

    Classes(
        int[] classOf,
        int[] firstOfClass,
        int[][] members,
        boolean[] alone,
        boolean[] loose,
        int[] effectOf) {
      this.classOf = classOf;
      this.firstOfClass = firstOfClass;
      this.members = members;
      this.alone = alone;
      this.loose = loose;
      this.effectOf = effectOf;
    }
  }

  /**
   * The search over one key's history.
   *
   * <p>Unanswered reads have no effect and are dropped, and so are unanswered writes called after
   * the last answer, since nothing could observe them. Answered operations are ranked by return;
   * unanswered writes sit in a list of their own, by call, and may be linearized at any point after
   * their call or never. The search succeeds as soon as every answered operation is placed. At each
   * step it tries the answered operations first and the unanswered ones last, and only those that
   * could help there ({@link Walk#helps}), so it leaves them out unless it needs them. Unanswered
   * deletes, and puts whose value no answered read returns, are interchangeable with the others of
   * the same kind and condition; such a class is applied in call order, so only its earliest
   * unapplied member is ever tried.
   *
   * <p>A configuration is exact and small: the linearized set is a prefix of the answered
   * operations in return order plus a window no larger than the number of concurrent clients,
   * because the search can only linearize an operation called before the first return it has not
   * passed. That return is the one of rank {@code prefix}, so the operations it may try next are
   * those running at that return, which are computed once for every rank of a stretch ({@link
   * Range}) instead of being found by walking a list of events.
   *
   * <p>Finished configurations go into an open-addressing table, with the unanswered operations
   * that were applied when each was reached ({@link Seen}), and a later visit that an earlier one
   * covers is pruned ({@link Walk#visit}). Without that, k unanswered writes would multiply the
   * configurations of a failing search by up to 2^k.
   */
  private static final class Search {
    private final int n; // answered operations
    private final Object[] ops; // every operation of the history, for the report
    private final boolean parallel; // whether the history is long enough to split
    private final boolean forward; // whether stretches start with a forward pass, see Stretch
    // The position from the key's first operation of each answered one, by rank, and the fields of
    // every operation of the key by that position, which the searches read through it.
    // In the low bits of byRet, the position of each answered operation by rank, and above them
    // its return time, unless that does not fit; see the setup.
    private final long[] byRet;
    private final int low;
    private final int[] positions; // the input positions of the key's operations, from lo
    private final int lo;
    private final byte[] flags; // the kind's code, OK and SETTLES
    private final byte[] rankFlags; // flags by rank, of the answered ones
    private final long[] expecteds;
    private final long[] versions;
    private final String[] values;
    private final History.Op[] openAsCalled; // by call, for the report

    // Every operation the search may linearize, by slot: the answered ones by rank, then the
    // unanswered writes by call. call and ret hold the times of every rank; the other fields of an
    // answered one are read by its position (see at()), and those of unanswered write o, in slot
    // n + o, are openKind[o], openExpected[o] and openValue[o]: what it wrote, or UNREAD for a put
    // whose value no answered read returned.
    private final byte[] openKind; // codes, see KINDS
    private final long[] openExpected;
    private final String[] openValue;
    private final long[] call;
    private final long[] ret; // of the answered ones

    // The candidates of every rank, when a search over the whole history needs them; each stretch
    // searched on its own finds its own (see search()).
    private Range all;

    // Unanswered write o, from 0, is in slot n + o.
    private final int opens;
    private final int[] classOf;
    private final int[] firstOfClass;
    private final int[][] members; // of each class, by call
    private final boolean[] alone; // a class of one: a put whose value an answered read returns
    private final boolean[] loose; // unconditional and interchangeable: counts may be relaxed
    // What unanswered write o does to the value: equal numbers for the same kind and value, so
    // that helps() compares numbers instead of strings.
    private final int[] effectOf;
    private final int classWords; // longs in a bit set of classes
    // pin[p]: every linearization reaches one configuration right after rank p, see pins().
    private final boolean[] pin;
    private final Columns cols; // the arrays above that come from a Columns, see verdict()
    private final int pins;

    // The bits of flags: the kind's code, whether the operation succeeded, and whether it leaves
    // one state whatever it is applied to (a read, or a write that applied).
    private static final int KIND = 3;
    private static final int OK = 4;
    private static final int SETTLES = 8;
    private static final int ANSWERED = 16;

    /** The slots a walk's table starts with, and the most it keeps when it starts again. */
    private static final int TABLE = 16;

    private static final int LARGE_TABLE = 1024;

    /** The fewest ranks a walk makes candidate lists for at a time; see {@link Walk#cover}. */
    private static final int LISTS = 256;

    /** The frames a walk's stack starts with. */
    private static final int FRAMES = 16;

    /** The fewest operations in each piece of a key read in pieces at once; see the setup. */
    private static final int PIECE = 4096;

    /** The fewest ranks in a stretch searched on its own; see {@link #search}. */
    private static final int STRETCH = 2048;

    /**
     * Steps per operation a stretch other than the first may take before it gives up. A search that
     * passes takes a few; one that fails can take far more, and when it is not the first to fail,
     * the single search would never have gone there.
     */
    private static final long STEPS = 64;

    private final AtomicInteger stopAt = new AtomicInteger(); // the first stretch that failed
    private Range stuckIn; // the candidates of the search that gave the answer

    /**
     * The search over the operations {@code mine} of {@code f}, given in input order, with or
     * without the {@code forward} pass.
     */
    Search(Partition f, int lo, int hi, boolean forward) {
      this.forward = forward;
      ops = f.ops;
      parallel = f.parallel;
      int[] mine = f.members;
      positions = mine;
      this.lo = lo;
      // Positions from lo: the call times and other fields, so that no operation is read again
      // (see fill()), and each answered one's return time packed above its position, which is
      // what the sort by return sorts, so that no array of return times by position is needed.
      int m = hi - lo;
      int below = 32 - Integer.numberOfLeadingZeros(Math.max(1, m - 1));
      low = below;
      Columns cols = Columns.take(m);
      this.cols = cols;
      // A long key is read in two halves at once, so that a thread with no key of its own to set
      // up, when there are fewer keys than threads, shares the reading.
      Piece piece;
      if (parallel && m >= 2 * PIECE) {
        int mid = m / 2;
        ForkJoinTask<Piece> second =
            ForkJoinTask.adapt(() -> cols.read(ops, mine, lo, below, mid, m)).fork();
        Piece first = cols.read(ops, mine, lo, below, 0, mid);
        piece = first.join(second.join(), cols.packed);
      } else {
        piece = cols.read(ops, mine, lo, below, 0, m);
      }
      long[] calls = cols.calls;
      byte[] flags = cols.flags;
      long[] expecteds = cols.expecteds;
      long[] versions = cols.versions;
      String[] values = cols.values;
      long[] packed = cols.packed;
      boolean inOrder = piece.inOrder;
      Ints writes = piece.writes;
      long firstReturn = piece.firstReturn;
      long lastReturn = piece.lastReturn;
      int answers = piece.answers;
      n = answers;
      ret = cols.ret;
      Ints pending = new Ints();
      for (int k = 0; k < writes.size; k++) {
        if (calls[writes.items[k]] < lastReturn) {
          pending.add(writes.items[k]);
        }
      }
      int[] byCall = Arrays.copyOf(pending.items, pending.size);
      sortBy(byCall, calls);
      opens = byCall.length;
      openAsCalled = new History.Op[opens];
      for (int o = 0; o < opens; o++) {
        openAsCalled[o] = (History.Op) ops[mine[lo + byCall[o]]];
      }

      openKind = new byte[opens];
      openExpected = new long[opens];
      openValue = new String[opens];
      call = cols.call; // n + opens slots, no more than the m operations
      // Which unanswered writes are interchangeable depends on whether an answered read returned
      // the value of each unanswered put, which reads the string of every read's value, each
      // somewhere else in memory on a long history: about 0.8 ms of a 33,000-operation key with
      // 0.2% unanswered. Nothing before the searches needs to know, so a task of its own works it
      // out while this one sorts by return and finds the pins. Joining it only when the first walk
      // needs it was slower: walks in several stretches then waited on it.
      ForkJoinTask<Classes> classesTask = ForkJoinTask.adapt(() -> classes(flags, values, m));
      boolean forked = parallel && opens > 0;
      if (forked) {
        classesTask.fork();
      }
      // The positions by rank, and the return times: from the packed longs once they are sorted,
      // unless some return time does not fit above a position.
      boolean fits = n == 0 || (firstReturn >= 0 && lastReturn < 1L << (63 - low));
      if (!fits) {
        int[] done = new int[n];
        long[] rets = new long[m];
        for (int a = 0; a < n; a++) {
          int j = (int) packed[a] & ((1 << low) - 1);
          done[a] = j;
          rets[j] = ((History.Op) ops[mine[lo + j]]).ret;
        }
        sortBy(done, rets);
        byRet = new long[n];
        for (int r = 0; r < n; r++) {
          byRet[r] = done[r];
          ret[r] = rets[done[r]];
        }
      } else {
        int bits = n == 0 ? 0 : 64 - Long.numberOfLeadingZeros(lastReturn - firstReturn);
        byRet =
            inOrder ? packed : sortPacked(packed, n, low, bits, firstReturn << low, cols.scratch);
      }
      byte[] rankFlags = cols.rankFlags;
      this.rankFlags = rankFlags;
      this.flags = flags;
      this.expecteds = expecteds;
      this.versions = versions;
      this.values = values;
      int mask = (1 << low) - 1;
      // The other fields of the answered operations are read by position; the unanswered writes
      // are copied by classes().
      pin = cols.pin;
      if (fits) {
        // The times and flags by rank and the pins in one pass, from the highest rank down as
        // pins() goes, reading the return time of the rank below from its packed long.
        pins = pinsPacked(byRet, calls, flags);
      } else {
        for (int r = 0; r < n; r++) {
          int j = (int) byRet[r] & mask;
          call[r] = calls[j];
          rankFlags[r] = flags[j];
        }
        pins = pins();
      }
      Classes cl = forked ? classesTask.join() : classesTask.invoke();
      classOf = cl.classOf;
      firstOfClass = cl.firstOfClass;
      alone = cl.alone;
      loose = cl.loose;
      members = cl.members;
      effectOf = cl.effectOf;
      classWords = (firstOfClass.length + 63) / 64;
    }

    /**
     * The classes of interchangeable unanswered writes, and what each does to the value; see the
     * class comment. Also copies the unanswered writes into their slots. A put whose value an
     * answered read returned is a class of its own; to find those, the value of every answered read
     * is compared with theirs, by position ({@code flags} and {@code values} of the key's {@code m}
     * operations), and only if its hash is one of theirs, found in a sorted array.
     */
    private Classes classes(byte[] flags, String[] values, int m) {
      Ints openPuts = new Ints();
      for (int o = 0; o < opens; o++) {
        if (openAsCalled[o].kind == History.Kind.PUT && openAsCalled[o].value != null) {
          openPuts.add(o);
        }
      }
      long[] openHashes = new long[openPuts.size]; // hash in the high half, index in the low
      for (int i = 0; i < openPuts.size; i++) {
        int o = openPuts.items[i];
        openHashes[i] = ((long) openAsCalled[o].value.hashCode() << 32) | o;
      }
      Arrays.sort(openHashes);
      Set<String> read = new HashSet<>();
      int answeredRead = ANSWERED | code(History.Kind.GET);
      for (int j = 0; j < m && openHashes.length > 0; j++) {
        String v = values[j];
        if ((flags[j] & (ANSWERED | KIND)) != answeredRead || v == null) {
          continue;
        }
        long h = (long) v.hashCode() << 32;
        int at = Arrays.binarySearch(openHashes, h);
        for (int i = at < 0 ? -at - 1 : at;
            i < openHashes.length && (openHashes[i] & 0xFFFF_FFFF_0000_0000L) == h;
            i++) {
          if (v.equals(openAsCalled[(int) openHashes[i]].value)) {
            read.add(v);
            break;
          }
        }
      }

      int[] classOf = new int[opens];
      Map<List<Object>, Integer> classes = new HashMap<>();
      List<Integer> firsts = new ArrayList<>();
      for (int i = 0; i < opens; i++) {
        History.Op o = openAsCalled[i];
        boolean unread = o.kind == History.Kind.PUT && !read.contains(o.value);
        openKind[i] = code(o.kind);
        openExpected[i] = o.expected;
        openValue[i] = unread ? UNREAD : o.value;
        call[n + i] = o.call;
        // Deletes and unread puts with the same condition are interchangeable; others are not.
        List<Object> cls =
            unread || o.kind == History.Kind.DELETE ? List.of(o.kind, o.expected) : List.of(i);
        int id = i;
        classOf[i] =
            classes.computeIfAbsent(
                cls,
                k -> {
                  firsts.add(id);
                  return firsts.size() - 1;
                });
      }
      int[] firstOfClass = firsts.stream().mapToInt(Integer::intValue).toArray();
      boolean[] alone = new boolean[firstOfClass.length];
      boolean[] loose = new boolean[firstOfClass.length];
      for (int c = 0; c < alone.length; c++) {
        int o = firstOfClass[c];
        alone[c] = KINDS[openKind[o]] == History.Kind.PUT && !UNREAD.equals(openValue[o]);
        loose[c] = !alone[c] && openExpected[o] == -1;
      }
      int[] sizes = new int[firstOfClass.length];
      for (int c : classOf) {
        sizes[c]++;
      }
      int[][] members = new int[firstOfClass.length][];
      for (int c = 0; c < members.length; c++) {
        members[c] = new int[sizes[c]];
        sizes[c] = 0;
      }
      for (int o = 0; o < opens; o++) {
        members[classOf[o]][sizes[classOf[o]]++] = o;
      }
      int[] effectOf = new int[opens];
      Map<List<Object>, Integer> effects = new HashMap<>();
      for (int o = 0; o < opens; o++) {
        effectOf[o] =
            effects.computeIfAbsent(
                Arrays.asList(KINDS[openKind[o]], openValue[o]), k -> effects.size());
      }
      return new Classes(classOf, firstOfClass, members, alone, loose, effectOf);
    }

    /**
     * The position of the answered operation of rank {@code r} among the key's operations, where
     * its fields are: a search reads them there rather than from copies in rank order. On most
     * ranks no walk runs, and copying the ranks a walk searches still allocated those arrays for
     * every rank, about 30 bytes per operation that were mostly never written.
     */
    private int at(int r) {
      return (int) byRet[r] & ((1 << low) - 1);
    }

    /**
     * The candidate lists of the ranks {@code from} to {@code to - 1}, given their {@link #lows}.
     */
    private Lists lists(int from, int to, int[] lo) {
      int[] start = new int[to - from + 1];
      return new Lists(from, start, candidates(call, lo, from, to, start));
    }

    /** The candidates of every rank, found the first time they are needed. */
    private Range all() {
      if (all == null) {
        all = new Range(0, n);
      }
      return all;
    }

    /**
     * The candidates of the ranks {@code from} to {@code to - 1}, a stretch between pins or every
     * rank, found only as far as they are needed. The forward pass has no use for the order of the
     * lists (see {@link Stretch#forward}). When no rank runs past more than {@link #NEAR} others,
     * as in about three stretches in four of the benchmark's histories, it finds the candidates of
     * rank p among the NEAR ranks after it by their call times, and nothing is made for the stretch
     * beyond one look at each rank that tells it is so ({@link #near(long[], long[], int, int)});
     * otherwise it finds them from {@link #lows} and {@link #reach}, made at once. In most
     * stretches it never gets stuck, and the lists are never made. A walk makes the lists of the
     * ranks it gets to itself (see {@link Walk#cover}); these are for the report. Making them for
     * every stretch where the pass needed them or a walk took over cost 8% of the checker's CPU
     * time on the 100,000-operation linearizable history of the benchmark, and making lows for
     * every stretch about 4%.
     */
    private final class Range {
      final int from;
      final int to;
      final boolean near; // every candidate of rank p is p or one of the NEAR ranks after it
      private int[] lo; // made when first needed if near
      // When some rank runs past more than NEAR others: reach[p - from], the highest candidate of
      // rank p, so that the forward pass finds the candidates of p among the ranks up to it.
      final int[] reach;
      private Lists lists;

      Range(int from, int to) {
        this.from = from;
        this.to = to;
        near = near(call, ret, from, to);
        lo = near ? null : lows(call, ret, from, to);
        reach = near ? null : reach(lo, to - from);
      }

      int[] lo() {
        if (lo == null) {
          lo = lows(call, ret, from, to);
        }
        return lo;
      }

      Lists lists() {
        if (lists == null) {
          lists = Search.this.lists(from, to, lo());
        }
        return lists;
      }
    }

    private State[] stepAll(State[] from, int s) {
      if (s < n) {
        int j = at(s);
        int f = flags[j];
        return Linearizability.stepAll(
            from, KINDS[f & KIND], false, (f & OK) != 0, expecteds[j], versions[j], values[j]);
      }
      int o = s - n;
      return Linearizability.stepAll(
          from, KINDS[openKind[o]], true, false, openExpected[o], 0, openValue[o]);
    }

    private History.Kind kindOf(int s) {
      return KINDS[s < n ? rankFlags[s] & KIND : openKind[s - n]];
    }

    private static boolean couldMatch(State[] states, long expected) {
      for (State st : states) {
        if (st.couldBe(expected)) {
          return true;
        }
      }
      return false;
    }

    /**
     * The search from one configuration with nothing applied, ({@code from}, no window, {@code
     * start}), until it places every rank below {@code end}: the whole history, or the stretch
     * between two pins.
     */
    final class Walk {
      private final int[] appliedOfClass;
      // Classes left out as a whole. Whether one is short is never asked: covers() asks only of
      // the classes of operations that an earlier visit applied and this one has not, and every
      // member of such a class is applied in every visit of this walk.
      private final boolean[] leftOut;
      private final long[] applied;
      private long[] appliedNow; // a copy of applied, or null after a change
      private final Seen root = new Seen(NO_BITS); // where shortages before any move go
      // Every visit when there are no unanswered operations, which leaves nothing to compare.
      private final Seen plain = new Seen(NO_BITS);
      private final Ints failing = new Ints();
      private final List<State[]> observed = new ArrayList<>(); // after candidate reads, conflicts
      private final Ints blocked = new Ints();

      // The table of finished configurations, by linear probing. A slot's key is its hash in the
      // high half and its prefix + 1 in the low half, so 0 marks a free slot.
      private long[] slotKey = new long[TABLE];
      private int[][] slotWindow = new int[TABLE][];
      private State[][] slotStates = new State[TABLE][];
      private Seen[] slotSeen = new Seen[TABLE];
      private int used;
      private final Ints filled = new Ints(); // the slots in use, so that reset() clears only those
      private long probed; // the key slot() last looked for
      // The prefixes of the configurations in the table, from the start, so that most visits need
      // not hash. Only the first finishedWords words may have bits set.
      private long[] finishedAt = new long[1];
      private int finishedWords;

      // The stack: what to restore on backtracking. A frame that linearized an answered operation
      // holds its rank and its position among the candidates; one that applied an unanswered
      // operation holds -1 and the index of that operation. It grows as needed: a search that
      // passes pins is cut back at each (see push).
      private int depth;
      private int[] frameRank = new int[FRAMES];
      private int[] framePos = new int[FRAMES];
      private State[][] frameStates = new State[FRAMES][];
      private int[] framePrefix = new int[FRAMES];
      private int[][] frameWindow = new int[FRAMES][];
      private Seen[] frameSeen; // null without unanswered operations: every visit is plain then

      private State[] states;
      private int prefix;
      private int[] window = NONE;
      private int deepest;
      private int from;
      private final int end;
      private int appliedCount; // of the unanswered operations
      private final int index; // of the stretch
      private long budget; // of steps
      private final int firstOpen; // the unanswered operations before it are left out
      // The candidate lists of the ranks from base to listEnd - 1, made as the walk gets there.
      private int base;
      private int listEnd;
      private int[] candStart;
      private int[] cand;
      private int handBack; // the lowest pin at which run() may return HANDED_BACK
      long steps;
      boolean aborted;

      /**
       * A walk over the stretch {@code index}, up to {@code end}, that may apply the unanswered
       * operations from {@code firstOpen} on. Those before firstOpen are left out by marking them
       * applied. Each search starts with {@link #reset}.
       */
      Walk(int index, int end, int firstOpen) {
        this.index = index;
        this.end = end;
        this.firstOpen = firstOpen;
        appliedOfClass = new int[firstOfClass.length];
        leftOut = new boolean[firstOfClass.length];
        for (int c = 0; c < leftOut.length; c++) {
          leftOut[c] = members[c][members[c].length - 1] < firstOpen;
        }
        applied = new long[(opens + 63) / 64];
        frameSeen = opens == 0 ? null : new Seen[FRAMES];
        leaveOutEarlyOpens();
      }

      /**
       * Makes the candidate lists of the ranks from {@code from} to past {@code need}: at least
       * {@link #LISTS} more, or twice as many as from {@code from} to need, up to the next rank
       * after a pin or {@link #end}, which no list crosses (see {@link #candidates(long[], long[],
       * int, int, int[])}); {@code from} is the start of the stretch or the rank after a pin.
       *
       * <p>A walk starts where the forward pass got stuck and mostly hands back a few dozen ranks
       * later, so lists made for the whole stretch were mostly never read: on the 100,000-operation
       * linearizable history of the benchmark, walks took over in 27 of 48 stretches, and now make
       * lists for about 9,000 ranks in all instead of about 55,000.
       */
      private void cover(int from, int need) {
        int to = Math.max(need + 1, from + LISTS);
        to = Math.min(end, to + (need - from));
        while (to < end && !pin[to - 1]) {
          to++;
        }
        int[] start = new int[to - from + 1];
        cand = candidates(call, ret, from, to, start);
        candStart = start;
        base = from;
        listEnd = to;
      }

      private void leaveOutEarlyOpens() {
        for (int o = 0; o < firstOpen; o++) {
          applied[o >>> 6] |= 1L << o;
          appliedOfClass[classOf[o]]++; // the earliest of each class, so heads stay right
        }
      }

      /**
       * Starts a search from ({@code from}, no window, {@code start}) that gives up after {@code
       * budget} steps and hands back once it places a pin of rank {@code handBack} or above. It
       * starts with the unanswered operations the last search had applied if {@code keep}, else
       * with none. Nothing else of the last search is kept: the table only prunes, so a search
       * without it finds the same answer.
       */
      void reset(int from, State start, boolean keep, int handBack, long budget) {
        this.from = from;
        this.handBack = handBack;
        this.budget = budget;
        if (cand == null || from < base || from >= listEnd) {
          cover(from, from);
        }
        prefix = from;
        deepest = from;
        window = NONE;
        states = new State[] {start};
        depth = 0;
        steps = 0;
        aborted = false;
        if (used > 0) {
          if (slotKey.length > LARGE_TABLE) {
            slotKey = new long[TABLE];
            slotWindow = new int[TABLE][];
            slotStates = new State[TABLE][];
            slotSeen = new Seen[TABLE];
          } else {
            for (int k = 0; k < filled.size; k++) {
              int i = filled.items[k];
              slotKey[i] = 0;
              slotWindow[i] = null;
              slotStates[i] = null;
              slotSeen[i] = null;
            }
          }
          used = 0;
          filled.size = 0;
        }
        Arrays.fill(finishedAt, 0, finishedWords, 0);
        finishedWords = 0;
        root.shortOf = null;
        plain.shortOf = null;
        if (!keep) {
          Arrays.fill(applied, 0);
          Arrays.fill(appliedOfClass, 0);
          appliedCount = 0;
          appliedNow = null;
          leaveOutEarlyOpens();
        }
      }

      /** The unanswered operations this search applied, as a bit set. */
      long[] ownApplied() {
        long[] out = applied.clone();
        for (int o = 0; o < firstOpen; o++) {
          out[o >>> 6] &= ~(1L << o);
        }
        return out;
      }

      /** Whether nothing is applied: after a search that passed, whether it needed nothing. */
      boolean clean() {
        return appliedCount == 0;
      }

      /**
       * {@link #PASSED}, {@link #FAILED}, or {@link #HANDED_BACK} once the search places a pin of
       * rank {@link #handBack} or above, at ({@link #prefix}, no window, {@link #states}). FAILED
       * also if it was {@link #aborted}: it ran out of {@link #budget}, or another stretch made its
       * answer useless.
       */
      int run() {
        int pos = 0; // among the candidates of the current prefix
        int nextOpen = 0;
        while (true) {
          if (prefix >= end) {
            return PASSED;
          }
          if (prefix >= listEnd) {
            cover(base, prefix);
          }
          if ((++steps & 1023) == 0 && (steps > budget || stopAt.get() < index)) {
            aborted = true;
            return FAILED;
          }
          int at = candStart[prefix - base] + pos;
          if (at < candStart[prefix - base + 1]) {
            int r = cand[at];
            if (r != prefix && inWindow(r)) {
              pos++;
              continue;
            }
            State[] next = stepAll(states, r);
            if (next.length > 0) {
              int savedPrefix = prefix;
              int[] savedWindow = window;
              place(r);
              Seen seen = visit(next);
              if (seen != null) {
                push(r, pos, savedPrefix, savedWindow, seen);
                states = next;
                if (r >= handBack && pin[r]) {
                  return HANDED_BACK; // a pin leaves no window and one state
                }
                pos = 0;
                nextOpen = 0;
                continue;
              }
              prefix = savedPrefix;
              window = savedWindow;
            }
            pos++;
            continue;
          }
          // Every candidate has been tried: unanswered writes called before the return of rank
          // prefix may go here.
          long limit = ret[prefix];
          boolean moved = false;
          if (nextOpen < opens && call[n + nextOpen] < limit) {
            needs();
            if (failing.size == 0 && blocked.size == 0 && observed.isEmpty()) {
              nextOpen = opens; // helps() would turn every one of them down
            }
          }
          // Those left out are marked applied, so the search would pass over each of them.
          for (nextOpen = Math.max(nextOpen, firstOpen);
              nextOpen < opens && call[n + nextOpen] < limit;
              nextOpen++) {
            int o = nextOpen;
            if (o != head(classOf[o])) {
              continue; // applied, or a member of its class called earlier is not
            }
            State[] next = stepAll(states, n + o);
            if (next.length == 0 || !helps(n + o, next)) {
              continue;
            }
            flip(o);
            Seen seen = onStack(next) ? null : visit(next);
            if (seen != null) {
              push(-1, o, prefix, window, seen);
              states = next;
              moved = true;
              break;
            }
            flip(o);
          }
          if (moved) {
            pos = 0;
            nextOpen = 0;
            continue;
          }
          if (depth == 0) {
            return FAILED;
          }
          depth--;
          if (frameRank[depth] >= 0 && pin[frameRank[depth]] && appliedCount == 0) {
            // Every linearization passes the configuration this frame reached, and none of the
            // others can do better than this one, which had nothing applied (see pins()).
            return FAILED;
          }
          Seen seen = frameSeen == null ? plain : frameSeen[depth];
          finish(seen);
          current().addShortOf(seen);
          states = frameStates[depth];
          prefix = framePrefix[depth];
          window = frameWindow[depth];
          if (frameRank[depth] >= 0) {
            pos = framePos[depth] + 1;
            nextOpen = 0;
          } else {
            int o = framePos[depth];
            flip(o);
            pos = candStart[prefix - base + 1] - candStart[prefix - base];
            needs();
            nextOpen = o + 1;
          }
        }
      }

      /**
       * Pushes a frame for the move to the current configuration. A frame that placed a pin with
       * nothing applied becomes the bottom of the stack: popping it ends the search (see run()), so
       * the frames below it would never be popped, and dropping them keeps the stack as short as
       * the longest stretch between such pins.
       */
      private void push(int rank, int pos, int savedPrefix, int[] savedWindow, Seen seen) {
        if (rank >= 0 && pin[rank] && appliedCount == 0) {
          Arrays.fill(frameStates, 0, depth, null); // no longer reachable
          Arrays.fill(frameWindow, 0, depth, null);
          if (frameSeen != null) {
            Arrays.fill(frameSeen, 0, depth, null);
          }
          depth = 0;
        } else if (depth == frameRank.length) {
          int frames = 2 * depth;
          frameRank = Arrays.copyOf(frameRank, frames);
          framePos = Arrays.copyOf(framePos, frames);
          frameStates = Arrays.copyOf(frameStates, frames);
          framePrefix = Arrays.copyOf(framePrefix, frames);
          frameWindow = Arrays.copyOf(frameWindow, frames);
          if (frameSeen != null) {
            frameSeen = Arrays.copyOf(frameSeen, frames);
          }
        }
        frameRank[depth] = rank;
        framePos[depth] = pos;
        frameStates[depth] = states;
        framePrefix[depth] = savedPrefix;
        frameWindow[depth] = savedWindow;
        if (frameSeen != null) {
          frameSeen[depth] = seen;
        }
        depth++;
      }

      private boolean inWindow(int rank) {
        for (int w : window) {
          if (w >= rank) {
            return w == rank;
          }
        }
        return false;
      }

      /**
       * Collects what an unanswered write could help with here: the candidates that fit no state,
       * and the waiting unanswered conditional writes that no state lets match.
       */
      private void needs() {
        failing.size = 0;
        blocked.size = 0;
        observed.clear();
        for (int at = candStart[prefix - base]; at < candStart[prefix - base + 1]; at++) {
          int r = cand[at];
          if (r != prefix && inWindow(r)) {
            continue;
          }
          State[] after = stepAll(states, r);
          if (after.length == 0) {
            failing.add(r);
          } else if (kindOf(r) == History.Kind.GET || (rankFlags[r] & OK) == 0) {
            observed.add(after);
          }
        }
        long limit = ret[prefix];
        for (int o = firstOpen; o < opens && call[n + o] < limit; o++) {
          int s = n + o;
          if (!isApplied(o) && openExpected[o] != -1 && !couldMatch(states, openExpected[o])) {
            blocked.add(s);
          }
        }
        // A class runs short here if all of it that has been called is applied, yet one more would
        // be worth trying.
        for (int c = 0; c < firstOfClass.length; c++) {
          if (appliedOfClass[c] > 0 && !alone[c] && !leftOut[c]) {
            int h = head(c);
            if (h < 0 || call[n + h] >= limit) {
              int s = n + members[c][0];
              State[] after = stepAll(states, s);
              if (after.length > 0 && helps(s, after)) {
                current().markShortOf(c, classWords);
              }
            }
          }
        }
      }

      /**
       * Whether the unanswered write in slot {@code w}, which leads to {@code after}, is worth
       * trying here: whether some candidate fits no state now but fits one of {@code after}, or a
       * waiting conditional write with a different effect could match only after it.
       *
       * <p>That is enough. Take a linearization that applies an unanswered write w here, and let b
       * be the next operation. If b fits the states without w, then either b overwrites the value
       * and w can be dropped, or b is a conflict or a read that leaves the value alone, and w can
       * move after b: what b observed did not need w, and a state whose version w left unknown
       * allows whatever the same state with b's version does. That fails only if w is conditional
       * and b pins the version to one w does not expect, so that case is tried too. An unanswered
       * conditional write in between can be moved the same way unless it can only match after w.
       * Repeating this moves w to a point that passes this test, or out of the linearization.
       */
      private boolean helps(int w, State[] after) {
        long e = openExpected[w - n];
        if (e != -1 && couldMatch(states, e)) {
          // A read or a conflict may pin the version so that w no longer matches after it.
          for (State[] o : observed) {
            if (!couldMatch(o, e)) {
              return true;
            }
          }
        }
        for (int i = 0; i < failing.size; i++) {
          if (stepAll(after, failing.items[i]).length > 0) {
            return true;
          }
        }
        for (int i = 0; i < blocked.size; i++) {
          int c = blocked.items[i];
          // If c has the same effect as w, applying c after w changes nothing w did not.
          boolean same = effectOf[c - n] == effectOf[w - n];
          if (!same && couldMatch(after, openExpected[c - n])) {
            return true;
          }
        }
        return false;
      }

      /** Adds the answered operation of return rank {@code rank} to the linearized set. */
      private void place(int rank) {
        if (rank != prefix) {
          int at = -Arrays.binarySearch(window, rank) - 1;
          int[] w = new int[window.length + 1];
          System.arraycopy(window, 0, w, 0, at);
          w[at] = rank;
          System.arraycopy(window, at, w, at + 1, window.length - at);
          window = w;
          return;
        }
        prefix++;
        int skip = 0;
        while (skip < window.length && window[skip] == prefix) {
          prefix++;
          skip++;
        }
        if (skip > 0) {
          window = skip == window.length ? NONE : Arrays.copyOfRange(window, skip, window.length);
        }
        deepest = Math.max(deepest, prefix);
      }

      /**
       * Whether a configuration still being searched, an ancestor of this one, is the same as
       * ({@link #prefix}, {@link #window}, {@code next}); if so, it covers this visit. Only moves
       * that apply unanswered operations keep the prefix and window, so only the frames at the top
       * of the stack that made such moves can lead from it to here. An ancestor's search has not
       * finished, so every class counts as short of operations.
       */
      private boolean onStack(State[] next) {
        for (int d = depth - 1; d >= 0; d--) {
          State[] at = d == depth - 1 ? states : frameStates[d + 1];
          if (Arrays.equals(at, next)) {
            current().markAll(classWords);
            return true;
          }
          if (frameRank[d] >= 0) {
            return false; // this frame's move changed the prefix or window
          }
        }
        return false;
      }

      private int hash(State[] next) {
        return (prefix * 31 + Arrays.hashCode(window)) * 31 + Arrays.hashCode(next);
      }

      /**
       * The slot of the configuration ({@link #prefix}, {@link #window}, {@code next}), or a free
       * one.
       */
      private int slot(State[] next) {
        int hash = hash(next);
        long key = ((long) hash << 32) | (prefix + 1L);
        probed = key;
        int mask = slotKey.length - 1;
        int i = (hash * 0x9E3779B9) >>> Integer.numberOfLeadingZeros(mask);
        while (true) {
          long k = slotKey[i];
          if (k == 0
              || (k == key
                  && Arrays.equals(slotWindow[i], window)
                  && Arrays.equals(slotStates[i], next))) {
            return i;
          }
          i = (i + 1) & mask;
        }
      }

      /**
       * Returns a new visit of the configuration ({@link #prefix}, {@link #window}, {@code next})
       * with the unanswered operations now applied, or null if an earlier visit whose search has
       * finished covers it.
       *
       * <p>An earlier visit covers this one if it had applied no unanswered operation that this one
       * has not, since those are optional and having more of them left can only allow more. It also
       * covers this one if it had applied more interchangeable ones of some classes, provided it
       * never ran short of any of those classes: this search would make the same moves with earlier
       * operations of the same classes, so the extra ones left could not help. A visit still being
       * searched is an ancestor, which has applied no more than this one, so it covers this one
       * too; {@link #onStack} finds it.
       */
      private Seen visit(State[] next) {
        int word = (prefix - from) >>> 6;
        if (word < finishedWords && (finishedAt[word] & (1L << (prefix - from))) != 0) {
          for (Seen e = slotSeen[slot(next)]; e != null; e = e.next) {
            if (covers(e)) {
              current().addShortOf(e);
              return null;
            }
          }
        }
        return opens == 0 ? plain : new Seen(appliedNow());
      }

      /**
       * Enters the configuration of the frame being popped, ({@link #prefix}, {@link #window},
       * {@link #states}), into the table, now that the search below it has finished.
       */
      private void finish(Seen seen) {
        int i = slot(states);
        if (slotKey[i] != 0) {
          if (seen != plain) {
            seen.next = slotSeen[i];
            slotSeen[i] = seen;
          }
          return;
        }
        slotKey[i] = probed;
        filled.add(i);
        int word = (prefix - from) >>> 6;
        if (word >= finishedAt.length) {
          finishedAt = Arrays.copyOf(finishedAt, Math.max(2 * finishedAt.length, word + 1));
        }
        finishedWords = Math.max(finishedWords, word + 1);
        finishedAt[word] |= 1L << (prefix - from);
        slotWindow[i] = window;
        slotStates[i] = states;
        slotSeen[i] = seen;
        if (++used * 2 > slotKey.length) {
          grow();
        }
      }

      /** Makes the table four times larger, so that a long failing search rehashes little. */
      private void grow() {
        long[] keys = slotKey;
        int[][] windows = slotWindow;
        State[][] stateSets = slotStates;
        Seen[] seens = slotSeen;
        int capacity = keys.length * 4;
        slotKey = new long[capacity];
        slotWindow = new int[capacity][];
        slotStates = new State[capacity][];
        slotSeen = new Seen[capacity];
        int mask = capacity - 1;
        int shift = Integer.numberOfLeadingZeros(mask);
        filled.size = 0;
        for (int j = 0; j < keys.length; j++) {
          if (keys[j] != 0) {
            int i = ((int) (keys[j] >>> 32) * 0x9E3779B9) >>> shift;
            while (slotKey[i] != 0) {
              i = (i + 1) & mask;
            }
            slotKey[i] = keys[j];
            filled.add(i);
            slotWindow[i] = windows[j];
            slotStates[i] = stateSets[j];
            slotSeen[i] = seens[j];
          }
        }
      }

      private boolean covers(Seen e) {
        for (int i = 0; i < applied.length; i++) {
          long extra = e.applied[i] & ~applied[i];
          while (extra != 0) {
            int o = i * 64 + Long.numberOfTrailingZeros(extra);
            extra &= extra - 1;
            int c = classOf[o];
            if (!loose[c] || e.isShortOf(c)) {
              return false;
            }
          }
        }
        return true;
      }

      /** The visit being searched, where the shortages found now are recorded. */
      private Seen current() {
        return depth == 0 || frameSeen == null ? root : frameSeen[depth - 1];
      }

      /** The unanswered operations applied now, as an array no one changes. */
      private long[] appliedNow() {
        if (appliedNow == null) {
          appliedNow = applied.clone();
        }
        return appliedNow;
      }

      /** The first operation of class {@code c} not applied yet, or -1. */
      private int head(int c) {
        int k = appliedOfClass[c];
        return k < members[c].length ? members[c][k] : -1;
      }

      private boolean isApplied(int o) {
        return (applied[o >>> 6] & (1L << o)) != 0;
      }

      private void flip(int o) {
        applied[o >>> 6] ^= 1L << o;
        appliedNow = null;
        int d = isApplied(o) ? 1 : -1;
        appliedOfClass[classOf[o]] += d;
        appliedCount += d;
      }
    }

    private static final int FAILED = 0;
    private static final int PASSED = 1;
    private static final int HANDED_BACK = 2;

    /**
     * The search of one stretch, or of the whole history, done by the cheapest means that give the
     * same answer as one {@link Walk} over it.
     *
     * <p>Most steps of a search are first moves: a candidate that fits is placed and the search
     * goes on, and nothing ever comes back to the configuration it left. A walk still pays for
     * coming back: it pushes a frame, looks the configuration up, keeps a visit record when there
     * are unanswered operations, and holds the states in an array. So the stretch is first walked
     * forward by {@link #forward}, which keeps only one state and the window as a mask, never
     * applies an unanswered operation, and picks the moves most likely to be right. Where no
     * candidate fits, a walk takes over, from the last pin passed, which every linearization goes
     * through, and hands back to the forward pass once it places a pin past the point where that
     * got stuck.
     *
     * <p>This gives the walk's answer, whatever moves the pass made: they are valid moves, so if
     * the pass reaches the end, the stretch passes, and the walk searches every order from the pin
     * it starts at. Nor does the report change: the deepest prefix of a failing search is the
     * deepest that any order of moves from the last pin reaches, and the walk tries them all. Below
     * a pin, every way on from it starts from the same configuration, so a search from it is the
     * search below it. If the walk below it passes, so does the stretch. If it fails and nothing
     * was applied at the pin, the stretch fails too, and the deepest prefix reached is the same,
     * since every search reaches the pin and a visit of it with nothing applied can reach whatever
     * another visit can (see pins()). If something was applied there, the failure may be due to
     * that, so one walk searches again from the last pin passed with nothing applied, without
     * handing back, and its answer is the stretch's.
     */
    final class Stretch {
      private final int index;
      private final int from;
      private final State start;
      private final int end;
      private final long budget;
      private final int firstOpen;
      private final Range range;
      private long steps;
      private Walk walk; // made when first needed, then reused
      private Walk last; // the walk the search ended in, or that left what is applied; or null
      int deepest;
      boolean aborted;

      // Where the forward pass stopped: the prefix it could not get past, and the last pin it
      // placed, or -1; afterPin() gives the state that pin left.
      private int stuck;
      private int lastPin;

      /**
       * As {@link Walk#Walk}, from ({@code from}, no window, {@code start}), within {@code budget}
       * steps.
       */
      Stretch(int index, int from, State start, int end, long budget, int firstOpen, Range range) {
        this.index = index;
        this.range = range;
        this.from = from;
        this.start = start;
        this.end = end;
        this.budget = budget;
        this.firstOpen = firstOpen;
        deepest = from;
      }

      /** Whether nothing is applied: after a search that passed, whether it needed nothing. */
      boolean clean() {
        return last == null || last.clean();
      }

      /** The unanswered operations the search applied, as a bit set. */
      long[] ownApplied() {
        return last == null ? new long[(opens + 63) / 64] : last.ownApplied();
      }

      /** Whether the stretch passed; false also if it was {@link #aborted}, as for a walk. */
      boolean run() {
        if (!forward) {
          last = walk = new Walk(index, end, firstOpen);
          walk.reset(from, start, false, n, budget);
          boolean passed = walk.run() == PASSED;
          deepest = walk.deepest;
          aborted = walk.aborted;
          return passed;
        }
        int prefix = from;
        State state = start;
        Walk carry = null; // the walk, if it handed back with unanswered operations applied
        int cleanFrom = from; // the last pin passed with nothing applied, as a configuration
        State cleanState = start;
        while (true) {
          int result = forward(prefix, state);
          deepest = Math.max(deepest, stuck);
          if (result != HANDED_BACK) {
            last = carry;
            return result == PASSED;
          }
          if (lastPin >= 0) {
            prefix = lastPin + 1;
            state = afterPin(lastPin);
            if (carry == null) {
              cleanFrom = prefix;
              cleanState = state;
            }
          }
          if (walk == null) {
            walk = new Walk(index, end, firstOpen);
          }
          Walk w = walk;
          w.reset(prefix, state, carry != null, stuck, budget - steps);
          result = w.run();
          steps += w.steps;
          deepest = Math.max(deepest, w.deepest);
          if (result == HANDED_BACK) {
            prefix = w.prefix;
            state = w.states[0];
            carry = w.clean() ? null : w;
            continue;
          }
          last = w;
          aborted = w.aborted;
          if (result == PASSED || aborted || carry == null) {
            return result == PASSED;
          }
          // The walk started from a pin with unanswered operations applied; search from the last
          // pin without any.
          w.reset(cleanFrom, cleanState, false, n, budget - steps);
          result = w.run();
          deepest = Math.max(deepest, w.deepest);
          last = w;
          aborted = w.aborted;
          return result == PASSED;
        }
      }

      /**
       * Makes moves from ({@code prefix}, no window, {@code state}) until it reaches {@link #end},
       * or finds no candidate that fits, or would place one so far beyond the prefix that the mask
       * cannot hold it. Returns PASSED, HANDED_BACK when it stopped, with {@link #stuck} and {@link
       * #lastPin} set, or FAILED if it was {@link #aborted}.
       *
       * <p>Any valid moves will do: where it gets stuck, a walk searches every order from the last
       * pin. So it takes those most likely to be right. A read or a conflict that fits leaves the
       * state as it is, so it can go first in any linearization that places it later, and is placed
       * at once. Otherwise the successful write that comes first in the log goes next, since
       * versions are log indexes (see {@link #logOrderAt}); if it does not fit, any write that
       * fits. Since the order of the candidates does not matter, they are found from lo, with no
       * lists made (see {@link Range}): among the {@link #NEAR} ranks after the prefix when no rank
       * runs past more than NEAR others, else among the ranks up to the prefix's {@link
       * Range#reach}, as far as the window holds. A candidate beyond the window could not be
       * placed, so leaving it out only changes which of the writes that fit is tried, never whether
       * the pass is right.
       *
       * <p>The state is always one with a known version: the pass starts from no value or after a
       * pin, and applies no unanswered operation. So it is kept as a value and a version, and the
       * fit of each operation is a few comparisons, as in {@link Linearizability#next}, with no
       * state made. The fields of a candidate are read by its position, through byRet, from the
       * arrays the setup filled (see {@link #at}).
       */
      private int forward(int prefix, State state) {
        lastPin = -1;
        if (!state.known()) {
          stuck = prefix; // a walk takes it from here
          return HANDED_BACK;
        }
        String now = state.value();
        long at = state.version();
        long window = 0; // bit i: rank prefix + 1 + i is placed
        int base = range.from;
        boolean near = range.near;
        int[] lo = near ? null : range.lo();
        int[] reach = range.reach;
        int[] nearby = new int[near ? NEAR + 1 : WINDOW + 1];
        byte get = code(History.Kind.GET);
        byte put = code(History.Kind.PUT);
        int mask = (1 << low) - 1;
        while (prefix < end) {
          if ((++steps & 1023) == 0 && (steps > budget || stopAt.get() < index)) {
            aborted = true;
            stuck = prefix;
            return FAILED;
          }
          int r = -1;
          int write = -1; // the successful write that comes first in the log
          // The candidates: cand[from] to cand[to - 1], in no particular order.
          int[] cand;
          int from;
          int to;
          if (near) {
            // Rank q runs at the return of p if it is called before it.
            long until = ret[prefix];
            nearby[0] = prefix;
            int k = 1;
            if (prefix + NEAR < end) {
              nearby[k] = prefix + 1;
              k += call[prefix + 1] < until ? 1 : 0;
              nearby[k] = prefix + 2;
              k += call[prefix + 2] < until ? 1 : 0;
              nearby[k] = prefix + 3;
              k += call[prefix + 3] < until ? 1 : 0;
              nearby[k] = prefix + 4;
              k += call[prefix + 4] < until ? 1 : 0;
            } else {
              for (int q = prefix + 1; q < end; q++) { // past end are no ranks of the stretch
                nearby[k] = q;
                k += call[q] < until ? 1 : 0;
              }
            }
            cand = nearby;
            from = 0;
            to = k;
          } else {
            // The candidates the window can place: p, and the ranks after it up to its highest
            // candidate, or the last the window holds, that are called before p returns.
            int p = prefix - base;
            int last = Math.min(reach[p], p + WINDOW);
            nearby[0] = prefix;
            int k = 1;
            for (int q = p + 1; q <= last; q++) {
              nearby[k] = base + q;
              k += lo[q] <= p ? 1 : 0;
            }
            cand = nearby;
            from = 0;
            to = k;
          }
          int writeAt = -1; // its position
          for (int i = from; i < to; i++) {
            int c = cand[i];
            int off = c - prefix - 1;
            if (off >= 0 && off < 64 && (window & (1L << off)) != 0) {
              continue;
            }
            int f = rankFlags[c];
            boolean read = (f & KIND) == get;
            int j = (int) byRet[c] & mask;
            if (!read && (f & OK) != 0) {
              if (write < 0 || logOrderAt(j, writeAt) < 0) {
                write = c;
                writeAt = j;
              }
              continue;
            }
            // A read sees the value and its version; a conflict reports the version it found,
            // which is not the one it expected.
            boolean fits =
                versions[j] == at && (read ? Objects.equals(now, values[j]) : expecteds[j] != at);
            if (fits) {
              r = c;
              break;
            }
          }
          if (r < 0 && write >= 0 && applies(writeAt, at)) {
            r = write;
          }
          for (int i = from; i < to && r < 0; i++) { // else any write that fits
            int c = cand[i];
            int off = c - prefix - 1;
            boolean placed = off >= 0 && off < 64 && (window & (1L << off)) != 0;
            int f = rankFlags[c];
            if (!placed
                && (f & KIND) != get
                && (f & OK) != 0
                && applies((int) byRet[c] & mask, at)) {
              r = c;
            }
          }
          if (r < 0 || r - prefix - 1 >= 64) {
            stuck = prefix;
            return HANDED_BACK;
          }
          int rf = rankFlags[r];
          if ((rf & KIND) != get && (rf & OK) != 0) {
            int rj = (int) byRet[r] & mask;
            boolean isPut = (rf & KIND) == put;
            now = isPut ? values[rj] : null;
            at = isPut ? versions[rj] : 0; // a delete leaves no value, as State.ABSENT
          }
          if (r == prefix) {
            int placed = Long.numberOfTrailingZeros(~window); // the ranks after it, placed before
            prefix += 1 + placed;
            window = placed >= 63 ? 0 : window >>> (placed + 1);
            if (pin[r]) {
              lastPin = r;
            }
          } else {
            window |= 1L << (r - prefix - 1);
          }
        }
        stuck = prefix;
        return PASSED;
      }

      /**
       * Whether the successful answered write at position {@code j} applies to a state of known
       * version {@code at}, as {@link Linearizability#next} decides: its condition holds, and a put
       * writes a higher version, while a delete reports the version it removed.
       */
      private boolean applies(int j, long at) {
        long e = expecteds[j];
        if (e != -1 && e != at) {
          return false;
        }
        long v = versions[j];
        return (flags[j] & KIND) == code(History.Kind.PUT) ? at == -1 || v > at : v == at;
      }
    }

    /**
     * The order in which two successful answered writes would come in the log: by version, and a
     * delete, which reports the version it removed, just after the put that wrote it. Only a guess
     * at which write to try first; any order gives the same answer. The writes are given by
     * position.
     */
    private int logOrderAt(int a, int b) {
      int byVersion = Long.compare(versions[a], versions[b]);
      if (byVersion != 0) {
        return byVersion;
      }
      return Boolean.compare(
          (flags[a] & KIND) == code(History.Kind.DELETE),
          (flags[b] & KIND) == code(History.Kind.DELETE));
    }

    /** Empty if linearizable, else what the search could not get past. */
    Optional<String> verdict(String key) {
      int stuck = search();
      Optional<String> out = stuck < 0 ? Optional.empty() : Optional.of(report(key, stuck));
      cols.release(); // nothing reads them from here on
      return out;
    }

    /**
     * Returns -1 if the history is linearizable, else the deepest prefix the search reached.
     *
     * <p>A long history with pins is cut at some of them into stretches that are searched in
     * parallel, each from the configuration its pin leads to with nothing applied (see pins()).
     * Each stretch first leaves out the unanswered operations called before its pin returned, so no
     * two stretches can apply the same one; only if that fails is it searched again with all of
     * them.
     *
     * <ul>
     *   <li>If every stretch passes and no two applied the same unanswered operation, their
     *       linearizations join into one: each starts from the state the one before it ends in, and
     *       every unanswered operation it applies is still unapplied there.
     *   <li>If a stretch fails with every unanswered operation available, and the ones before it
     *       passed with nothing applied, those are the pieces of the single search, which reaches
     *       the failing stretch the same way, so it is not linearizable and the deepest prefix is
     *       the same.
     *   <li>Otherwise the single search is run instead. A stretch that fails from nothing applied
     *       fails from anything more, so the answer would still be no, but the single search may
     *       get stuck earlier, and its report is the one to give.
     * </ul>
     */
    private int search() {
      int[] bounds = stretches();
      int k = bounds.length - 1;
      if (k > 1) {
        Stretch[] walks = new Stretch[k];
        boolean[] passed = new boolean[k];
        boolean[] restricted = new boolean[k]; // passed without the earlier unanswered operations
        stopAt.set(Integer.MAX_VALUE);
        IntStream.range(0, k)
            .parallel()
            .forEach(
                i -> {
                  if (stopAt.get() < i) {
                    // A stretch before it failed, so it is moot: the answer is that stretch's,
                    // or else the single search's.
                    return;
                  }
                  State start = i == 0 ? State.ABSENT : afterPin(bounds[i] - 1);
                  // The first stretch is the start of the single search, so its work is never
                  // wasted; the others give up if their search grows far beyond a pass.
                  long budget =
                      i == 0 ? Long.MAX_VALUE : STEPS * (bounds[i + 1] - bounds[i] + opens);
                  int fresh = i == 0 ? 0 : firstCalledAfter(ret[bounds[i] - 1]);
                  Range range = new Range(bounds[i], bounds[i + 1]);
                  Stretch w = new Stretch(i, bounds[i], start, bounds[i + 1], budget, fresh, range);
                  boolean pass = w.run();
                  restricted[i] = pass && fresh > 0;
                  if (!pass && fresh > 0 && !w.aborted) {
                    w = new Stretch(i, bounds[i], start, bounds[i + 1], budget, 0, range);
                    pass = w.run();
                  }
                  walks[i] = w;
                  passed[i] = pass;
                  if (!pass) {
                    stopAt.accumulateAndGet(i, Math::min); // the stretches after it are moot
                  }
                });
        long[] used = new long[(opens + 63) / 64];
        boolean clean = true;
        boolean joins = true;
        for (int i = 0; i < k && joins; i++) {
          if (!passed[i]) {
            if (clean && !walks[i].aborted) {
              stuckIn = walks[i].range;
              return walks[i].deepest;
            }
            joins = false;
            break;
          }
          long[] mine = walks[i].ownApplied();
          for (int j = 0; j < used.length; j++) {
            joins &= restricted[i] || (used[j] & mine[j]) == 0;
            used[j] |= mine[j];
          }
          clean &= walks[i].clean();
        }
        if (joins) {
          return -1;
        }
      }
      stuckIn = all();
      Stretch w = new Stretch(0, 0, State.ABSENT, n, Long.MAX_VALUE, 0, stuckIn);
      return w.run() ? -1 : w.deepest;
    }

    /** The lowest rank that returns after {@code t}, or {@link #n} if none does. */
    private int firstReturnAfter(long t) {
      int lo = 0;
      int hi = n;
      while (lo < hi) {
        int mid = (lo + hi) >>> 1;
        if (ret[mid] > t) {
          hi = mid;
        } else {
          lo = mid + 1;
        }
      }
      return lo;
    }

    /** The input position of the answered operation of rank r. */
    private int answeredAt(int r) {
      return positions[lo + ((int) byRet[r] & ((1 << low) - 1))];
    }

    /** The one state a pin leaves. */
    private State afterPin(int p) {
      // Read from the operation: rank p is in the stretch before, which another thread copies.
      History.Op op = (History.Op) ops[answeredAt(p)];
      return switch (op.kind) {
        case DELETE -> State.ABSENT;
        case PUT -> new State(op.value, op.version);
        case GET -> new State(op.readValue, op.version);
        case RANGE, TXN -> throw new IllegalStateException("checked by MapModel: " + op);
      };
    }

    /** The first unanswered operation called after {@code t}, or {@link #opens} if none is. */
    private int firstCalledAfter(long t) {
      int lo = 0;
      int hi = opens;
      while (lo < hi) {
        int mid = (lo + hi) >>> 1;
        if (call[n + mid] > t) {
          hi = mid;
        } else {
          lo = mid + 1;
        }
      }
      return lo;
    }

    /**
     * Where the stretches searched in parallel begin, then {@link #n}: rank 0 and the rank after
     * each chosen pin, at least {@link #STRETCH} ranks apart. One stretch unless the history is
     * long enough to be worth splitting.
     */
    private int[] stretches() {
      if (!parallel || n < 2 * STRETCH || pins == 0) {
        return new int[] {0, n};
      }
      Ints bounds = new Ints();
      bounds.add(0);
      // The first pin at least STRETCH ranks past the last bound; the ranks before it are skipped.
      for (int p = STRETCH - 1; p < n - STRETCH; p++) {
        if (pin[p]) {
          bounds.add(p + 1);
          p += STRETCH - 1;
        }
      }
      bounds.add(n);
      return Arrays.copyOf(bounds.items, bounds.size);
    }

    /**
     * Marks the pins and returns how many there are. Rank p is a pin if it is called after every
     * lower rank returned and no other answered operation is called before it returns, and if it
     * leaves one state whatever it is applied to: a read, or a write that applied. Then every
     * linearization places it on its own, at prefix p with an empty window, and goes on from the
     * same configuration, (p + 1, no window, that state), with some set of unanswered operations
     * applied. A visit with none applied covers every other: each operation the others have left it
     * has left too. So once the search below a pin it reached with nothing applied is over without
     * success, the history is not linearizable, and the search stops instead of trying every
     * alternative below the pin, which could only lead back to it.
     */
    private int pins() {
      // Rank p runs alone if no higher rank is called before it returns, which is a look at the
      // earliest call above it, and no lower rank returns after it is called, which is a look at
      // the rank below, since returns grow with rank. So pins need no candidate lists, and the
      // lists of the stretches between them can be made in parallel.
      int count = 0;
      long earliest = Long.MAX_VALUE; // the earliest call above p
      for (int p = n - 1; p >= 0; p--) {
        long c = call[p];
        // Without branches: which way they go depends on the history, and a quarter of the ranks
        // of a generated history are pins. Times are not negative, so the differences cannot
        // overflow, and their sign bits give the comparisons.
        long before = p == 0 ? c - 1 : ret[p - 1];
        int isPin =
            (int) ((~(earliest - ret[p]) & (before - c)) >>> 63) & ((rankFlags[p] & SETTLES) >>> 3);
        earliest = Math.min(earliest, c);
        pin[p] = isPin != 0;
        count += isPin;
      }
      return count;
    }

    /**
     * As the fill of call, ret and rankFlags from the sorted packed longs {@code byRet} and the
     * fields by position, then {@link #pins}, in one pass from the highest rank down: the return
     * time of the rank below, which a pin's test needs before that rank is reached, is read from
     * its packed long.
     */
    private int pinsPacked(long[] byRet, long[] calls, byte[] flags) {
      int mask = (1 << low) - 1;
      int count = 0;
      long earliest = Long.MAX_VALUE; // the earliest call above p
      for (int p = n - 1; p >= 0; p--) {
        long v = byRet[p];
        int j = (int) v & mask;
        long c = calls[j];
        long r = v >>> low;
        byte f = flags[j];
        call[p] = c;
        ret[p] = r;
        rankFlags[p] = f;
        long before = p == 0 ? c - 1 : byRet[p - 1] >>> low;
        int isPin = (int) ((~(earliest - r) & (before - c)) >>> 63) & ((f & SETTLES) >>> 3);
        earliest = Math.min(earliest, c);
        pin[p] = isPin != 0;
        count += isPin;
      }
      return count;
    }

    /**
     * Describes where the search got stuck: the operation of rank {@code deepest} and the
     * operations around it. Only the ranks that can appear are read, since on a long history each
     * is an object somewhere else in memory: those that return after the stuck one is called, which
     * are the ranks from a point found by binary search up to it, and the ranks running at its
     * return.
     */
    private String report(String key, int deepest) {
      History.Op stuck = (History.Op) ops[answeredAt(deepest)];
      StringBuilder sb =
          new StringBuilder("not linearizable on key ")
              .append(key)
              .append(": no order of the operations explains ")
              .append(stuck)
              .append("\nthe operations up to it, with those running at the same time:");
      // The higher ranks called before the stuck one returns are its candidates. Any other higher
      // rank is called after that return, so it is not shown, and its call is later than the
      // return of rank deepest - 8, which bounds the earliest call shown from below.
      Ints later = new Ints();
      Lists lists = stuckIn.lists();
      int[] candStart = lists.start();
      int[] cand = lists.cand();
      int p = deepest - lists.base();
      for (int at = candStart[p]; at < candStart[p + 1]; at++) {
        if (cand[at] > deepest) {
          later.add(cand[at]);
        }
      }
      Arrays.sort(later.items, 0, later.size); // rank order, as before the sort by call below
      long from = call[Math.max(0, deepest - 8)];
      for (int r = firstReturnAfter(call[deepest]); r <= deepest; r++) {
        from = Math.min(from, call[r]);
      }
      for (int i = 0; i < later.size; i++) {
        from = Math.min(from, call[later.items[i]]);
      }
      List<History.Op> shown = new ArrayList<>();
      for (int r = firstReturnAfter(from - 1); r <= deepest; r++) {
        shown.add((History.Op) ops[answeredAt(r)]);
      }
      for (int i = 0; i < later.size; i++) {
        shown.add((History.Op) ops[answeredAt(later.items[i])]);
      }
      for (History.Op o : openAsCalled) {
        if (o.call <= stuck.ret) {
          shown.add(o);
        }
      }
      shown.sort(Comparator.comparingLong(o -> o.call)); // stable: ties stay in that order
      for (History.Op o : shown) {
        sb.append("\n  ").append(o);
      }
      return sb.toString();
    }
  }
}
