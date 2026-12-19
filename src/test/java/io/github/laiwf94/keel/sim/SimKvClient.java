package io.github.laiwf94.keel.sim;

import io.github.laiwf94.keel.kv.Command;
import io.github.laiwf94.keel.kv.KvMachine;
import io.github.laiwf94.keel.kv.Result;
import io.github.laiwf94.keel.raft.ReadMode;
import io.github.laiwf94.keel.replica.Outcome;
import io.github.laiwf94.keel.replica.ReadOutcome;
import io.github.laiwf94.keel.replica.StateMachine;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * A simulated client. It keeps one session, issues one operation at a time, retries a write under
 * the same sequence number until it gets an answer, and gives up after a deadline, leaving the
 * operation open in the history.
 *
 * <p>The {@link Mix#KEYS} mix reads and writes single keys, which {@link Linearizability} checks
 * one key at a time. The {@link Mix#WIDE} mix adds range reads, puts with a time to live,
 * transactions and expiry sweeps, which {@link MapModel} checks over the whole map: commands carry
 * the simulator's time as their timestamp, and reads report the replicated clock they saw.
 */
final class SimKvClient {
  static final int ATTEMPT_TIMEOUT_MS = 150;
  static final int OP_TIMEOUT_MS = 1_500;

  /** Which operations a client issues. */
  enum Mix {
    KEYS,
    WIDE
  }

  /**
   * Half the TTLs are about as long as an operation takes, so keys expire between writes; the rest
   * are long enough that most keys are overwritten first.
   */
  static final int SHORT_TTL_MS = 40;

  static final int LONG_TTL_MS = 300;

  private final int id;
  private final Simulation sim;
  private final History history;
  private final List<String> keys;
  private final long stopAt;
  private final Map<String, Long> lastSeen = new HashMap<>();
  private final Map<String, String> lastValue = new HashMap<>();
  private final Mix mix;
  private List<String> nodeIds;
  private final ReadMode readMode;
  private String target;
  private long clientId;
  private long seq;
  private long attempt;
  int retries;

  SimKvClient(
      int id, Simulation sim, History history, List<String> keys, long stopAt, ReadMode readMode) {
    this(id, sim, history, keys, stopAt, readMode, Mix.KEYS);
  }

  SimKvClient(
      int id,
      Simulation sim,
      History history,
      List<String> keys,
      long stopAt,
      ReadMode readMode,
      Mix mix) {
    this.id = id;
    this.mix = mix;
    this.readMode = readMode;
    this.sim = sim;
    this.history = history;
    this.keys = keys;
    this.stopAt = stopAt;
    this.nodeIds = new ArrayList<>(sim.nodes.keySet());
    this.target = nodeIds.get(sim.rnd.nextInt(nodeIds.size()));
  }

  static KvMachine kv(StateMachine m) {
    if (m instanceof KvSimulationTest.ForgetfulSessions f) {
      return f.inner;
    }
    return m instanceof KvSimulationTest.Rewriting r ? r.inner : (KvMachine) m;
  }

  void start() {
    sim.schedule(sim.rnd.nextInt(50), this::register);
  }

  private void register() {
    if (sim.now() >= stopAt) {
      return;
    }
    long gen = ++attempt;
    sim.propose(
        target,
        Command.register(sim.now()).encode(),
        o -> sim.schedule(0, () -> onRegister(gen, o)));
    sim.schedule(
        ATTEMPT_TIMEOUT_MS,
        () -> {
          if (gen == attempt) {
            redirect(null);
            register();
          }
        });
  }

  private void onRegister(long gen, Outcome o) {
    if (gen != attempt) {
      return;
    }
    attempt++;
    if (o instanceof Outcome.Applied a) {
      clientId = Result.decode(a.result()).version();
      seq = 0;
      next();
      return;
    }
    redirect(o);
    sim.schedule(5, this::register);
  }

  private void redirect(Outcome o) {
    if (o instanceof Outcome.NotLeader nl && nl.leaderHint().isPresent()) {
      target = nl.leaderHint().get();
    } else {
      nodeIds = new ArrayList<>(sim.nodes.keySet());
      target = nodeIds.get(sim.rnd.nextInt(nodeIds.size()));
    }
  }

  private void next() {
    if (sim.now() >= stopAt) {
      return;
    }
    if (mix == Mix.WIDE) {
      nextWide();
      return;
    }
    String key = keys.get(sim.rnd.nextInt(keys.size()));
    int pick = sim.rnd.nextInt(13);
    if (!sim.plan.step(sim.now(), "c" + id + " " + describe(pick, key))) {
      // The plan leaves this operation out; the client pauses about as long as one takes.
      sim.schedule(10 + sim.rnd.nextInt(10), this::next);
      return;
    }
    if (pick >= 10) {
      read(history.call(id, History.Kind.GET, key, null, -1), sim.now() + OP_TIMEOUT_MS);
      return;
    }
    History.Op op;
    Command cmd;
    seq++;
    if (pick < 6) {
      String value = "c" + id + "-" + seq;
      op = history.call(id, History.Kind.PUT, key, value, -1);
      cmd = Command.put(sim.now(), clientId, seq, key, Simulation.bytes(value), -1);
    } else if (pick < 8) {
      String value = "c" + id + "-" + seq;
      long expected = lastSeen.getOrDefault(key, Command.ABSENT);
      op = history.call(id, History.Kind.PUT, key, value, expected);
      cmd = Command.put(sim.now(), clientId, seq, key, Simulation.bytes(value), expected);
    } else {
      long expected = pick == 8 ? -1 : lastSeen.getOrDefault(key, Command.ABSENT);
      op = history.call(id, History.Kind.DELETE, key, null, expected);
      cmd = Command.delete(sim.now(), clientId, seq, key, expected);
    }
    send(op, cmd.encode(), sim.now() + OP_TIMEOUT_MS);
  }

  static final int WIDE_PICKS = 20;

  /** The next operation of the {@link Mix#WIDE} mix. */
  private void nextWide() {
    String key = keys.get(sim.rnd.nextInt(keys.size()));
    int pick = sim.rnd.nextInt(WIDE_PICKS);
    if (!sim.plan.step(sim.now(), "c" + id + " " + describeWide(pick, key))) {
      sim.schedule(10 + sim.rnd.nextInt(10), this::next);
      return;
    }
    long now = sim.now();
    if (pick == 16) {
      // An expiry sweep, as the leader's sweeper proposes: it moves the clock and removes up to two
      // expired keys from memory. Nobody waits for it, and it is not part of the history.
      sim.propose(target, Command.expire(now, 2).encode(), o -> {});
      sim.schedule(sim.rnd.nextInt(10), this::next);
      return;
    }
    History.Op op;
    if ((pick >= 7 && pick <= 9) || pick >= 17) {
      op = history.call(id, History.Kind.GET, key, null, -1);
    } else if (pick == 10 || pick == 11) {
      KvMachine.Range range =
          pick == 10
              ? KvMachine.Range.all()
              : sim.rnd.nextBoolean()
                  ? KvMachine.Range.between(keys.get(0), Optional.of(keys.get(keys.size() - 1)))
                  : KvMachine.Range.prefix(keys.get(1));
      op = history.callRange(id, range);
    } else {
      seq++;
      String value = "c" + id + "-" + seq;
      Command cmd;
      if (pick >= 12) {
        List<Command.Compare> compares = new ArrayList<>();
        for (int i = sim.rnd.nextInt(3); i > 0; i--) {
          compares.add(compare(keys.get(sim.rnd.nextInt(keys.size()))));
        }
        List<String> shuffled = new ArrayList<>(keys);
        java.util.Collections.shuffle(shuffled, new java.util.Random(sim.rnd.nextLong()));
        List<Command.Mutation> mutations = new ArrayList<>();
        for (String k : shuffled.subList(0, 1 + sim.rnd.nextInt(keys.size()))) {
          int m = sim.rnd.nextInt(4);
          mutations.add(
              m == 0
                  ? Command.Mutation.delete(k)
                  : m == 1
                      ? Command.Mutation.putWithTtl(k, Simulation.bytes(value), ttl())
                      : Command.Mutation.put(k, Simulation.bytes(value)));
        }
        op = history.callTxn(id, compares, mutations);
        cmd = Command.txn(now, clientId, seq, compares, mutations);
      } else if (pick <= 4) {
        long expected = pick >= 3 ? lastSeen.getOrDefault(key, Command.ABSENT) : -1;
        op = history.call(id, History.Kind.PUT, key, value, expected);
        if (pick >= 1 && pick <= 3) {
          op.ttlMs = ttl();
          cmd =
              Command.putWithTtl(
                  now, clientId, seq, key, Simulation.bytes(value), expected, op.ttlMs);
        } else {
          cmd = Command.put(now, clientId, seq, key, Simulation.bytes(value), expected);
        }
      } else {
        long expected = pick == 5 ? -1 : lastSeen.getOrDefault(key, Command.ABSENT);
        op = history.call(id, History.Kind.DELETE, key, null, expected);
        cmd = Command.delete(now, clientId, seq, key, expected);
      }
      op.stamp = now;
      send(op, cmd.encode(), now + OP_TIMEOUT_MS);
      return;
    }
    read(op, now + OP_TIMEOUT_MS);
  }

  private long ttl() {
    return 1L + sim.rnd.nextInt(sim.rnd.nextBoolean() ? SHORT_TTL_MS : LONG_TTL_MS);
  }

  /** A clause on {@code key} that holds or fails depending on what others did since it last saw. */
  private Command.Compare compare(String key) {
    long seen = lastSeen.getOrDefault(key, Command.ABSENT);
    byte[] value = Simulation.bytes(lastValue.getOrDefault(key, "none"));
    return switch (sim.rnd.nextInt(4)) {
      case 0 -> Command.Compare.version(key, Command.Relation.EQUAL, seen);
      case 1 -> Command.Compare.version(key, Command.Relation.GREATER, 0);
      case 2 -> Command.Compare.value(key, Command.Relation.EQUAL, value);
      default -> Command.Compare.value(key, Command.Relation.NOT_EQUAL, value);
    };
  }

  /** The operation {@link #nextWide} issues for a given pick, in words. */
  static String describeWide(int pick, String key) {
    if ((pick >= 7 && pick <= 9) || pick >= 17) {
      return "get " + key;
    }
    return switch (pick) {
      case 0 -> "put " + key;
      case 1, 2 -> "put " + key + " with a ttl";
      case 3 -> "put " + key + " with a ttl if unchanged";
      case 4 -> "put " + key + " if unchanged";
      case 5 -> "delete " + key;
      case 6 -> "delete " + key + " if unchanged";
      case 10, 11 -> "range";
      case 16 -> "expiry sweep";
      default -> "txn";
    };
  }

  /** The operation {@link #next} issues for a given pick, in words. */
  static String describe(int pick, String key) {
    if (pick >= 10) {
      return "get " + key;
    } else if (pick < 6) {
      return "put " + key;
    } else if (pick < 8) {
      return "put " + key + " if unchanged";
    } else if (pick == 8) {
      return "delete " + key;
    }
    return "delete " + key + " if unchanged";
  }

  private void send(History.Op op, byte[] cmd, long deadline) {
    if (sim.now() >= deadline) {
      next(); // give up; the operation stays open in the history
      return;
    }
    long gen = ++attempt;
    sim.propose(target, cmd, o -> sim.schedule(0, () -> onReply(gen, op, cmd, deadline, o)));
    sim.schedule(
        ATTEMPT_TIMEOUT_MS,
        () -> {
          if (gen == attempt) {
            retries++;
            redirect(null);
            send(op, cmd, deadline);
          }
        });
  }

  private void read(History.Op op, long deadline) {
    if (sim.now() >= deadline) {
      next();
      return;
    }
    long gen = ++attempt;
    // Half the linearizable reads go to a random node, so followers serve them by forwarding to
    // the leader and the checker sees those answers too.
    String at =
        readMode == ReadMode.LINEARIZABLE && sim.rnd.nextBoolean()
            ? nodeIds.get(sim.rnd.nextInt(nodeIds.size()))
            : target;
    sim.read(
        at,
        readMode,
        (node, o) -> {
          if (gen != attempt) {
            return;
          }
          attempt++;
          if (o instanceof ReadOutcome.Served) {
            // Read the state machine now, on the replica's turn, as the server does.
            KvMachine kv = kv(node.machine);
            op.answeredAt = sim.now();
            if (mix == Mix.WIDE) {
              op.clock = kv.clock();
            }
            if (op.kind == History.Kind.RANGE) {
              List<History.Item> items = new ArrayList<>();
              for (KvMachine.Entry e :
                  kv.scan(op.range, Optional.empty(), 1_000, Long.MAX_VALUE, false).entries()) {
                String value = text(e.value().bytes());
                items.add(new History.Item(e.key(), value, e.value().version()));
                saw(e.key(), value, e.value().version());
              }
              history.range(op, items);
            } else {
              var v = kv.get(op.key);
              String value = v.map(x -> text(x.bytes())).orElse(null);
              long version = v.map(KvMachine.Value::version).orElse(0L);
              history.read(op, value, version);
              if (mix == Mix.WIDE) {
                saw(op.key, value, version);
              }
            }
            sim.schedule(sim.rnd.nextInt(10), this::next);
            return;
          }
          retries++;
          redirect(
              o instanceof ReadOutcome.NotLeader nl
                  ? new Outcome.NotLeader(nl.leaderHint())
                  : null);
          sim.schedule(5 + sim.rnd.nextInt(10), () -> read(op, deadline));
        });
    sim.schedule(
        ATTEMPT_TIMEOUT_MS,
        () -> {
          if (gen == attempt) {
            retries++;
            redirect(null);
            read(op, deadline);
          }
        });
  }

  private void onReply(long gen, History.Op op, byte[] cmd, long deadline, Outcome o) {
    if (gen != attempt) {
      return;
    }
    attempt++;
    if (o instanceof Outcome.Applied a) {
      Result r = Result.decode(a.result());
      switch (r.status()) {
        case OK, CONFLICT, COMPARE_FAILED -> {
          boolean ok = r.status() == Result.Status.OK;
          op.answeredAt = sim.now();
          history.write(op, ok, r.version());
          if (op.kind == History.Kind.TXN) {
            for (Command.Mutation m : ok ? op.mutations : List.<Command.Mutation>of()) {
              saw(m.key(), m.delete() ? null : text(m.value()), m.delete() ? 0 : r.version());
            }
          } else {
            long seen = ok && op.kind == History.Kind.DELETE ? 0 : r.version();
            lastSeen.put(op.key, seen);
            if (ok && op.kind == History.Kind.PUT) {
              lastValue.put(op.key, op.value);
            }
          }
          sim.schedule(sim.rnd.nextInt(10), this::next);
        }
        default -> sim.schedule(0, this::register); // session gone: the write stays open
      }
      return;
    }
    retries++;
    redirect(o);
    sim.schedule(5 + sim.rnd.nextInt(10), () -> send(op, cmd, deadline));
  }

  /** Notes what {@code key} held, for the conditions of later writes. */
  private void saw(String key, String value, long version) {
    lastSeen.put(key, version);
    if (value != null) {
      lastValue.put(key, value);
    }
  }

  private static String text(byte[] bytes) {
    return new String(bytes, StandardCharsets.UTF_8);
  }
}
