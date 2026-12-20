package io.github.laiwf94.keel;

import io.github.laiwf94.keel.bench.Bench;
import io.github.laiwf94.keel.bench.BenchCompare;
import io.github.laiwf94.keel.client.KeelClient;
import io.github.laiwf94.keel.client.KeelException;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

/** The {@code load} and {@code verify} commands used by the demo. */
final class Workloads {
  private Workloads() {}

  /**
   * Writes unique keys from several clients until the duration ends, and appends every write the
   * cluster acknowledged to a file: {@code key, version, value} per line. Writes whose outcome is
   * unknown are counted but not recorded, because the cluster never promised them. With {@code
   * --stop-file}, the load also ends within about a second of that file appearing, so a script can
   * keep it running for exactly as long as some other step takes; the duration stays an upper
   * bound.
   */
  static int load(Main.Args a, PrintStream out)
      throws Main.UsageException, IOException, InterruptedException {
    Duration duration = a.duration("duration", "10s");
    int clients = a.integer("clients", 4);
    Path file = Path.of(a.get("out", "acked.log"));
    String prefix = a.get("prefix", "load");
    Optional<Path> stopFile = a.get("stop-file").map(Path::of);
    AtomicLong end = new AtomicLong(System.nanoTime() + duration.toNanos());
    AtomicLong acked = new AtomicLong();
    AtomicLong unknown = new AtomicLong();
    AtomicLong errors = new AtomicLong();
    List<Thread> threads = new ArrayList<>();
    try (BufferedWriter w = Files.newBufferedWriter(file, StandardCharsets.UTF_8)) {
      for (int c = 0; c < clients; c++) {
        KeelClient k = Main.client(a, a.get("token"));
        String keyPrefix = prefix + "-" + c + "-";
        threads.add(
            Thread.ofVirtual().start(() -> loadLoop(k, keyPrefix, end, w, acked, unknown, errors)));
      }
      long started = System.nanoTime();
      while (threads.stream().anyMatch(Thread::isAlive)) {
        Thread.sleep(1_000);
        if (stopFile.isPresent() && Files.exists(stopFile.get())) {
          end.set(System.nanoTime());
        }
        out.printf(
            "t=%ds acked=%d unknown=%d errors=%d%n",
            Duration.ofNanos(System.nanoTime() - started).toSeconds(),
            acked.get(),
            unknown.get(),
            errors.get());
      }
    }
    out.printf(
        "load done: acked=%d unknown=%d errors=%d%n", acked.get(), unknown.get(), errors.get());
    return 0;
  }

  private static void loadLoop(
      KeelClient k,
      String keyPrefix,
      AtomicLong end,
      BufferedWriter w,
      AtomicLong acked,
      AtomicLong unknown,
      AtomicLong errors) {
    try (k) {
      boolean session = false;
      long n = 0;
      while (System.nanoTime() - end.get() < 0) {
        try {
          if (!session) {
            k.openSession();
            session = true;
          }
          String key = keyPrefix + n++;
          String value = Main.randomValue();
          long version = k.put(key, value.getBytes(StandardCharsets.UTF_8));
          Main.appendLine(w, key + "\t" + version + "\t" + value, acked);
        } catch (KeelException e) {
          (e.outcomeUnknown() ? unknown : errors).incrementAndGet();
          if (e.status() == 410) {
            session = false;
          }
        }
      }
    } catch (IOException e) {
      errors.incrementAndGet();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  /** Reads back every write in a load file with linearizable reads. Exit code 1 if any is lost. */
  static int verify(Main.Args a, PrintStream out)
      throws Main.UsageException, IOException, InterruptedException {
    Path file = Path.of(a.get("in", "acked.log"));
    List<String[]> writes = new ArrayList<>();
    for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
      String[] f = line.split("\t", -1);
      if (f.length != 3) {
        throw new Main.UsageException("bad line in " + file + ": " + line);
      }
      writes.add(f);
    }
    int workers = Math.max(1, Math.min(a.integer("clients", 8), writes.size()));
    AtomicLong present = new AtomicLong();
    AtomicLong lost = new AtomicLong();
    List<String> problems = java.util.Collections.synchronizedList(new ArrayList<>());
    List<Thread> threads = new ArrayList<>();
    for (int t = 0; t < workers; t++) {
      KeelClient k = Main.client(a, a.get("token"));
      int offset = t;
      threads.add(
          Thread.ofVirtual()
              .start(
                  () -> {
                    try (k) {
                      for (int i = offset; i < writes.size(); i += workers) {
                        String[] f = writes.get(i);
                        Optional<KeelClient.Versioned> v = k.get(f[0], "linearizable");
                        if (v.isPresent() && v.get().text().equals(f[2])) {
                          present.incrementAndGet();
                        } else {
                          lost.incrementAndGet();
                          problems.add("LOST " + f[0] + " version " + f[1]);
                        }
                      }
                    } catch (KeelException e) {
                      problems.add("ERROR " + e.getMessage());
                      lost.incrementAndGet();
                    } catch (InterruptedException e) {
                      Thread.currentThread().interrupt();
                    }
                  }));
    }
    for (Thread t : threads) {
      t.join();
    }
    problems.stream().limit(20).forEach(out::println);
    out.printf("verify: checked=%d present=%d lost=%d%n", writes.size(), present.get(), lost.get());
    return lost.get() == 0 ? 0 : 1;
  }

  /**
   * Runs the benchmark workloads one after another and prints a table. With {@code --json <file>},
   * also writes the results to that file as a JSON array.
   */
  static int bench(Main.Args a, PrintStream out)
      throws Main.UsageException, IOException, InterruptedException {
    List<Bench.Workload> workloads = new ArrayList<>();
    for (String w : a.get("workloads", "write,read-linearizable,read-lease").split(",", -1)) {
      try {
        workloads.add(Bench.Workload.valueOf(w.trim().toUpperCase(Locale.ROOT).replace('-', '_')));
      } catch (IllegalArgumentException e) {
        throw new Main.UsageException("unknown workload " + w);
      }
    }
    int clients = a.integer("clients", 16);
    int keys = a.integer("keys", 1000);
    int valueSize = a.integer("value-size", 100);
    if (clients < 1 || keys < 1 || valueSize < 0) {
      throw new Main.UsageException("--clients and --keys must be positive");
    }
    Duration warmup = a.duration("warmup", "2s");
    Duration measure = a.duration("duration", "10s");
    Optional<Path> json = a.get("json").map(Path::of);
    KeelClient.Options opts = Main.clientOptions(a, a.get("token"));
    boolean spread = a.get("spread").isPresent();
    out.println(Bench.header());
    List<Bench.Result> results = new ArrayList<>();
    for (Bench.Workload w : workloads) {
      Bench.Result r =
          Bench.run(
              worker -> new KeelClient(spread ? Bench.spread(opts, worker) : opts),
              w,
              clients,
              keys,
              valueSize,
              warmup,
              measure);
      results.add(r);
      out.println(Bench.row(r));
    }
    if (json.isPresent()) {
      Files.writeString(json.get(), Bench.json(results) + "\n", StandardCharsets.UTF_8);
    }
    return 0;
  }

  /** Writes the medians of a {@code bench/linux/run.sh} run as a baseline, to a file or stdout. */
  static int benchBaseline(Main.Args a, PrintStream out) throws Main.UsageException, IOException {
    if (a.positional.size() != 1) {
      throw new Main.UsageException("bench-baseline needs one run file");
    }
    Path run = Path.of(a.positional.get(0));
    String note =
        a.get("note", "Medians over the rounds of " + run.getFileName() + ", by bench-baseline");
    String baseline;
    try {
      baseline = BenchCompare.baseline(Files.readAllBytes(run), note);
    } catch (BenchCompare.BadInput e) {
      throw new IOException(run + ": " + e.getMessage(), e);
    }
    Optional<Path> dest = a.get("out").map(Path::of);
    if (dest.isPresent()) {
      Files.writeString(dest.get(), baseline, StandardCharsets.UTF_8);
      out.println("baseline written to " + dest.get());
    } else {
      out.print(baseline);
    }
    return 0;
  }

  /**
   * Compares a run against a baseline and prints every number with its change. Exits 1 if any
   * number is worse by more than the threshold, and 2 if the runs cannot be compared.
   */
  static int benchCompare(Main.Args a, PrintStream out, PrintStream err)
      throws Main.UsageException, IOException {
    if (a.positional.size() != 2) {
      throw new Main.UsageException("bench-compare needs a baseline file and a run file");
    }
    double threshold;
    try {
      threshold = Double.parseDouble(a.get("threshold", "5"));
    } catch (NumberFormatException e) {
      throw new Main.UsageException("--threshold must be a number of percent");
    }
    boolean ignoreSetup = a.get("ignore-setup").isPresent();
    BenchCompare.Report report;
    try {
      report =
          BenchCompare.compare(
              Files.readAllBytes(Path.of(a.positional.get(0))),
              Files.readAllBytes(Path.of(a.positional.get(1))),
              threshold,
              ignoreSetup);
    } catch (BenchCompare.BadInput e) {
      err.println("keel: " + e.getMessage());
      return 2;
    }
    out.print(report.text());
    return report.regressed() ? 1 : 0;
  }
}
