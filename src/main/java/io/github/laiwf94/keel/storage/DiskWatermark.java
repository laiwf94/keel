package io.github.laiwf94.keel.storage;

import io.github.laiwf94.keel.obs.Log;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Decides whether a node takes new writes from the space left on its data directory's volume.
 *
 * <p>There are two marks. Once the volume passes the high mark the node refuses new writes, and it
 * keeps refusing them until the volume is back under the low mark, so a volume hovering at one
 * threshold does not flap between the two states. A mark is either a share of the volume in use,
 * written {@code 95%}, or an amount of space left, written as bytes with an optional binary suffix
 * ({@code 2g}, {@code 512MiB}). The volume is above a percentage mark when more than that share of
 * it is in use, and above a byte mark when less than that much space is left. Both marks must be of
 * the same kind, and the low one must be below the high one.
 *
 * <p>Space in use is the volume's size less the space this process may still write, which leaves
 * out blocks the file system reserves for root, so the marks measure what the node can actually
 * use. The volume is looked at no more often than {@link #DEFAULT_RECHECK}, on the thread that
 * asks, so a write costs a volatile read except once per interval. A look that fails keeps the last
 * decision and is logged at most once a minute.
 *
 * <p>Thread-safe.
 */
public final class DiskWatermark {
  /** How often the volume is looked at, at most. */
  public static final Duration DEFAULT_RECHECK = Duration.ofMillis(250);

  /** The space on a volume. */
  public interface Volume {
    /** Size of the volume in bytes. */
    long total() throws IOException;

    /** Bytes this process may still write. */
    long usable() throws IOException;

    /** The volume that holds {@code dir}. */
    static Volume of(Path dir) throws IOException {
      FileStore store = Files.getFileStore(dir);
      return new Volume() {
        @Override
        public long total() throws IOException {
          return store.getTotalSpace();
        }

        @Override
        public long usable() throws IOException {
          return store.getUsableSpace();
        }
      };
    }
  }

  /**
   * One threshold: a share of the volume in use, or an amount of space left.
   *
   * @param percent true for a share in use, in percent; false for bytes left
   * @param value the share, above 0 and at most 100, or the bytes, at least 0
   */
  public record Mark(boolean percent, double value) {
    private static final Pattern PERCENT = Pattern.compile("(\\d{1,3}(?:\\.\\d{1,3})?)%");
    private static final Pattern BYTES =
        Pattern.compile("(\\d{1,19})\\s*(?:([kmgt])(?:i?b)?|b)?", Pattern.CASE_INSENSITIVE);

    public Mark {
      if (percent ? !(value > 0 && value <= 100) : !(value >= 0 && value <= Long.MAX_VALUE)) {
        throw new IllegalArgumentException(
            percent
                ? "a percentage mark must be above 0% and at most 100%"
                : "a byte mark must not be negative");
      }
    }

    /** A share of the volume in use, in percent. */
    public static Mark used(double percent) {
      return new Mark(true, percent);
    }

    /** An amount of space left. */
    public static Mark free(long bytes) {
      return new Mark(false, bytes);
    }

    /**
     * Reads {@code 95%}, {@code 95.5%}, or bytes left such as {@code 1073741824}, {@code 1g},
     * {@code 512m}, {@code 512MiB} or {@code 64kb}. Suffixes are binary: {@code 1k} is 1,024 bytes.
     */
    public static Mark parse(String text) {
      String s = text.strip();
      Matcher p = PERCENT.matcher(s);
      if (p.matches()) {
        return used(Double.parseDouble(p.group(1)));
      }
      Matcher b = BYTES.matcher(s);
      if (b.matches()) {
        int shift =
            b.group(2) == null
                ? 0
                : switch (b.group(2).toLowerCase(Locale.ROOT)) {
                  case "k" -> 10;
                  case "m" -> 20;
                  case "g" -> 30;
                  default -> 40;
                };
        try {
          long n = Long.parseLong(b.group(1));
          if (n <= Long.MAX_VALUE >> shift) {
            return free(n << shift);
          }
        } catch (NumberFormatException e) {
          // Reported below.
        }
        throw new IllegalArgumentException(text + " is too large");
      }
      throw new IllegalArgumentException(
          "a disk mark is a percentage in use such as 95% or space left such as 2g, not " + text);
    }

    /** The bytes left at this mark on a volume of {@code total} bytes. */
    long freeBytes(long total) {
      if (!percent) {
        return (long) value;
      }
      // Space in use above value% is space left below (100 - value)%.
      return (long) Math.ceil(total * ((100 - value) / 100));
    }

    @Override
    public String toString() {
      if (percent) {
        return (value == Math.rint(value) ? Long.toString((long) value) : Double.toString(value))
            + "%";
      }
      return (long) value + " bytes left";
    }
  }

  /**
   * The two thresholds: writes stop above {@code high} and start again below {@code low}.
   *
   * @param enabled false to take writes whatever the space left
   */
  public record Marks(boolean enabled, Mark high, Mark low) {
    /** Writes stop when 95% of the volume is in use and start again under 90%. */
    public static final Marks DEFAULTS = new Marks(true, Mark.used(95), Mark.used(90));

    /** Writes are never refused for space. */
    public static final Marks OFF = new Marks(false, Mark.used(100), Mark.used(100));

    public Marks {
      if (enabled) {
        if (high.percent() != low.percent()) {
          throw new IllegalArgumentException(
              "the high and low disk marks must both be percentages or both be bytes left");
        }
        // A higher mark is more space in use, or fewer bytes left.
        if (high.percent() ? !(low.value() < high.value()) : !(low.value() > high.value())) {
          throw new IllegalArgumentException(
              "the low disk mark ("
                  + low
                  + ") must be below the high disk mark ("
                  + high
                  + ")"
                  + (high.percent() ? "" : ", so it leaves more space"));
        }
      }
    }

    /** Marks that stop writes above {@code high} and start them again below {@code low}. */
    public static Marks of(Mark high, Mark low) {
      return new Marks(true, high, low);
    }
  }

  /**
   * The last look at the volume.
   *
   * @param usable bytes this process may still write; -1 before the first look succeeds
   * @param total size of the volume; -1 before the first look succeeds
   * @param refusing whether new writes are refused
   */
  public record State(long usable, long total, boolean refusing) {}

  /** The start of the reason given for a write refused for lack of space. */
  public static final String REFUSED = "insufficient storage";

  private final Volume volume;
  private final Marks marks;
  private final LongSupplier nanoClock;
  private final long recheckNanos;
  private final Log log;
  private final AtomicLong nextCheck;
  private final LongAdder refused = new LongAdder();
  private final LongAdder transitions = new LongAdder();
  private final Object lock = new Object();
  private volatile State state = new State(-1, -1, false);

  /** A watermark that never refuses a write. */
  public static DiskWatermark off() {
    return new DiskWatermark(
        new Volume() {
          @Override
          public long total() {
            return -1;
          }

          @Override
          public long usable() {
            return -1;
          }
        },
        Marks.OFF,
        System::nanoTime,
        DEFAULT_RECHECK,
        new Log(
            "-",
            new PrintStream(OutputStream.nullOutputStream()),
            Clock.systemUTC(),
            Log.Level.ERROR));
  }

  /**
   * @param nanoClock monotonic nanoseconds, for when to look at the volume again
   * @param recheck the least time between two looks; zero to look at every question
   */
  public DiskWatermark(
      Volume volume, Marks marks, LongSupplier nanoClock, Duration recheck, Log log) {
    if (recheck.isNegative()) {
      throw new IllegalArgumentException("the recheck interval must not be negative");
    }
    this.volume = volume;
    this.marks = marks;
    this.nanoClock = nanoClock;
    this.recheckNanos = recheck.toNanos();
    this.log = log;
    this.nextCheck = new AtomicLong(nanoClock.getAsLong() + recheckNanos);
    if (marks.enabled()) {
      check();
    }
  }

  /** A watermark on the volume that holds {@code dir}, looked at every {@link #DEFAULT_RECHECK}. */
  public static DiskWatermark forDirectory(Path dir, Marks marks, Log log) throws IOException {
    if (!marks.enabled()) {
      return off();
    }
    return new DiskWatermark(Volume.of(dir), marks, System::nanoTime, DEFAULT_RECHECK, log);
  }

  public Marks marks() {
    return marks;
  }

  public boolean enabled() {
    return marks.enabled();
  }

  /**
   * Whether new writes are refused for lack of space, looking at the volume again if the last look
   * is older than the recheck interval. Each true answer counts as one refused write.
   */
  public boolean refuse() {
    if (!marks.enabled()) {
      return false;
    }
    recheck();
    if (state.refusing()) {
      refused.increment();
      return true;
    }
    return false;
  }

  /** The last look at the volume, looked at again first if it is older than the interval. */
  public State state() {
    if (marks.enabled()) {
      recheck();
    }
    return state;
  }

  /** Looks at the volume if the last look is older than the interval. */
  private void recheck() {
    long now = nanoClock.getAsLong();
    long next = nextCheck.get();
    // One thread wins the right to look; the others use the decision it is about to replace.
    if (now - next >= 0 && nextCheck.compareAndSet(next, now + recheckNanos)) {
      check();
    }
  }

  /** Writes refused for lack of space since start. */
  public long refused() {
    return refused.sum();
  }

  /** Times writes stopped or started again since start. */
  public long transitions() {
    return transitions.sum();
  }

  /**
   * The bytes left at which writes stop, on the volume as last seen; -1 when the marks are off or
   * the volume has not been seen.
   */
  public long highMarkFreeBytes() {
    State s = state;
    return marks.enabled() && s.total() >= 0 ? marks.high().freeBytes(s.total()) : -1;
  }

  /**
   * The bytes left above which writes start again, on the volume as last seen; -1 when the marks
   * are off or the volume has not been seen.
   */
  public long lowMarkFreeBytes() {
    State s = state;
    return marks.enabled() && s.total() >= 0 ? marks.low().freeBytes(s.total()) : -1;
  }

  /** Why a write was refused, for the client. */
  public String reason() {
    State s = state;
    return REFUSED
        + ": the data volume is above the high disk mark ("
        + marks.high()
        + "), with "
        + s.usable()
        + " of "
        + s.total()
        + " bytes left; writes resume below the low mark ("
        + marks.low()
        + "), and deletes are still taken";
  }

  /** Looks at the volume and moves between taking and refusing writes. */
  private void check() {
    synchronized (lock) {
      long total;
      long usable;
      try {
        total = volume.total();
        usable = volume.usable();
      } catch (IOException | RuntimeException e) {
        log.warnLimited("disk_watermark", 60_000, "disk_space_unavailable", "error", e.toString());
        return;
      }
      boolean was = state.refusing();
      boolean now;
      if (was) {
        now = usable < marks.low().freeBytes(total);
      } else {
        now = usable < marks.high().freeBytes(total);
      }
      state = new State(usable, total, now);
      if (now != was) {
        transitions.increment();
        if (now) {
          log.warn(
              "disk_high_watermark",
              "usable_bytes",
              usable,
              "total_bytes",
              total,
              "high_mark",
              marks.high(),
              "low_mark",
              marks.low(),
              "action",
              "refusing new writes");
        } else {
          log.info(
              "disk_low_watermark",
              "usable_bytes",
              usable,
              "total_bytes",
              total,
              "low_mark",
              marks.low(),
              "action",
              "taking writes again");
        }
      }
    }
  }
}
