package io.github.laiwf94.keel.bench;

import com.sun.management.GarbageCollectionNotificationInfo;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryPoolMXBean;
import java.lang.management.MemoryType;
import java.lang.management.MemoryUsage;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import javax.management.NotificationEmitter;
import javax.management.NotificationListener;
import javax.management.openmbean.CompositeData;

/**
 * The most heap in use right after any collection since the last {@link #reset}: an upper bound on
 * the live data, which is what a smaller heap would have to hold. A peak of heap use without a
 * collection mostly measures how much garbage the young generation is sized for.
 */
public final class HeapPeak {
  private static final AtomicLong PEAK_AFTER_GC = new AtomicLong();

  private static final Set<String> HEAP_POOLS = new HashSet<>();

  static {
    for (MemoryPoolMXBean p : ManagementFactory.getMemoryPoolMXBeans()) {
      if (p.getType() == MemoryType.HEAP) {
        HEAP_POOLS.add(p.getName());
      }
    }
    NotificationListener listener =
        (n, handback) -> {
          if (!n.getType()
              .equals(GarbageCollectionNotificationInfo.GARBAGE_COLLECTION_NOTIFICATION)) {
            return;
          }
          GarbageCollectionNotificationInfo info =
              GarbageCollectionNotificationInfo.from((CompositeData) n.getUserData());
          long used = 0;
          for (Map.Entry<String, MemoryUsage> e :
              info.getGcInfo().getMemoryUsageAfterGc().entrySet()) {
            if (HEAP_POOLS.contains(e.getKey())) {
              used += e.getValue().getUsed();
            }
          }
          PEAK_AFTER_GC.accumulateAndGet(used, Math::max);
        };
    for (GarbageCollectorMXBean gc : ManagementFactory.getGarbageCollectorMXBeans()) {
      if (gc instanceof NotificationEmitter emitter) {
        emitter.addNotificationListener(listener, null, null);
      }
    }
  }

  private HeapPeak() {}

  /** Collects and starts a new peak. */
  public static void reset() {
    System.gc();
    PEAK_AFTER_GC.set(0);
  }

  /** Collects once more, so the result includes what is live at the end, and reads the peak. */
  public static long peak() {
    System.gc();
    // Notifications arrive on a JMX thread shortly after the collection.
    long deadline = System.nanoTime() + 1_000_000_000L;
    while (PEAK_AFTER_GC.get() == 0 && System.nanoTime() < deadline) {
      Thread.onSpinWait();
    }
    return PEAK_AFTER_GC.get();
  }
}
