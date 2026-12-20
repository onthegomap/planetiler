package com.onthegomap.planetiler.collection;

import com.onthegomap.planetiler.util.MemoryEstimator;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * An {@link LongLongMap.Type#ARRAY} map on the JVM heap, with a slot for every key up to the largest one written.
 * <p>
 * Writers may write any keys, in any order, from many threads at once.
 */
class ArrayLongLongMapRam implements LongLongMap {
  // Key k lives in segments[k >>> segmentBits][k & segmentMask], and 0 in a slot means the key is missing.
  // Segments get created the first time a writer reaches them, so memory grows with the range of keys written.

  // Allow up to 68B vs. 13.5B in December 2026
  static final long DEFAULT_MAX_KEY = 1L << 36;
  // 1MB per segment
  private static final int DEFAULT_SEGMENT_BITS = 17;
  private static final VarHandle SEGMENT = MethodHandles.arrayElementVarHandle(long[][].class);

  private final int segmentBits;
  private final long segmentMask;
  private final long maxKey;
  private final long[][] segments;
  private final AtomicInteger segmentCount = new AtomicInteger();

  ArrayLongLongMapRam() {
    this(DEFAULT_SEGMENT_BITS, DEFAULT_MAX_KEY);
  }

  ArrayLongLongMapRam(int segmentBits, long maxKey) {
    this.segmentBits = segmentBits;
    this.segmentMask = (1L << segmentBits) - 1;
    this.maxKey = maxKey;
    this.segments = new long[Math.toIntExact((maxKey + segmentMask) >>> segmentBits)][];
  }

  @Override
  public Writer newWriter() {
    return new Writer() {
      private long[] segment = null;
      private long segmentIndex = -1;

      @Override
      public BlockWriter newBlock() {
        return this::put;
      }

      private void put(long key, long value) {
        if (key < 0 || key >= maxKey) {
          throw new IllegalArgumentException(
            "Key " + key + " is outside the array node map's range [0, " + maxKey + ")");
        }
        long index = key >>> segmentBits;
        if (index != segmentIndex) {
          segment = getOrCreateSegment((int) index);
          segmentIndex = index;
        }
        segment[(int) (key & segmentMask)] = value;
      }
    };
  }

  private long[] getOrCreateSegment(int index) {
    long[] existing = (long[]) SEGMENT.getAcquire(segments, index);
    if (existing != null) {
      return existing;
    }
    // handle multiple threads potentially adding the same segment at the same time without lock contention
    // worst case multiple threads allocate the 1MB and all but one get thrown away
    long[] created = new long[1 << segmentBits];
    long[] winner = (long[]) SEGMENT.compareAndExchange(segments, index, (long[]) null, created);
    if (winner == null) {
      segmentCount.incrementAndGet();
      return created;
    }
    return winner;
  }

  @Override
  public long get(long key) {
    if (key < 0 || key >= maxKey) {
      return MISSING_VALUE;
    }
    // A plain read is enough: reads only start after every writer has finished.
    long[] segment = segments[(int) (key >>> segmentBits)];
    long result = segment == null ? 0 : segment[(int) (key & segmentMask)];
    return result == 0 ? MISSING_VALUE : result;
  }

  @Override
  public long estimateMemoryUsageBytes() {
    return MemoryEstimator.estimateObjectArraySize(segments.length) +
      segmentCount.get() * MemoryEstimator.estimateLongArraySize(1 << segmentBits);
  }

  @Override
  public void close() {
    // the garbage collector frees the segments
  }
}
