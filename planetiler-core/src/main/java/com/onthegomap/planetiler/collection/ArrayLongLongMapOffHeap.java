package com.onthegomap.planetiler.collection;

import static java.lang.foreign.ValueLayout.JAVA_LONG;

import com.onthegomap.planetiler.util.AnonymousMemory;
import java.lang.foreign.MemorySegment;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAccumulator;

/**
 * An {@link LongLongMap.Type#ARRAY} map outside the JVM heap backed by a single sparse slab of {@link AnonymousMemory},
 * only on platforms that support it (linux).
 */
class ArrayLongLongMapOffHeap implements LongLongMap {
  private static final long MAX_KEY = ArrayLongLongMapRam.DEFAULT_MAX_KEY;
  private final MemorySegment memory = AnonymousMemory.reserve(MAX_KEY * Long.BYTES);
  private final LongAccumulator highestKey = new LongAccumulator(Math::max, -1);
  private final AtomicBoolean closed = new AtomicBoolean();

  @Override
  public Writer newWriter() {
    return new Writer() {
      private long highestKeyWritten = -1;

      @Override
      public BlockWriter newBlock() {
        return this::put;
      }

      private void put(long key, long value) {
        if (key < 0 || key >= MAX_KEY) {
          throw new IllegalArgumentException(
            "Key " + key + " is outside the array node map's range [0, " + MAX_KEY + ")");
        }
        memory.set(JAVA_LONG, key * Long.BYTES, value);
        if (key > highestKeyWritten) {
          // Publish progress every ~1M keys so memory usage shows up in the logs while writes are still going.
          if ((key >>> 20) != (highestKeyWritten >>> 20)) {
            highestKey.accumulate(key);
          }
          highestKeyWritten = key;
        }
      }

      @Override
      public void close() {
        highestKey.accumulate(highestKeyWritten);
      }
    };
  }

  @Override
  public long get(long key) {
    if (key < 0 || key >= MAX_KEY) {
      return MISSING_VALUE;
    }
    long result = memory.get(JAVA_LONG, key * Long.BYTES);
    return result == 0 ? MISSING_VALUE : result;
  }

  @Override
  public long estimateMemoryUsageBytes() {
    // upper bound on memory based on highest key written (some pages might not have been written)
    return (highestKey.get() + 1) * Long.BYTES;
  }

  @Override
  public void close() {
    // OsmReader and Planetiler both close the node map, and unmapping the range twice could unmap something else
    if (closed.compareAndSet(false, true)) {
      AnonymousMemory.release(memory);
    }
  }
}
