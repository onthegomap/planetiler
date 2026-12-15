package com.onthegomap.planetiler.collection;

import com.onthegomap.planetiler.util.DiskBacked;
import com.onthegomap.planetiler.util.MemoryEstimator;
import java.io.Closeable;

/**
 * A large array of primitives. A single thread appends all elements then allows random access from multiple threads.
 * <p>
 * {@link AppendStoreRam} stores all data in {@link java.nio.ByteBuffer ByteBuffers} in RAM and {@link AppendStoreMmap}
 * stores all data in a memory-mapped file.
 */
interface AppendStore extends Closeable, MemoryEstimator.HasEstimate, DiskBacked {

  /** Returns the number of elements in the array */
  long size();

  default void checkIndexInBounds(long index) {
    if (index >= size()) {
      throw new IndexOutOfBoundsException("index: " + index + " size: " + size());
    }
  }

  @Override
  default long estimateMemoryUsageBytes() {
    return 0;
  }

  @Override
  default long diskUsageBytes() {
    return 0;
  }

  /** An array of ints. */
  interface Ints extends AppendStore {

    static Ints create(Storage storage, Storage.Params params) {
      return switch (storage) {
        case DIRECT -> new AppendStoreRam.Ints(true);
        case RAM -> new AppendStoreRam.Ints(false);
        case MMAP -> new AppendStoreMmap.Ints(params);
      };
    }

    void appendInt(int value);

    int getInt(long index);
  }

  /** An array of longs. */
  interface Longs extends AppendStore {

    static Longs create(Storage storage, Storage.Params params) {
      return switch (storage) {
        case DIRECT -> new AppendStoreRam.Longs(true, params);
        case RAM -> new AppendStoreRam.Longs(false, params);
        case MMAP -> new AppendStoreMmap.Longs(params);
      };
    }

    void appendLong(long value);

    long getLong(long index);
  }

}
