package com.onthegomap.planetiler.collection;

import com.onthegomap.planetiler.util.DiskBacked;
import com.onthegomap.planetiler.util.MemoryEstimator;
import java.io.Closeable;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;

/**
 * Numbered pages of bytes that many threads write once, then read as {@link MemorySegment MemorySegments}.
 * <p>
 * Pages may arrive in any order and have any size. Callers reserve page numbers themselves, so they can refer to a page
 * before it is stored.
 */
interface PageStore extends Closeable, DiskBacked, MemoryEstimator.HasEstimate {

  /** Returns a new store that keeps pages in {@code storage}. */
  static PageStore create(Storage storage, Storage.Params params) {
    return switch (storage) {
      case RAM -> new PageStoreInMemory(null);
      case DIRECT -> new PageStoreInMemory(Arena.ofShared());
      case MMAP -> new PageStoreMmap(params.path(), params.madvise());
    };
  }

  /**
   * Stores a copy of the first {@code length} bytes of {@code page} as page {@code pageNumber}.
   * <p>
   * Thread safe. Each page number may be stored once, and only before {@link #pages()}.
   */
  void put(int pageNumber, byte[] page, int length);

  /**
   * Returns every stored page indexed by page number ({@code null} for numbers that were never stored).
   * <p>
   * Call once after all {@link #put} calls finished; the segments stay valid until {@link #close()}.
   */
  MemorySegment[] pages();

  @Override
  default long diskUsageBytes() {
    return 0;
  }

  @Override
  default long estimateMemoryUsageBytes() {
    return 0;
  }
}
