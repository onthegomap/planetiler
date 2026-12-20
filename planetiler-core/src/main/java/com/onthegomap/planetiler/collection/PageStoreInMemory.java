package com.onthegomap.planetiler.collection;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/** Pages on the JVM heap ({@code arena == null}) or off-heap in {@code arena}. */
final class PageStoreInMemory implements PageStore {

  private final Arena arena;
  private final List<MemorySegment> pages = new ArrayList<>();
  private long bytes = 0;

  PageStoreInMemory(Arena arena) {
    this.arena = arena;
  }

  @Override
  public void put(int pageNumber, byte[] page, int length) {
    MemorySegment copy;
    if (arena == null) {
      copy = MemorySegment.ofArray(Arrays.copyOf(page, length));
    } else {
      copy = arena.allocate(length).copyFrom(MemorySegment.ofArray(page).asSlice(0, length));
    }
    synchronized (this) {
      while (pages.size() <= pageNumber) {
        pages.add(null);
      }
      pages.set(pageNumber, copy);
      bytes += length;
    }
  }

  @Override
  public synchronized MemorySegment[] pages() {
    return pages.toArray(MemorySegment[]::new);
  }

  @Override
  public synchronized long estimateMemoryUsageBytes() {
    return bytes;
  }

  @Override
  public synchronized void close() {
    pages.clear();
    bytes = 0;
    // prevent from failing if closed multiple times
    if (arena != null && arena.scope().isAlive()) {
      arena.close();
    }
  }
}
