package com.onthegomap.planetiler.collection;

import com.onthegomap.planetiler.util.DiskBacked;
import com.onthegomap.planetiler.util.FileUtils;
import com.onthegomap.planetiler.util.MemoryEstimator;
import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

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
      case RAM -> new InMemory(null);
      case DIRECT -> new InMemory(Arena.ofShared());
      case MMAP -> new Mmap(params.path());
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

  /** Pages on the JVM heap ({@code arena == null}) or off-heap in {@code arena}. */
  final class InMemory implements PageStore {

    private final Arena arena;
    private final List<MemorySegment> pages = new ArrayList<>();
    private long bytes = 0;

    private InMemory(Arena arena) {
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
      if (arena != null) {
        arena.close();
      }
    }
  }

  /** Pages in a temporary file, memory-mapped once for reading. */
  final class Mmap implements PageStore {
    // Layout: one file with the pages back to back in the order put() stored them, not by page number, so writers
    // never wait for each other. locations lists each page's offset and length by page number, and pages() maps the
    // whole file once and slices it.

    private record Location(long offset, int length) {}

    private final Path path;
    private final FileChannel channel;
    private final List<Location> locations = new ArrayList<>();
    private long fileSize = 0;
    private Arena arena;

    private Mmap(Path path) {
      this.path = path;
      FileUtils.createParentDirectories(path);
      try {
        channel = FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }

    @Override
    public void put(int pageNumber, byte[] page, int length) {
      long offset;
      synchronized (this) {
        offset = fileSize;
        fileSize += length;
        while (locations.size() <= pageNumber) {
          locations.add(null);
        }
        locations.set(pageNumber, new Location(offset, length));
      }
      // Positional writes are thread safe, so threads write their pages in parallel outside the lock.
      try {
        FileUtils.writeFully(channel, offset, page, 0, length);
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }

    @Override
    public synchronized MemorySegment[] pages() {
      try {
        channel.close();
        MemorySegment[] result = new MemorySegment[locations.size()];
        if (fileSize > 0) {
          arena = Arena.ofShared();
          var file = FileUtils.mapReadOnly(path, arena);
          // No madvise: lookups in way order hit pages near each other, so the default readahead beats RANDOM
          for (int i = 0; i < result.length; i++) {
            var location = locations.get(i);
            if (location != null) {
              result[i] = file.asSlice(location.offset, location.length);
            }
          }
        }
        return result;
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }

    @Override
    public long diskUsageBytes() {
      return FileUtils.size(path);
    }

    @Override
    public synchronized void close() throws IOException {
      channel.close();
      if (arena != null) {
        arena.close();
        arena = null;
      }
      FileUtils.delete(path);
    }
  }
}
