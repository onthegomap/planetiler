package com.onthegomap.planetiler.collection;

import com.carrotsearch.hppc.LongArrayList;
import com.onthegomap.planetiler.util.AnonymousMemory;
import com.onthegomap.planetiler.util.DiskBacked;
import com.onthegomap.planetiler.util.MemoryEstimator;
import java.io.Closeable;
import java.nio.file.Path;
import org.slf4j.LoggerFactory;

/**
 * A map that stores a single {@code long} value for each OSM node.
 * <p>
 * Many threads write at once, each through its own {@link #newWriter()}, one {@link Writer#newBlock() block} of keys at
 * a time, then once every writer is closed many threads read at once, each through its own {@link #newReader()}. Each
 * block's keys are ascending and must not interleave with any other block's keys, so with sorted input such as OSM
 * {@code .pbf} files use one block per block of input.
 * <p>
 * See {@link Type} for the available map implementations and {@link Storage} for the available storage implementations.
 */
public interface LongLongMap extends Closeable, MemoryEstimator.HasEstimate, DiskBacked {
  /*
   * Idea graveyard (all too slow):
   * - rocksdb
   * - mapdb sorted table
   * - sqlite table with key and value columns
   */

  long MISSING_VALUE = Long.MIN_VALUE;

  /**
   * Returns a new longlong map from config strings.
   *
   * @param name    name of the {@link Type} implementation to use
   * @param storage name of the {@link Storage} implementation to use
   * @param path    where to store data (if mmap)
   * @param madvise whether to use linux madvise random to improve read performance (mmap storage only)
   * @return A longlong map instance
   * @throws IllegalArgumentException if {@code name} or {@code storage} is not valid
   */
  static LongLongMap from(String name, String storage, Path path, boolean madvise) {
    return from(Type.from(name), Storage.from(storage), new Storage.Params(path, madvise));
  }

  /**
   * Returns a new longlong map.
   *
   * @param type    The {@link Type} implementation to use
   * @param storage The {@link Storage} implementation to use
   * @param params  Parameters to pass to storage layer
   * @return A longlong map instance
   */
  static LongLongMap from(Type type, Storage storage, Storage.Params params) {
    return switch (type) {
      case NOOP -> noop();
      case COMPACT -> new CompactLongLongMap(PageStore.create(storage, params));
      case ARRAY -> switch (storage) {
        case MMAP -> new ArrayLongLongMapMmap(params.path(), params.madvise());
        case RAM -> new ArrayLongLongMapRam();
        case DIRECT -> arrayOffHeapOrRamIfUnsupported();
      };
    };
  }

  private static LongLongMap arrayOffHeapOrRamIfUnsupported() {
    var logger = LoggerFactory.getLogger(LongLongMap.class);
    if (AnonymousMemory.isAvailable()) {
      try {
        return new ArrayLongLongMapOffHeap();
      } catch (IllegalStateException e) {
        // ie. strict overcommit (vm.overcommit_memory=2), which ignores MAP_NORESERVE.
        logger.warn("Failed to reserve memory for --nodemap-storage=direct ({}); storing the array node map on the " +
          "JVM heap instead (--nodemap-storage=ram)", e.getMessage());
        return new ArrayLongLongMapRam();
      }
    }
    logger.warn(
      "--nodemap-storage=direct for the array node map needs Linux and native access; storing it on the JVM heap " +
        "instead (--nodemap-storage=ram)");
    return new ArrayLongLongMapRam();
  }

  /** Returns a new long map using {@link Type#COMPACT} and {@link Storage#RAM}. */
  static LongLongMap newInMemory() {
    return from(Type.COMPACT, Storage.RAM, new Storage.Params(Path.of("."), false));
  }

  /**
   * Returns a new long map using {@link Type#COMPACT} and {@link Storage#RAM}.
   *
   * @deprecated use {@link #newInMemory()}, the sorted table map was replaced by {@link Type#COMPACT}
   */
  @Deprecated(forRemoval = true)
  static LongLongMap newInMemorySortedTable() {
    return newInMemory();
  }

  /** Returns a longlong map that stores no data and throws on read */
  static LongLongMap noop() {
    return new LongLongMap() {
      @Override
      public Writer newWriter() {
        return () -> (key, value) -> {
        };
      }

      @Override
      public long get(long key) {
        throw new UnsupportedOperationException("get");
      }

      @Override
      public long diskUsageBytes() {
        return 0;
      }

      @Override
      public void close() {}
    };
  }

  /**
   * Returns a {@link Writer} that a single thread can use to write blocks of keys. Writers may hold buffers, so create
   * one per thread, not one per block.
   */
  Writer newWriter();

  /**
   * Returns the value for {@code key}. Safe to be called by multiple threads after all values have been written. After
   * the first read, all writes will fail.
   * <p>
   * For many reads from one thread, {@link #newReader()} may be much faster.
   */
  long get(long key);

  /**
   * Returns a {@link Reader} that a single thread can use to read from this map after all values have been written.
   * <p>
   * Readers may keep state between reads (e.g. a cache of decoded values), so lookups of nearby keys in a row are
   * fastest. After the first reader is created, all writes will fail.
   */
  default Reader newReader() {
    return this::get;
  }

  @Override
  default long diskUsageBytes() {
    return 0;
  }

  @Override
  default long estimateMemoryUsageBytes() {
    return 0;
  }

  /**
   * Returns {@code true} if {@link Reader#willNeed} hints make this map read keys in the background, so callers can
   * skip collecting keys for maps that ignore them.
   */
  default boolean prefetches() {
    return false;
  }

  default long[] multiGet(long[] key) {
    long[] result = new long[key.length];
    for (int i = 0; i < key.length; i++) {
      result[i] = get(key[i]);
    }
    return result;
  }

  /** Which long map implementation to use. */
  enum Type {
    /** Ignore writes and throw an exception on reads. */
    NOOP("noop"),

    /**
     * Stores values compressed in blocks of 64 consecutive keys, using ~4-5 bytes per node location on OSM data however
     * large the node ids get, with parallel writes.
     * <p>
     * The best choice for any input size up to the planet, unless the machine has enough RAM for {@link #ARRAY}.
     * <p>
     * NOTE: Requires input sorted by key, so that each writer's keys don't interleave with other writers' keys.
     */
    COMPACT("compact"),

    /**
     * Stores values in indexed by key, without compressing unused ranges from the key space so that writes can be done
     * from multiple threads in parallel.
     * <p>
     * Uses {@code maxNodeId * 8} bytes. Fastest when that fits in RAM: {@link Storage#RAM} keeps it on the JVM heap,
     * {@link Storage#DIRECT} on Linux in memory mapped straight from the kernel outside the heap (with transparent huge
     * pages), which needs no {@code -XX:MaxDirectMemorySize} but does need that much RAM beyond {@code -Xmx}. On other
     * systems, or if the kernel refuses to reserve it, {@link Storage#DIRECT} falls back to {@link Storage#RAM}.
     */
    ARRAY("array");

    private final String id;

    Type(String id) {
      this.id = id;
    }

    /**
     * Returns the type associated with {@code id} or throws {@link IllegalArgumentException} if no match is found.
     * <p>
     * The removed {@code sparsearray} and {@code sortedtable} types return {@link #COMPACT}, with a warning.
     */
    public static Type from(String id) {
      String trimmed = id.trim();
      for (Type value : values()) {
        if (value.id.equalsIgnoreCase(trimmed)) {
          return value;
        }
      }
      if (trimmed.equalsIgnoreCase("sparsearray") || trimmed.equalsIgnoreCase("sortedtable")) {
        LoggerFactory.getLogger(LongLongMap.class)
          .warn("--nodemap-type={} was removed, using --nodemap-type={} instead", trimmed, COMPACT.id);
        return COMPACT;
      }
      throw new IllegalArgumentException("Unexpected long long map type: " + id);
    }

    public String id() {
      return id;
    }
  }

  /**
   * A handle for a single thread to insert into this map, one {@link BlockWriter} at a time.
   * <p>
   * A writer holds what its thread reuses across blocks (e.g. buffers), so create one per thread, not one per block.
   */
  @FunctionalInterface
  interface Writer extends AutoCloseable {

    /**
     * Starts the next block of keys (e.g. one block of a sorted input file), closing the previous one if it is still
     * open. Not thread safe!
     */
    BlockWriter newBlock();

    /** Finishes this writer's keys, including an open block. Every writer must be closed before the first read. */
    @Override
    default void close() {}
  }

  /**
   * Ascending keys that don't interleave with any other block's keys, from this writer or another one. The next block
   * may hold lower keys than this one.
   */
  @FunctionalInterface
  interface BlockWriter extends AutoCloseable {

    /**
     * Writes the value for a key, higher than the previous key in this block. Not thread safe! No writes can be
     * performed after the first read.
     *
     * @throws IllegalStateException if this block's writer was closed (some maps only)
     */
    void put(long key, long value);

    /** Ends this block. Does nothing if it was already closed, by its writer or by the writer's next block. */
    @Override
    default void close() {}
  }

  /** A handle for a single thread to read from this map. */
  @FunctionalInterface
  interface Reader {

    /** Returns the value for {@code key}, or {@link #MISSING_VALUE} if there is none. Not thread safe! */
    long get(long key);

    /**
     * Hints that {@link #get} will soon be called for {@code keys}, so a map on disk can start reading them in the
     * background. Only a hint: it never changes what {@link #get} returns. May reorder {@code keys}. Not thread safe!
     */
    default void willNeed(LongArrayList keys) {}
  }
}
