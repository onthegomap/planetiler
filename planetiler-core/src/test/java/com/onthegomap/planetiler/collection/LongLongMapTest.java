package com.onthegomap.planetiler.collection;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.onthegomap.planetiler.reader.osm.OsmReader;
import com.onthegomap.planetiler.util.Format;
import com.onthegomap.planetiler.util.ResourceUsage;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

public abstract class LongLongMapTest {

  protected LongLongMap map;
  private LongLongMap.Writer writer;
  private LongLongMap.Reader reader;

  protected abstract LongLongMap create(Path path);

  @BeforeEach
  public void setup(@TempDir Path path) {
    this.map = create(path);
  }

  @AfterEach
  public void close() throws IOException {
    closeWriter();
    map.close();
  }

  protected void put(long key, long value) {
    if (writer == null) {
      writer = map.newWriter();
    }
    writer.put(key, value);
  }

  private void closeWriter() {
    if (writer != null) {
      writer.close();
      writer = null;
    }
  }

  /** Returns the value from a reader shared by all calls, after checking that {@link LongLongMap#get} agrees. */
  protected long get(long key) {
    closeWriter();
    if (reader == null) {
      reader = map.newReader();
    }
    long result = reader.get(key);
    assertEquals(map.get(key), result, "reader and get differ for key " + key);
    return result;
  }

  protected static long valueFor(long key) {
    // spreads values over the whole long range, never 0 (missing in the array map) or MISSING_VALUE
    return (key + 1) * 0x9E3779B97F4A7C15L;
  }

  @Test
  public void missingValue() {
    assertEquals(Long.MIN_VALUE, get(0));
  }

  @Test
  public void insertLookup() {
    put(1, 1);
    assertEquals(Long.MIN_VALUE, get(0));
    assertEquals(1, get(1));
    assertEquals(Long.MIN_VALUE, get(2));
  }

  @Test
  public void insertLookupHighValue() {
    put(1_000_000, 1);
    assertEquals(Long.MIN_VALUE, get(999_999));
    assertEquals(1, get(1_000_000));
    assertEquals(Long.MIN_VALUE, get(1_000_001));
  }

  @Test
  public void insertWithGaps() {
    put(1, 2);
    put(50, 3);
    put(500, 4);
    put(505, 5);
    assertEquals(Long.MIN_VALUE, get(0));
    assertEquals(2, get(1));
    assertEquals(Long.MIN_VALUE, get(2));
    assertEquals(Long.MIN_VALUE, get(49));
    assertEquals(3, get(50));
    assertEquals(Long.MIN_VALUE, get(51));
    assertEquals(Long.MIN_VALUE, get(300));
    assertEquals(Long.MIN_VALUE, get(499));
    assertEquals(4, get(500));
    assertEquals(Long.MIN_VALUE, get(501));
    assertEquals(5, get(505));
    assertEquals(Long.MIN_VALUE, get(506));
    assertEquals(Long.MIN_VALUE, get(1_000));
  }

  @Test
  public void insertMultiLookup() {
    put(1, 3);
    put(2, 4);
    put(1_000_000, Long.MAX_VALUE);
    assertEquals(Long.MIN_VALUE, get(0));
    assertEquals(Long.MIN_VALUE, get(3));
    assertArrayEquals(new long[]{3, 4, Long.MAX_VALUE, Long.MIN_VALUE},
      map.multiGet(new long[]{1, 2, 1_000_000, 3}));
  }

  @Test
  public void bigMultiInsert() {
    long[] key = new long[50000];
    long[] expected = new long[50000];
    for (int i = 0; i < 50000; i++) {
      put(i * 4, i + 1);
      key[i] = i * 4;
      expected[i] = i + 1;
    }
    closeWriter();

    long[] result = map.multiGet(key);

    assertArrayEquals(expected, result);
  }

  @Test
  public void insertClustersAcrossIndexPages() {
    // keys on both sides of 64 and 256-ID block and 131,072-ID page boundaries, with gaps of empty pages in between
    long[] keys = {1, 63, 64, 255, 256, 131_071, 131_072, 131_073, 1_000_000, 1_000_200};
    for (int i = 0; i < keys.length; i++) {
      put(keys[i], i + 1);
    }
    for (int i = 0; i < keys.length; i++) {
      assertEquals(i + 1, get(keys[i]), "key " + keys[i]);
    }
    for (long missing : new long[]{0, 2, 62, 65, 254, 257, 1_000, 131_070, 131_074, 500_000, 999_999, 1_000_001,
      1_000_199, 1_000_201, 2_000_000}) {
      assertEquals(Long.MIN_VALUE, get(missing), "key " + missing);
    }
  }

  @Test
  public void valuesAcrossTheLongRange() {
    for (long key = 0; key < 10_000; key++) {
      put(key, valueFor(key));
    }
    for (long key = 0; key < 10_000; key++) {
      assertEquals(valueFor(key), get(key), "key " + key);
    }
    assertEquals(Long.MIN_VALUE, get(10_000));
  }

  @Test
  @Timeout(10)
  void testWaitForBothWritersToClose() {
    var writer1 = map.newWriter();
    var writer2 = map.newWriter();
    writer1.put(0, 1);
    writer1.close();
    writer2.put(1, 2);
    writer2.close();
    assertEquals(1, get(0));
    assertEquals(2, get(1));
  }

  @Test
  @Timeout(10)
  void testAdjacentBlocksFromParallelThreads() throws InterruptedException {
    int limit = 1000;
    runInParallel(
      w -> {
        for (int i = 1; i < limit; i++) {
          w.put(i, i);
        }
      },
      w -> {
        for (int i = 1; i < limit * 2; i++) {
          w.put(i + limit, i * 2L);
        }
      });
    assertEquals(Long.MIN_VALUE, get(0));
    for (int i = 1; i < limit; i++) {
      assertEquals(i, get(i), "item:" + i);
      assertEquals(i * 2, get(i + limit), "item:" + i * 2);
    }
  }

  @Test
  @Timeout(10)
  void testFinishedBlocksFromParallelThreads() throws InterruptedException {
    // like OsmReader pass 1: writers take turns writing ranges of keys, and call finishBlock() after each
    int threads = 4;
    int rangeSize = 100;
    int ranges = 200;
    List<WriterTask> tasks = new ArrayList<>();
    for (int t = 0; t < threads; t++) {
      int thread = t;
      tasks.add(w -> {
        for (int range = thread; range < ranges; range += threads) {
          for (long key = (long) range * rangeSize; key < (range + 1L) * rangeSize; key += 1 + range % 3) {
            w.put(key, valueFor(key));
          }
          w.finishBlock();
        }
      });
    }
    runInParallel(tasks.toArray(WriterTask[]::new));
    for (int range = 0; range < ranges; range++) {
      for (long key = (long) range * rangeSize; key < (range + 1L) * rangeSize; key++) {
        long expected = (key - (long) range * rangeSize) % (1 + range % 3) == 0 ? valueFor(key) : Long.MIN_VALUE;
        assertEquals(expected, get(key), "key " + key);
      }
    }
  }

  @FunctionalInterface
  protected interface WriterTask {
    void write(LongLongMap.Writer writer);
  }

  protected void runInParallel(WriterTask... tasks) throws InterruptedException {
    var ready = new CyclicBarrier(tasks.length);
    List<Thread> threads = new ArrayList<>();
    AtomicReference<Throwable> failure = new AtomicReference<>();
    for (var task : tasks) {
      threads.add(Thread.ofPlatform().start(() -> {
        try (var w = map.newWriter()) {
          ready.await();
          task.write(w);
        } catch (Exception | AssertionError e) {
          failure.compareAndSet(null, e);
        }
      }));
    }
    for (var thread : threads) {
      thread.join();
    }
    if (failure.get() != null) {
      throw new AssertionError("writer failed", failure.get());
    }
  }

  /** Tests for maps that accept writers whose keys interleave. */
  public abstract static class InterleavingWritersTest extends LongLongMapTest {

    @Test
    @Timeout(10)
    void testInterleavedWritesFromParallelThreads() throws InterruptedException {
      int limit = 1000;
      runInParallel(
        w -> {
          for (int i = 1; i < limit; i++) {
            w.put(i * 2, i * 2);
          }
        },
        w -> {
          for (int i = 1; i < limit; i++) {
            w.put(i * 10 + 1, i * 3);
          }
        });
      assertEquals(Long.MIN_VALUE, get(0));
      for (int i = 1; i < limit; i++) {
        assertEquals(i * 2, get(i * 2), "item:" + i * 2);
        assertEquals(i * 3, get(i * 10 + 1), "item:" + (i * 10 + 1));
      }
    }
  }

  public static class ArrayMmapLargeTest extends InterleavingWritersTest {

    @Override
    protected LongLongMap create(Path path) {
      return new ArrayLongLongMapMmap(path.resolve("node.db"), 20, 2, true);
    }
  }

  public static class ArrayMmapSmallTest extends InterleavingWritersTest {

    @Override
    protected LongLongMap create(Path path) {
      return new ArrayLongLongMapMmap(path.resolve("node.db"), 4, 2, true);
    }
  }

  public static class ArrayDirectSmallTest extends InterleavingWritersTest {

    @Override
    protected LongLongMap create(Path path) {
      return new ArrayLongLongMapRam(true, 4);
    }
  }

  public static class ArrayDirectLargeTest extends InterleavingWritersTest {

    @Override
    protected LongLongMap create(Path path) {
      return new ArrayLongLongMapRam(true, 10);
    }
  }

  public static class ArrayRamLargeTest extends InterleavingWritersTest {

    @Override
    protected LongLongMap create(Path path) {
      return new ArrayLongLongMapRam(false, 10);
    }
  }

  public static class ArrayRamSmallTest extends InterleavingWritersTest {

    @Override
    protected LongLongMap create(Path path) {
      return new ArrayLongLongMapRam(false, 4);
    }
  }

  static class AllTest {

    @Test
    void testAllImplementations(@TempDir Path path) {
      for (Storage storage : Storage.values()) {
        for (LongLongMap.Type type : LongLongMap.Type.values()) {
          var variant = storage + "-" + type;
          var params = new Storage.Params(path.resolve(variant), true);
          var estimatedSize = OsmReader.estimateNodeLocationUsage(type, storage, 70_000_000_000L, params.path());
          var usage = storage == Storage.MMAP ? estimatedSize.diskUsage() :
            estimatedSize.get(
              storage == Storage.DIRECT ? ResourceUsage.DIRECT_MEMORY : ResourceUsage.HEAP
            );
          var sizeDescription = variant + " " + Format.defaultInstance().storage(usage);
          // sanity check that the estimate for a 70GB input file (~8 billion nodes, ids up to ~10 billion) is close to
          // ~4-5 bytes per node for compact and 8 bytes per id for array
          switch (type) {
            case NOOP -> assertEquals(0, usage, sizeDescription);
            case COMPACT -> assertTrue(usage > 30_000_000_000L && usage < 60_000_000_000L, sizeDescription);
            case ARRAY -> assertTrue(usage > 60_000_000_000L && usage < 120_000_000_000L, sizeDescription);
          }
          try (LongLongMap map = LongLongMap.from(type, storage, params)) {
            try (var writer = map.newWriter()) {
              writer.put(2, 3);
              writer.put(4, 5);
            }
            if (type != LongLongMap.Type.NOOP) {
              assertEquals(3, map.get(2), variant);
              assertEquals(5, map.get(4), variant);
            }
          } catch (IOException e) {
            throw new AssertionError(e);
          }
        }
      }
    }
  }
}
