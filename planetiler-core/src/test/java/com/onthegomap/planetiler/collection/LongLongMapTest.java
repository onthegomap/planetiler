package com.onthegomap.planetiler.collection;

import static org.junit.jupiter.api.Assertions.*;

import com.carrotsearch.hppc.LongArrayList;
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
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

public abstract class LongLongMapTest {

  protected LongLongMap map;
  private LongLongMap.Writer putWriter;
  private LongLongMap.BlockWriter putBlock;
  private LongLongMap.Reader reader;

  protected abstract LongLongMap create(Path path);

  @BeforeEach
  public void setup(@TempDir Path path) {
    this.map = create(path);
  }

  @AfterEach
  public void close() throws IOException {
    closeWriter();
    if (map != null) {
      map.close();
    }
  }

  protected void put(long key, long value) {
    if (putWriter == null) {
      putWriter = map.newWriter();
      putBlock = putWriter.newBlock();
    }
    putBlock.put(key, value);
  }

  private void closeWriter() {
    if (putWriter != null) {
      // without closing the block first, like pass 1 when a worker's nodes end in the middle of a PBF block
      putWriter.close();
      putWriter = null;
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
    long missing = Long.MIN_VALUE;
    long[][] keysAndValues = {
      {0, missing}, {1, 2}, {2, missing}, {49, missing}, {50, 3}, {51, missing}, {300, missing}, {499, missing},
      {500, 4}, {501, missing}, {505, 5}, {506, missing}, {1_000, missing}
    };
    for (long[] keyAndValue : keysAndValues) {
      assertEquals(keyAndValue[1], get(keyAndValue[0]), "key " + keyAndValue[0]);
    }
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
    writer1.newBlock().put(0, 1);
    writer1.close();
    writer2.newBlock().put(1, 2);
    writer2.close();
    assertEquals(1, get(0));
    assertEquals(2, get(1));
  }

  @Test
  void testNextBlockMayHaveLowerKeys() {
    try (var writer = map.newWriter()) {
      for (long key : new long[]{100, 50, 1_000_000, 10}) {
        try (var block = writer.newBlock()) {
          block.put(key, valueFor(key));
          block.put(key + 1, valueFor(key + 1));
        }
      }
    }
    for (long key : new long[]{10, 11, 50, 51, 100, 101, 1_000_000, 1_000_001}) {
      assertEquals(valueFor(key), get(key), "key " + key);
    }
    assertEquals(Long.MIN_VALUE, get(12));
  }

  @Test
  void testWillNeedDoesNotChangeValues() {
    try (var writer = map.newWriter()) {
      for (long blockStart = 0; blockStart < 500_000; blockStart += 100_000) {
        try (var block = writer.newBlock()) {
          for (long key = blockStart; key < blockStart + 1_000; key += 3) {
            block.put(key, valueFor(key));
          }
        }
      }
    }
    var mapReader = map.newReader();
    var keys = new LongArrayList();
    // 1 << 28 is past the end of the array mmap file, which grows in 1 GB steps
    for (long key : new long[]{400_999, 3, 3, 100_000, 5_000_000, 0, 200_502, 1, 1L << 28}) {
      keys.add(key);
    }
    mapReader.willNeed(keys);
    mapReader.willNeed(keys);
    for (long key : new long[]{0, 3, 100_000, 400_999}) {
      assertEquals(valueFor(key), mapReader.get(key), "key " + key);
    }
    for (long key : new long[]{1, 200_502, 5_000_000, 1L << 28}) {
      assertEquals(Long.MIN_VALUE, mapReader.get(key), "key " + key);
    }
  }

  @Test
  void testWritersTakeTurnsWritingBlocks() {
    // A writer's next block may start right after another writer's block, inside the range it just wrote.
    try (var writer1 = map.newWriter(); var writer2 = map.newWriter()) {
      for (long blockStart = 0; blockStart < 100; blockStart += 10) {
        try (var block = (blockStart % 20 == 0 ? writer1 : writer2).newBlock()) {
          for (long key = blockStart; key < blockStart + 10; key++) {
            block.put(key, valueFor(key));
          }
        }
      }
    }
    for (long key = 0; key < 100; key++) {
      assertEquals(valueFor(key), get(key), "key " + key);
    }
  }

  @Test
  void testNewBlockClosesOpenBlock() {
    try (var writer = map.newWriter()) {
      var first = writer.newBlock();
      first.put(1, valueFor(1));
      first.put(2, valueFor(2));
      var second = writer.newBlock();
      second.put(100, valueFor(100));
      second.close();
      first.close();
    }
    for (long key : new long[]{1, 2, 100}) {
      assertEquals(valueFor(key), get(key), "key " + key);
    }
    assertEquals(Long.MIN_VALUE, get(3));
  }

  /** Tests for the array maps with writers on parallel threads. */
  public abstract static class ParallelWritersTest extends LongLongMapTest {

    @Test
    @Timeout(10)
    void testAlternatingBlocksFromParallelThreads() throws InterruptedException {
      int blocks = 100;
      int keysPerBlock = 10;
      runInParallel(
        () -> writeEveryOtherBlock(0, blocks, keysPerBlock),
        () -> writeEveryOtherBlock(1, blocks, keysPerBlock));
      for (long key = 0; key < blocks * keysPerBlock; key++) {
        assertEquals(valueFor(key), get(key), "key " + key);
      }
      assertEquals(Long.MIN_VALUE, get(blocks * keysPerBlock));
    }

    private void writeEveryOtherBlock(int firstBlock, int blocks, int keysPerBlock) {
      try (var writer = map.newWriter()) {
        for (int block = firstBlock; block < blocks; block += 2) {
          try (var nodeBlock = writer.newBlock()) {
            for (long key = (long) block * keysPerBlock; key < (block + 1L) * keysPerBlock; key++) {
              nodeBlock.put(key, valueFor(key));
            }
          }
        }
      }
    }

    @Test
    @Timeout(10)
    void testAdjacentBlocksFromParallelThreads() throws InterruptedException {
      int limit = 1000;
      runInParallel(
        () -> writeKeys(1, limit, 0, 1),
        () -> writeKeys(1, limit * 2, limit, 2));
      assertEquals(Long.MIN_VALUE, get(0));
      for (int i = 1; i < limit; i++) {
        assertEquals(i, get(i), "item:" + i);
        assertEquals(i * 2, get(i + limit), "item:" + i * 2);
      }
    }

    private void writeKeys(int first, int limit, int keyOffset, long valueFactor) {
      try (var w = map.newWriter(); var block = w.newBlock()) {
        for (int i = first; i < limit; i++) {
          block.put(i + keyOffset, i * valueFactor);
        }
      }
    }

    protected void runInParallel(Runnable... tasks) throws InterruptedException {
      var ready = new CyclicBarrier(tasks.length);
      List<Thread> threads = new ArrayList<>();
      AtomicReference<Throwable> failure = new AtomicReference<>();
      for (var task : tasks) {
        threads.add(Thread.ofPlatform().start(() -> {
          try {
            ready.await();
            task.run();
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
  }

  /** Tests for the in-memory array maps, which also accept keys from several writers interleaved in any order. */
  public abstract static class InterleavingWritersTest extends ParallelWritersTest {

    @Test
    @Timeout(10)
    void testInterleavedWritesFromParallelThreads() throws InterruptedException {
      int limit = 1000;
      runInParallel(
        () -> {
          try (var w = map.newWriter(); var block = w.newBlock()) {
            for (int i = 1; i < limit; i++) {
              block.put(i * 2, i * 2);
            }
          }
        },
        () -> {
          try (var w = map.newWriter(); var block = w.newBlock()) {
            for (int i = 1; i < limit; i++) {
              block.put(i * 10 + 1, i * 3);
            }
          }
        });
      assertEquals(Long.MIN_VALUE, get(0));
      for (int i = 1; i < limit; i++) {
        assertEquals(i * 2, get(i * 2), "item:" + i * 2);
        assertEquals(i * 3, get(i * 10 + 1), "item:" + (i * 10 + 1));
      }
    }
  }

  public static class ArrayMmapLargeTest extends ParallelWritersTest {

    @Override
    protected LongLongMap create(Path path) {
      return new ArrayLongLongMapMmap(path.resolve("node.db"), 1 << 17, true);
    }
  }

  public static class ArrayMmapSmallTest extends ParallelWritersTest {

    @Override
    protected LongLongMap create(Path path) {
      return new ArrayLongLongMapMmap(path.resolve("node.db"), 2, true);
    }
  }

  /** Tests for the in-memory array maps, which accept any keys below their limit in any order. */
  public abstract static class ArrayInMemoryTest extends InterleavingWritersTest {
    protected static final long MAX_KEY = 1L << 22;

    protected long maxKey() {
      return MAX_KEY;
    }

    @Test
    void rejectsKeysOutsideTheRange() {
      var w = map.newWriter();
      var block = w.newBlock();
      long tooLarge = maxKey();
      assertThrows(IllegalArgumentException.class, () -> block.put(tooLarge, 1));
      assertThrows(IllegalArgumentException.class, () -> block.put(-1, 1));
      w.close();
      assertEquals(Long.MIN_VALUE, get(maxKey()));
      assertEquals(Long.MIN_VALUE, get(-1));
    }

    @Test
    void writesKeysInAnyOrder() {
      put(maxKey() - 1, 1);
      put(5, 2);
      put(3_000_000, 3);
      put(4, 4);
      assertEquals(1, get(maxKey() - 1));
      assertEquals(2, get(5));
      assertEquals(3, get(3_000_000));
      assertEquals(4, get(4));
      assertEquals(Long.MIN_VALUE, get(6));
    }

    @Test
    @Timeout(10)
    void manyWritersShareSegments() throws InterruptedException {
      int writers = 8;
      int keys = 100_000;
      var ready = new CyclicBarrier(writers);
      AtomicReference<Throwable> failure = new AtomicReference<>();
      List<Thread> threads = new ArrayList<>();
      for (int t = 0; t < writers; t++) {
        int offset = t;
        threads.add(Thread.ofPlatform().start(() -> {
          try (var w = map.newWriter(); var block = w.newBlock()) {
            ready.await();
            for (int i = offset; i < keys; i += writers) {
              block.put(i, valueFor(i));
            }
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
      for (int i = 0; i < keys; i++) {
        assertEquals(valueFor(i), get(i), "key " + i);
      }
    }
  }

  /** {@link Storage#DIRECT} is off the heap on Linux, and falls back to the heap map elsewhere. */
  public static class ArrayDirectTest extends ArrayInMemoryTest {

    @Override
    protected LongLongMap create(Path path) {
      return LongLongMap.from(LongLongMap.Type.ARRAY, Storage.DIRECT, new Storage.Params(path, false));
    }

    @Override
    protected long maxKey() {
      return ArrayLongLongMapRam.DEFAULT_MAX_KEY;
    }

    @Test
    @EnabledOnOs(OS.LINUX)
    void offHeapOnLinuxOtherwiseOnHeap() {
      assertInstanceOf(ArrayLongLongMapOffHeap.class, map);
    }
  }

  public static class ArrayRamLargeTest extends ArrayInMemoryTest {

    @Override
    protected LongLongMap create(Path path) {
      return new ArrayLongLongMapRam(14, MAX_KEY);
    }
  }

  public static class ArrayRamSmallTest extends ArrayInMemoryTest {

    @Override
    protected LongLongMap create(Path path) {
      return new ArrayLongLongMapRam(2, MAX_KEY);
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
            estimatedSize.get(ResourceUsage.HEAP) + estimatedSize.get(ResourceUsage.OFF_HEAP_MEMORY);
          var sizeDescription = variant + " " + Format.defaultInstance().storage(usage);
          // sanity check that the estimate for a 70GB input file (~8 billion nodes, ids up to ~10 billion) is close to
          // ~4-5 bytes per node for compact and 8 bytes per id for array
          switch (type) {
            case NOOP -> assertEquals(0, usage, sizeDescription);
            case COMPACT -> assertTrue(usage > 30_000_000_000L && usage < 60_000_000_000L, sizeDescription);
            case ARRAY -> assertTrue(usage > 60_000_000_000L && usage < 120_000_000_000L, sizeDescription);
          }
          try (LongLongMap map = LongLongMap.from(type, storage, params)) {
            try (var writer = map.newWriter(); var block = writer.newBlock()) {
              block.put(2, 3);
              block.put(4, 5);
            }
            if (type != LongLongMap.Type.NOOP) {
              assertEquals(3, map.get(2), variant);
              assertEquals(5, map.get(4), variant);
            }
            // OsmReader and Planetiler both close the node map
            map.close();
          } catch (IOException e) {
            throw new AssertionError(e);
          }
        }
      }
    }

    @Test
    void inMemoryArrayEstimateGrowsWithInputSize(@TempDir Path path) {
      long massachusettsPbfBytes = 312_000_000L;
      for (Storage storage : List.of(Storage.RAM, Storage.DIRECT)) {
        var estimate =
          OsmReader.estimateNodeLocationUsage(LongLongMap.Type.ARRAY, storage, massachusettsPbfBytes, path);
        boolean offHeap = storage == Storage.DIRECT && OS.LINUX.isCurrentOs();
        var usage = estimate.get(offHeap ? ResourceUsage.OFF_HEAP_MEMORY : ResourceUsage.HEAP);
        // Massachusetts' 38M nodes touch 70 GB of 1 MB heap segments and 87 GB of 2 MB huge pages
        assertTrue(usage > 50_000_000_000L && usage < 100_000_000_000L, storage + " " + usage);
      }
      var mmap = OsmReader.estimateNodeLocationUsage(LongLongMap.Type.ARRAY, Storage.MMAP, massachusettsPbfBytes, path);
      assertEquals(8 * 14_000_000_000L, mmap.diskUsage());
    }
  }
}
