package com.onthegomap.planetiler.collection;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

abstract class CompactLongLongMapTest extends LongLongMapTest {

  protected abstract Storage storage();

  @Override
  protected LongLongMap create(Path path) {
    return LongLongMap.from(LongLongMap.Type.COMPACT, storage(), new Storage.Params(path.resolve("nodes"), true));
  }

  @Test
  void blocksOfEveryDensity() {
    // every key (full blocks), every 3rd (present mask), every 20th (position list), then gaps too far apart for one
    // range
    TreeSet<Long> keys = new TreeSet<>();
    for (long key = 0; key < 10_000; key++) {
      keys.add(key);
    }
    for (long key = 10_000; key < 20_000; key += 3) {
      keys.add(key);
    }
    for (long key = 20_000; key < 30_000; key += 20) {
      keys.add(key);
    }
    for (long key = 30_000; key < 500_000_000; key += 5_000_001) {
      keys.add(key);
    }
    for (long key : keys) {
      put(key, valueFor(key));
    }
    for (long key : keys) {
      assertEquals(valueFor(key), get(key), "key " + key);
      long next = key + 1;
      assertEquals(keys.contains(next) ? valueFor(next) : Long.MIN_VALUE, get(next), "key " + next);
    }
  }

  @Test
  void valuesThatNeedEveryBitWidth() {
    // deltas of every size in both halves of the value, including ones that wrap around
    long[] values = new long[64 * 66];
    for (int i = 0; i < values.length; i++) {
      int width = i % 66;
      long delta = width >= 64 ? Long.MIN_VALUE : (1L << width) - 1;
      values[i] = (i == 0 ? 0 : values[i - 1]) + (i % 2 == 0 ? delta : -delta) + (long) i * i;
    }
    for (int i = 0; i < values.length; i++) {
      put(i, values[i]);
    }
    for (int i = 0; i < values.length; i++) {
      assertEquals(values[i], get(i), "key " + i);
    }
  }

  @Test
  void manyPages() {
    // incompressible values take ~8 bytes per key, so 100k keys span several pages
    for (long key = 0; key < 100_000; key++) {
      put(key, scrambled(key));
    }
    for (long key = 99_999; key >= 0; key--) {
      assertEquals(scrambled(key), get(key), "key " + key);
    }
    assertTrue(map.diskUsageBytes() + map.estimateMemoryUsageBytes() > 800_000);
  }

  @Test
  @Timeout(10)
  void blocksSplitBetweenWriters() throws InterruptedException {
    // three writers take turns writing 10-key ranges, so most 64-key blocks are split between two or three of them
    runInParallel(
      w -> writeRanges(w, 0),
      w -> writeRanges(w, 1),
      w -> writeRanges(w, 2)
    );
    for (long key = 0; key < 3_000; key++) {
      assertEquals(expectedInRanges(key), get(key), "key " + key);
    }
    // jump back and forth between keys in the same block from different writers
    for (long key = 0; key < 3_000; key += 7) {
      assertEquals(expectedInRanges(key + 13), get(key + 13), "key " + (key + 13));
      assertEquals(expectedInRanges(key), get(key), "key " + key);
    }
  }

  private static long expectedInRanges(long key) {
    return key % 10 == 5 || key >= 3_000 ? Long.MIN_VALUE : valueFor(key);
  }

  private static long scrambled(long key) {
    // splitmix64 finalizer
    long z = key * 0x9E3779B97F4A7C15L;
    z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
    z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
    return (z ^ (z >>> 31)) & Long.MAX_VALUE;
  }

  private static void writeRanges(LongLongMap.Writer writer, int index) {
    for (long start = index * 10L; start < 3_000; start += 30) {
      for (long key = start; key < start + 10; key++) {
        if (key % 10 != 5) {
          writer.put(key, valueFor(key));
        }
      }
      writer.finishBlock();
    }
  }

  @Test
  void cacheSlotConflicts() {
    // blocks 4096 apart share a cache slot
    long[] keys = {1, 1 + 64 * 4096, 2 + 64 * 4096 * 2, 3};
    for (long key : new long[]{1, 3, 1 + 64 * 4096, 2 + 64 * 4096 * 2}) {
      put(key, valueFor(key));
    }
    for (int round = 0; round < 3; round++) {
      for (long key : keys) {
        assertEquals(valueFor(key), get(key), "key " + key);
        assertEquals(Long.MIN_VALUE, get(key + 1), "key " + (key + 1));
      }
    }
  }

  @Test
  void keysMustAscendBetweenFinishBlocks() {
    try (var writer = map.newWriter()) {
      writer.put(10, 1);
      writer.finishBlock();
      writer.put(5, 2);
      assertThrows(IllegalArgumentException.class, () -> writer.put(5, 3));
    }
  }

  @Test
  void overlappingWritersFailOnRead() {
    try (var writer1 = map.newWriter(); var writer2 = map.newWriter()) {
      writer1.put(1, 1);
      writer1.put(100, 2);
      writer2.put(50, 3);
    }
    var error = assertThrows(IllegalStateException.class, () -> map.get(1));
    assertTrue(error.getMessage().contains("sorted"), error.getMessage());
  }

  @Test
  void writeAfterReadFails() {
    put(1, 1);
    assertEquals(1, get(1));
    var writer = map.newWriter();
    writer.put(2, 2);
    assertThrows(IllegalStateException.class, writer::close);
  }

  @Test
  void closeAndFinishBlockTwice() {
    var writer = map.newWriter();
    writer.put(1, 1);
    writer.close();
    writer.finishBlock();
    writer.close();
    assertEquals(1, get(1));
  }

  static class RamTest extends CompactLongLongMapTest {
    @Override
    protected Storage storage() {
      return Storage.RAM;
    }
  }

  static class DirectTest extends CompactLongLongMapTest {
    @Override
    protected Storage storage() {
      return Storage.DIRECT;
    }
  }

  static class MmapTest extends CompactLongLongMapTest {
    @Override
    protected Storage storage() {
      return Storage.MMAP;
    }
  }
}
