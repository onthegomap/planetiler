package com.onthegomap.planetiler.collection;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.List;
import java.util.SplittableRandom;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;

abstract class CompactLongLongMapTest extends LongLongMapTest {

  protected abstract Storage storage();

  @Override
  protected LongLongMap create(Path path) {
    return LongLongMap.from(LongLongMap.Type.COMPACT, storage(), new Storage.Params(path.resolve("nodes"), true));
  }

  @Test
  void blocksOfVaryingDensity() {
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
    // random values are incompressible, so they take ~8 bytes per key and 100k keys span several pages
    long[] values = new SplittableRandom(0).longs(100_000).toArray();
    for (int key = 0; key < values.length; key++) {
      put(key, values[key]);
    }
    for (int key = values.length - 1; key >= 0; key--) {
      assertEquals(values[key], get(key), "key " + key);
    }
    assertTrue(map.diskUsageBytes() + map.estimateMemoryUsageBytes() > 800_000);
  }

  @Test
  void blocksSplitBetweenWriters() {
    // Like pass 1's worker threads, but on one thread so the order is fixed: three writers take turns writing 10-key
    // blocks, so most 64-key blocks are split between two or three of them.
    var writers = List.of(map.newWriter(), map.newWriter(), map.newWriter());
    for (long start = 0; start < 3_000; start += 10) {
      try (var block = writers.get((int) (start / 10 % writers.size())).newBlock()) {
        for (long key = start; key < start + 10; key++) {
          if (key % 10 != 5) {
            block.put(key, valueFor(key));
          }
        }
      }
    }
    writers.forEach(LongLongMap.Writer::close);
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
  void keysMustAscendInBlock() {
    try (var writer = map.newWriter()) {
      try (var block = writer.newBlock()) {
        block.put(10, 1);
      }
      var block = writer.newBlock();
      block.put(5, 2);
      assertThrows(IllegalArgumentException.class, () -> block.put(5, 3));
    }
  }

  @Test
  void overlappingWritersFailOnRead() {
    try (var writer1 = map.newWriter(); var writer2 = map.newWriter()) {
      var block1 = writer1.newBlock();
      block1.put(1, 1);
      block1.put(100, 2);
      writer2.newBlock().put(50, 3);
    }
    var error = assertThrows(IllegalStateException.class, () -> map.get(1));
    assertTrue(error.getMessage().contains("sorted"), error.getMessage());
  }

  @Test
  void writeAfterReadFails() {
    put(1, 1);
    assertEquals(1, get(1));
    var writer = map.newWriter();
    writer.newBlock().put(2, 2);
    assertThrows(IllegalStateException.class, writer::close);
  }

  @Test
  void closeTwice() {
    var writer = map.newWriter();
    var block = writer.newBlock();
    block.put(1, 1);
    writer.close();
    block.close();
    writer.close();
    assertEquals(1, get(1));
  }

  @Test
  void putAfterWriterClosedFails() {
    var writer = map.newWriter();
    var block = writer.newBlock();
    block.put(1, 1);
    writer.close();
    assertThrows(IllegalStateException.class, () -> block.put(2, 2));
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
