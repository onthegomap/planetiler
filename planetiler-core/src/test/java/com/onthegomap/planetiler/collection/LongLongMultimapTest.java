package com.onthegomap.planetiler.collection;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.carrotsearch.hppc.LongArrayList;
import java.nio.file.Path;
import java.util.Arrays;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

abstract class LongLongMultimapTest {

  protected LongLongMultimap map;
  protected boolean retainInputOrder = false;

  @Test
  void missingValue() {
    assertTrue(map.get(0).isEmpty());
  }

  @Test
  void oneValue() {
    put(1, 1);
    assertResultLists(LongArrayList.from(), map.get(0));
    assertResultLists(LongArrayList.from(1), map.get(1));
    assertResultLists(LongArrayList.from(), map.get(2));
  }

  private void put(int k, int v) {
    if (map instanceof LongLongMultimap.Replaceable r) {
      r.replaceValues(k, LongArrayList.from(v));
    } else if (map instanceof LongLongMultimap.Appendable a) {
      a.put(k, v);
    } else {
      throw new UnsupportedOperationException(map.getClass().getCanonicalName());
    }
  }

  private void putAll(long k, LongArrayList vs) {
    if (map instanceof LongLongMultimap.Replaceable r) {
      r.replaceValues(k, vs);
    } else if (map instanceof LongLongMultimap.Appendable a) {
      a.putAll(k, vs);
    } else {
      throw new UnsupportedOperationException(map.getClass().getCanonicalName());
    }
  }

  @Test
  void twoConsecutiveValues() {
    put(1, 1);
    put(2, 2);
    assertResultLists(LongArrayList.from(), map.get(0));
    assertResultLists(LongArrayList.from(1), map.get(1));
    assertResultLists(LongArrayList.from(2), map.get(2));
    assertResultLists(LongArrayList.from(), map.get(3));
  }

  @Test
  void twoNonconsecutiveValues() {
    put(1, 1);
    put(3, 3);
    assertResultLists(LongArrayList.from(), map.get(0));
    assertResultLists(LongArrayList.from(1), map.get(1));
    assertResultLists(LongArrayList.from(), map.get(2));
    assertResultLists(LongArrayList.from(3), map.get(3));
    assertResultLists(LongArrayList.from(), map.get(4));
  }

  @Test
  void returnToFirstKey() {
    if (retainInputOrder) {
      return;
    }
    put(3, 31);
    put(2, 21);
    put(1, 11);
    put(1, 12);
    put(2, 22);
    put(3, 32);
    put(3, 33);
    put(2, 23);
    put(1, 13);
    assertResultLists(LongArrayList.from(11, 12, 13), map.get(1));
    assertResultLists(LongArrayList.from(21, 22, 23), map.get(2));
    assertResultLists(LongArrayList.from(31, 32, 33), map.get(3));
    assertResultLists(LongArrayList.from(), map.get(4));
  }

  @Test
  void manyInsertsOrdered() {
    long[] toInsert = new long[10];
    for (int i = 0; i < 100; i++) {
      for (int j = 0; j < 10; j++) {
        toInsert[j] = i * 10 + j + 1;
      }
      putAll(i, LongArrayList.from(toInsert));
    }
    for (int i = 0; i < 100; i++) {
      assertResultLists(LongArrayList.from(
        i * 10 + 1,
        i * 10 + 2,
        i * 10 + 3,
        i * 10 + 4,
        i * 10 + 5,
        i * 10 + 6,
        i * 10 + 7,
        i * 10 + 8,
        i * 10 + 9,
        i * 10 + 10
      ), map.get(i));
    }
  }

  private void assertResultLists(LongArrayList expected, LongArrayList actual) {
    if (!retainInputOrder) {
      if (!expected.isEmpty()) {
        Arrays.sort(expected.buffer, 0, expected.size());
      }
      if (!actual.isEmpty()) {
        Arrays.sort(actual.buffer, 0, actual.size());
      }
    }
    assertEquals(expected, actual);
  }

  @Test
  void manyInsertsUnordered() {
    for (long i = 99; i >= 0; i--) {
      putAll(i, LongArrayList.from(
        i * 10 + 10,
        i * 10 + 9,
        i * 10 + 8,
        i * 10 + 7,
        i * 10 + 6,
        i * 10 + 5,
        i * 10 + 4,
        i * 10 + 3,
        i * 10 + 2,
        i * 10 + 1
      ));
    }
    for (int i = 0; i < 100; i++) {
      assertResultLists(LongArrayList.from(
        i * 10 + 10,
        i * 10 + 9,
        i * 10 + 8,
        i * 10 + 7,
        i * 10 + 6,
        i * 10 + 5,
        i * 10 + 4,
        i * 10 + 3,
        i * 10 + 2,
        i * 10 + 1
      ), map.get(i));
    }
  }

  @Test
  void multiInsert() {
    putAll(1, LongArrayList.from(1, 2, 3));
    put(0, 3);
    assertResultLists(LongArrayList.from(3), map.get(0));
    assertResultLists(LongArrayList.from(1, 2, 3), map.get(1));
    assertResultLists(LongArrayList.from(), map.get(2));
  }

  static class SparseUnorderedTest extends LongLongMultimapTest {

    @BeforeEach
    void setup() {
      this.map = LongLongMultimap.newAppendableMultimap();
    }
  }

  static class SparseUnorderedWithOrderMaskTest extends LongLongMultimapTest {

    private static final long MASK = (1L << 48) - 1;

    @BeforeEach
    void setup() {
      this.map = LongLongMultimap.newAppendableMultimap(MASK);
    }

    private static long value(long ordered, long other) {
      return ordered | (other << 48);
    }

    @Test
    void readOrderDoesNotDependOnWriteOrder() {
      var a = LongLongMultimap.newAppendableMultimap(MASK);
      var b = LongLongMultimap.newAppendableMultimap(MASK);
      // the high bits differ between runs, like IDs that get assigned first come, first served
      a.put(1, value(3, 1));
      a.put(2, value(1, 1));
      a.put(1, value(1, 2));
      a.put(1, value(2, 1));
      a.put(1, value(2, 2));
      a.put(2, value(4, 2));

      b.put(1, value(1, 1));
      b.put(1, value(2, 2));
      b.put(1, value(2, 1));
      b.put(2, value(4, 1));
      b.put(2, value(1, 2));
      b.put(1, value(3, 2));

      for (long key = 0; key <= 2; key++) {
        assertEquals(masked(a.get(key)), masked(b.get(key)), "key " + key);
      }
    }

    @Test
    void readsValuesInMaskOrder() {
      var a = LongLongMultimap.newAppendableMultimap(MASK);
      for (long ordered : new long[]{5, 3, 1, 4, 2}) {
        a.put(1, value(ordered, 1));
      }
      assertEquals(LongArrayList.from(1, 2, 3, 4, 5), masked(a.get(1)));
    }

    @Test
    void equalOrderedBitsKeepWriteOrder() {
      var a = LongLongMultimap.newAppendableMultimap(MASK);
      var b = LongLongMultimap.newAppendableMultimap(MASK);
      a.put(1, value(2, 1));
      a.put(1, value(1, 1));
      a.put(1, value(1, 2));
      b.put(1, value(1, 1));
      b.put(1, value(1, 2));
      b.put(1, value(2, 1));
      assertEquals(a.get(1), b.get(1));
    }

    private static LongArrayList masked(LongArrayList values) {
      LongArrayList result = new LongArrayList();
      for (int i = 0; i < values.size(); i++) {
        result.add(values.get(i) & MASK);
      }
      return result;
    }
  }

  static class DenseOrderedTest extends LongLongMultimapTest {

    @BeforeEach
    void setup() {
      retainInputOrder = true;
      this.map =
        LongLongMultimap.newInMemoryReplaceableMultimap();
    }
  }

  static class DenseOrderedMmapTest extends LongLongMultimapTest {

    @BeforeEach
    void setup(@TempDir Path dir) {
      retainInputOrder = true;
      this.map =
        LongLongMultimap.newReplaceableMultimap(Storage.MMAP, new Storage.Params(dir.resolve("multimap"), true));
    }

    @AfterEach
    void teardown() {
      this.map.close();
    }
  }
}
