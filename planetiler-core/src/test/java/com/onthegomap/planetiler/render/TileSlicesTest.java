package com.onthegomap.planetiler.render;

import static org.junit.jupiter.api.Assertions.*;

import java.util.HashSet;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TileSlicesTest {

  // 10 = array, 100_000 = hash map
  @ParameterizedTest
  @ValueSource(ints = {10, 100_000})
  void putGetRemove(int width) {
    int min = -3;
    int max = min + width - 1;
    TileSlices<String> slices = TileSlices.forRange(min, max);
    assertArrayEquals(new int[0], slices.indexes());
    slices.put(max, "last");
    slices.put(min, "first");
    slices.put(0, "zero");
    assertEquals("first", slices.get(min));
    assertEquals("zero", slices.get(0));
    assertEquals("last", slices.get(max));
    assertNull(slices.get(1));
    assertNull(slices.get(min - 1));
    assertNull(slices.get(max + 1));
    assertArrayEquals(new int[]{min, 0, max}, slices.indexes());
    Set<String> values = new HashSet<>();
    slices.forEachValue(values::add);
    assertEquals(Set.of("first", "zero", "last"), values);

    slices.remove(0);
    slices.remove(max + 1);
    assertNull(slices.get(0));
    assertArrayEquals(new int[]{min, max}, slices.indexes());
  }

  @Test
  void putOutsideTheArrayRangeFails() {
    TileSlices<String> slices = TileSlices.forRange(0, 9);
    assertThrows(IndexOutOfBoundsException.class, () -> slices.put(10, "x"));
    assertThrows(IndexOutOfBoundsException.class, () -> slices.put(-1, "x"));
  }

  @ParameterizedTest
  @ValueSource(ints = {0, -5})
  void emptyRange(int width) {
    TileSlices<String> slices = TileSlices.forRange(0, width - 1);
    assertNull(slices.get(0));
    assertArrayEquals(new int[0], slices.indexes());
  }

  @Test
  void usesAnArrayOnlyForNarrowRanges() {
    assertInstanceOf(TileSlices.ArraySlices.class, TileSlices.forRange(10, 265));
    assertInstanceOf(TileSlices.MapSlices.class, TileSlices.forRange(10, 266));
  }
}
