package com.onthegomap.planetiler.render;

import java.util.function.Consumer;

/**
 * Stores the pieces of a sliced geometry, indexed by tile x (for vertical slicing) or y (for horizontal slicing).
 */
sealed interface TileSlices<T> permits TileSlicesArray, TileSlicesMap {
  // This is essentially just a map from int to object, except since most features only span a tile or 2, use an
  // int-indexed array to store the sliced pieces, but fall back to a map when the int range is too big (>256).

  /** Returns empty slices for indexes from {@code min} to {@code max} inclusive. */
  static <T> TileSlices<T> forRange(int min, int max) {
    int length = max - min + 1;
    return length <= 256 ? new TileSlicesArray<>(min, Math.max(length, 0)) : new TileSlicesMap<>();
  }

  T get(int index);

  void put(int index, T value);

  void remove(int index);

  /** Calls {@code action} with every value, in no particular order. */
  void forEachValue(Consumer<T> action);

  /** Returns the indexes that have a value, in ascending order. */
  int[] indexes();
}
