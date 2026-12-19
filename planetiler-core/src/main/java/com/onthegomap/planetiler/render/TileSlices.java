package com.onthegomap.planetiler.render;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Consumer;

/**
 * Stores the pieces of a sliced geometry, indexed by tile x (for vertical slicing) or y (for horizontal slicing).
 */
@SuppressWarnings("java:S9398") // parent is package-private, nested implementations not exposed
sealed interface TileSlices<T> {
  // This is essentially just a map from int to object, except since most features only span a tile or 2, use an
  // int-indexed array to store the sliced pieces, but fall back to a map when the int range is too big (>256).

  /** Returns empty slices for indexes from {@code min} to {@code max} inclusive. */
  static <T> TileSlices<T> forRange(int min, int max) {
    int length = max - min + 1;
    return length <= 256 ? new ArraySlices<>(min, Math.max(length, 0)) : new MapSlices<>();
  }

  T get(int index);

  void put(int index, T value);

  void remove(int index);

  /** Calls {@code action} with every value, in no particular order. */
  void forEachValue(Consumer<T> action);

  /** Returns the indexes that have a value, in ascending order. */
  int[] indexes();

  final class ArraySlices<T> implements TileSlices<T> {
    private final int min;
    private final T[] array;

    @SuppressWarnings("unchecked")
    private ArraySlices(int min, int length) {
      this.min = min;
      this.array = (T[]) new Object[length];
    }

    private boolean inRange(int index) {
      return index >= min && index - min < array.length;
    }

    @Override
    public T get(int index) {
      return inRange(index) ? array[index - min] : null;
    }

    @Override
    public void put(int index, T value) {
      array[index - min] = value;
    }

    @Override
    public void remove(int index) {
      if (inRange(index)) {
        array[index - min] = null;
      }
    }

    @Override
    public void forEachValue(Consumer<T> action) {
      for (T value : array) {
        if (value != null) {
          action.accept(value);
        }
      }
    }

    @Override
    public int[] indexes() {
      int count = 0;
      int[] result = new int[array.length];
      for (int i = 0; i < array.length; i++) {
        if (array[i] != null) {
          result[count++] = min + i;
        }
      }
      return Arrays.copyOf(result, count);
    }
  }

  final class MapSlices<T> implements TileSlices<T> {
    private final Map<Integer, T> map = new HashMap<>();

    private MapSlices() {}

    @Override
    public T get(int index) {
      return map.get(index);
    }

    @Override
    public void put(int index, T value) {
      map.put(index, value);
    }

    @Override
    public void remove(int index) {
      map.remove(index);
    }

    @Override
    public void forEachValue(Consumer<T> action) {
      map.values().forEach(action);
    }

    @Override
    public int[] indexes() {
      int[] result = map.keySet().stream().mapToInt(Integer::intValue).toArray();
      Arrays.sort(result);
      return result;
    }
  }
}
