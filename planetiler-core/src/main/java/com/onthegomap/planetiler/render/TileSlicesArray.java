package com.onthegomap.planetiler.render;

import java.util.Arrays;
import java.util.function.Consumer;

final class TileSlicesArray<T> implements TileSlices<T> {
  // handles a small range of x/y values (ie. features that span only a tile or 2)
  private final int min;
  private final T[] array;

  @SuppressWarnings("unchecked")
  TileSlicesArray(int min, int length) {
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
