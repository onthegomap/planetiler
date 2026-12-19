package com.onthegomap.planetiler.render;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Consumer;

final class TileSlicesMap<T> implements TileSlices<T> {
  // handles large features that span many tiles
  private final Map<Integer, T> map = new HashMap<>();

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
