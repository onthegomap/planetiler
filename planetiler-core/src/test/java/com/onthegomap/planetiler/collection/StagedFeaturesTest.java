package com.onthegomap.planetiler.collection;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

class StagedFeaturesTest {

  private static List<SortableFeature> sortAndRead(StagedFeatures staged) {
    staged.sort();
    List<SortableFeature> result = new ArrayList<>();
    for (int i = 0; i < staged.size(); i++) {
      int offset = staged.valueOffset(i);
      byte[] value = Arrays.copyOfRange(staged.valueBlock(i), offset, offset + staged.valueLength(i));
      result.add(new SortableFeature(staged.key(i), value));
    }
    return result;
  }

  private static List<SortableFeature> stageAndSort(List<SortableFeature> features) {
    return stageAndSort(new StagedFeatures(), features);
  }

  private static List<SortableFeature> stageAndSort(StagedFeatures staged, List<SortableFeature> features) {
    for (var feature : features) {
      staged.add(feature.key(), feature.value());
    }
    return sortAndRead(staged);
  }

  private static List<SortableFeature> sorted(List<SortableFeature> features) {
    return features.stream().sorted().toList();
  }

  /** Keys that differ in every byte (including the sign bit), many shared by several features, varied values. */
  private static List<SortableFeature> features(int count, int distinctKeys, int seed) {
    List<SortableFeature> result = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      long key = (i % distinctKeys) * 0x9E3779B97F4A7C15L;
      byte[] value = new byte[(i + seed) % 7];
      for (int j = 0; j < value.length; j++) {
        value[j] = (byte) ((i + seed) * 31 + j * 97);
      }
      result.add(new SortableFeature(key, value));
    }
    return result;
  }

  @Test
  void testEmptyAndSingle() {
    var staged = new StagedFeatures();
    assertEquals(List.of(), sortAndRead(staged));
    var feature = new SortableFeature(1, new byte[]{1});
    assertEquals(List.of(feature), stageAndSort(staged, List.of(feature)));
  }

  @Test
  void testSortsKeysUnsigned() {
    List<SortableFeature> features = List.of(
      new SortableFeature(-1L, new byte[]{1}),
      new SortableFeature(Long.MIN_VALUE, new byte[]{2}),
      new SortableFeature(Long.MAX_VALUE, new byte[]{3}),
      new SortableFeature(0, new byte[]{4}),
      new SortableFeature(1L << 32, new byte[]{5})
    );
    assertEquals(List.of(
      features.get(3),
      features.get(4),
      features.get(2),
      features.get(1),
      features.get(0)
    ), stageAndSort(features));
  }

  @Test
  void testSortsEqualKeysByUnsignedValueBytes() {
    List<SortableFeature> features = List.of(
      new SortableFeature(5, new byte[]{-1}),
      new SortableFeature(5, new byte[]{1, 0}),
      new SortableFeature(5, new byte[]{}),
      new SortableFeature(5, new byte[]{1}),
      new SortableFeature(5, new byte[]{0})
    );
    assertEquals(List.of(
      features.get(2),
      features.get(4),
      features.get(3),
      features.get(1),
      features.get(0)
    ), stageAndSort(features));
  }

  @Test
  void testMatchesSortableFeatureOrder() {
    // 3 features per key on average, plus a large group of equal keys
    List<SortableFeature> features = new ArrayList<>(features(30_000, 10_000, 0));
    for (int i = 0; i < 500; i++) {
      features.add(new SortableFeature(42, new byte[]{(byte) (i * 7), (byte) i}));
    }
    assertEquals(sorted(features), stageAndSort(features));
  }

  @Test
  void testValuesBiggerThanABlock() {
    byte[] big = new byte[StagedFeatures.BLOCK_BYTES + 1];
    big[0] = 2;
    byte[] bigger = new byte[2 * StagedFeatures.BLOCK_BYTES];
    bigger[0] = 1;
    List<SortableFeature> features = new ArrayList<>(features(1_000, 100, 0));
    features.add(new SortableFeature(3, big));
    features.add(new SortableFeature(3, bigger));
    features.addAll(features(1_000, 100, 1));
    assertEquals(sorted(features), stageAndSort(features));
  }

  @Test
  void testReuseAfterClear() {
    var staged = new StagedFeatures();
    var first = features(20_000, 5_000, 0);
    assertEquals(sorted(first), stageAndSort(staged, first));
    staged.clear();
    assertEquals(0, staged.size());
    assertEquals(0, staged.valueBytes());

    var second = features(10_000, 3_000, 3);
    assertEquals(sorted(second), stageAndSort(staged, second));
    staged.release();
    assertEquals(List.of(), sortAndRead(staged));
  }

  @Test
  void testRepeatedValueArray() {
    var staged = new StagedFeatures();
    byte[] shared = {5, 6, 7};
    List<SortableFeature> features = List.of(
      new SortableFeature(3, shared),
      new SortableFeature(1, shared),
      new SortableFeature(2, shared),
      new SortableFeature(2, new byte[]{1}),
      new SortableFeature(4, shared)
    );
    assertEquals(sorted(features), stageAndSort(staged, features));
    assertEquals(13, staged.valueBytes());

    // after clear, the block holding the shared value gets overwritten, so it must be copied again
    staged.clear();
    List<SortableFeature> afterClear = List.of(
      new SortableFeature(1, new byte[]{9, 9, 9, 9}),
      new SortableFeature(2, shared),
      new SortableFeature(0, shared)
    );
    assertEquals(sorted(afterClear), stageAndSort(staged, afterClear));
  }
}
