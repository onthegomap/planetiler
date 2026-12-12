package com.onthegomap.planetiler.collection;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

abstract class SortedRunsTest {

  @TempDir
  Path tmpDir;

  abstract SortedRuns newRuns(long maxRunBytes);

  private static SortableFeature feature(long tile, int sortKey, byte... value) {
    return new SortableFeature(FeatureGroup.encodeKey(tile, (byte) 0, sortKey, false), value);
  }

  private static List<SortableFeature> toList(Iterator<SortableFeature> iterator) {
    List<SortableFeature> result = new ArrayList<>();
    iterator.forEachRemaining(result::add);
    return result;
  }

  private static List<SortableFeature> readAll(SortedRuns runs) {
    runs.openForReading();
    return toList(runs.iterator(0, SortedRuns.END_TILE));
  }

  /** Features in many tiles, some with ties on the key, and values big enough to fill several spans per run. */
  private static List<SortableFeature> manyFeatures() {
    List<SortableFeature> result = new ArrayList<>();
    for (int i = 0; i < 20_000; i++) {
      byte[] value = new byte[i % 50];
      for (int j = 0; j < value.length; j++) {
        value[j] = (byte) (i * 31 + j * 97);
      }
      // spreads consecutive features over the tiles, so the writers get them out of order
      int tile = (int) ((i * 7_919L) % 2_000);
      result.add(feature(tile, i % 3, value));
    }
    return result;
  }

  @Test
  void testEmpty() throws IOException {
    var runs = newRuns(1_000_000);
    runs.writerForThread().close();
    assertEquals(List.of(), readAll(runs));
    assertEquals(0, runs.numRuns());
  }

  @Test
  void testSortsAcrossWritersAndRuns() throws IOException {
    List<SortableFeature> features = manyFeatures();
    List<SortableFeature> sorted = new ArrayList<>(features);
    Collections.sort(sorted);
    var runs = newRuns(50_000);
    try (var writer1 = runs.writerForThread(); var writer2 = runs.writerForThread()) {
      for (int i = 0; i < features.size(); i++) {
        (i % 2 == 0 ? writer1 : writer2).accept(features.get(i));
      }
    }
    assertTrue(runs.numRuns() > 2, "expected several runs per writer, got " + runs.numRuns());
    assertEquals(sorted, readAll(runs));
    assertEquals(features.size(), runs.numFeaturesWritten());
  }

  @Test
  void testOrdersTiesByValueBytes() throws IOException {
    var runs = newRuns(1_000_000);
    try (var writer = runs.writerForThread()) {
      writer.accept(feature(1, 0, (byte) 2));
      writer.accept(feature(1, 0, (byte) -1));
      writer.accept(feature(1, 0, (byte) 1, (byte) 0));
      writer.accept(feature(1, 0, (byte) 1));
    }
    assertEquals(List.of(
      feature(1, 0, (byte) 1),
      feature(1, 0, (byte) 1, (byte) 0),
      feature(1, 0, (byte) 2),
      feature(1, 0, (byte) -1)
    ), readAll(runs));
  }

  @Test
  void testValueBiggerThanAStagingBlock() throws IOException {
    var runs = newRuns(10_000_000);
    byte[] big = new byte[StagedFeatures.BLOCK_BYTES + 1];
    big[0] = 1;
    try (var writer = runs.writerForThread()) {
      writer.accept(feature(2, 0, (byte) 1));
      writer.accept(feature(1, 0, big));
      writer.accept(feature(0, 0, (byte) 2));
    }
    assertEquals(List.of(feature(0, 0, (byte) 2), feature(1, 0, big), feature(2, 0, (byte) 1)), readAll(runs));
  }

  @Test
  void testTileRangesSplitAllFeaturesInOrder() throws IOException {
    List<SortableFeature> sorted = manyFeatures();
    var runs = newRuns(50_000);
    try (var writer = runs.writerForThread()) {
      sorted.forEach(writer);
    }
    Collections.sort(sorted);
    runs.openForReading();
    List<FeatureGroup.TileRange> ranges = new ArrayList<>();
    runs.forEachTileRange(30_000, ranges::add);
    assertTrue(ranges.size() > 5, "expected several ranges, got " + ranges.size());
    assertEquals(0, ranges.getFirst().startTile());
    assertEquals(SortedRuns.END_TILE, ranges.getLast().endTile());
    long bytes = 0;
    List<SortableFeature> read = new ArrayList<>();
    for (int i = 0; i < ranges.size(); i++) {
      var range = ranges.get(i);
      if (i > 0) {
        assertEquals(ranges.get(i - 1).endTile(), range.startTile());
      }
      bytes += range.bytes();
      read.addAll(toList(runs.iterator(range.startTile(), range.endTile())));
    }
    assertEquals(sorted, read);
    assertEquals(runs.totalBytes(), bytes);
  }

  @Test
  void testReadTilesInRange() throws IOException {
    List<SortableFeature> features = manyFeatures();
    var runs = newRuns(50_000);
    try (var writer = runs.writerForThread()) {
      features.forEach(writer);
    }
    runs.openForReading();
    List<SortableFeature> expected = features.stream()
      .filter(f -> FeatureGroup.extractTileFromKey(f.key()) >= 500 && FeatureGroup.extractTileFromKey(f.key()) < 501)
      .sorted()
      .toList();
    assertEquals(expected, toList(runs.iterator(500, 501)));
  }

  @Test
  void testReadsWritersThatAreStillOpen() {
    var runs = newRuns(1_000_000);
    var writer = runs.writerForThread();
    writer.accept(feature(1, 0, (byte) 1));
    assertEquals(List.of(feature(1, 0, (byte) 1)), readAll(runs));
  }

  static class InMemoryTest extends SortedRunsTest {

    @Override
    SortedRuns newRuns(long maxRunBytes) {
      return new SortedRuns(null, false, false, maxRunBytes, 1);
    }

    @Test
    void testCantSaveManifest() throws IOException {
      var runs = newRuns(1_000_000);
      try (var writer = runs.writerForThread()) {
        writer.accept(feature(1, 0, (byte) 1));
      }
      Path manifest = tmpDir.resolve("manifest");
      assertThrows(IllegalStateException.class, () -> runs.saveManifest(manifest));
    }

    @Test
    void testUsesNoDisk() throws IOException {
      var runs = newRuns(1_000_000);
      try (var writer = runs.writerForThread()) {
        writer.accept(feature(1, 0, (byte) 1, (byte) 2));
      }
      assertEquals(0, runs.diskUsageBytes());
    }
  }

  abstract static class OnDiskTest extends SortedRunsTest {

    abstract boolean compress();

    @Override
    SortedRuns newRuns(long maxRunBytes) {
      return new SortedRuns(tmpDir, compress(), true, maxRunBytes, 1);
    }

    @Test
    void testRestoreFromManifest() throws IOException {
      List<SortableFeature> features = manyFeatures();
      var runs = newRuns(50_000);
      try (var writer = runs.writerForThread()) {
        features.forEach(writer);
      }
      var expected = readAll(runs);
      runs.saveManifest(tmpDir.resolve("manifest"));
      runs.close();

      var restored = new SortedRuns(tmpDir, false, true, 1_000_000, 1);
      restored.restore(tmpDir.resolve("manifest"));
      assertEquals(expected, readAll(restored));
      assertEquals(features.size(), restored.numFeaturesWritten());
    }
  }

  static class FilesTest extends OnDiskTest {

    @Override
    boolean compress() {
      return false;
    }

    @Test
    void testDiskUsageCountsRunFiles() throws IOException {
      var runs = newRuns(1_000_000);
      try (var writer = runs.writerForThread()) {
        writer.accept(feature(1, 0, (byte) 1, (byte) 2));
      }
      // a 14 byte record, then the index of 1 span (3 longs, 2 of them with one extra entry) and a 5 byte footer
      assertEquals(14 + 5 * Long.BYTES + 5, runs.diskUsageBytes());
    }
  }

  static class CompressedFilesTest extends OnDiskTest {

    @Override
    boolean compress() {
      return true;
    }
  }
}
