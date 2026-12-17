package com.onthegomap.planetiler.collection;

import static com.onthegomap.planetiler.TestUtils.decodeSilently;
import static com.onthegomap.planetiler.TestUtils.newPoint;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.DynamicTest.dynamicTest;

import com.onthegomap.planetiler.Profile;
import com.onthegomap.planetiler.VectorTile;
import com.onthegomap.planetiler.archive.TileArchiveWriter;
import com.onthegomap.planetiler.config.PlanetilerConfig;
import com.onthegomap.planetiler.geo.GeometryType;
import com.onthegomap.planetiler.geo.TileCoord;
import com.onthegomap.planetiler.geo.TileOrder;
import com.onthegomap.planetiler.render.RenderedFeature;
import com.onthegomap.planetiler.stats.Stats;
import com.onthegomap.planetiler.util.CloseableConsumer;
import com.onthegomap.planetiler.util.Gzip;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.stream.Stream;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.ArgumentsProvider;
import org.junit.jupiter.params.provider.ArgumentsSource;
import org.junit.jupiter.params.provider.CsvSource;
import org.locationtech.jts.geom.Geometry;

class FeatureGroupTest {

  private final PlanetilerConfig config = PlanetilerConfig.defaults();

  private FeatureGroup features =
    FeatureGroup.newInMemoryFeatureGroup(TileOrder.TMS, new Profile.NullProfile(), config, Stats.inMemory());
  private CloseableConsumer<SortableFeature> featureWriter = features.writerForThread();

  @Test
  void testEmpty() {
    features.prepare();
    assertFalse(features.iterator().hasNext());
  }

  long id = 0;

  private void put(int tile, String layer, Map<String, Object> attrs, Geometry geom) {
    putWithSortKey(tile, layer, attrs, geom, 0);
  }

  private void putWithSortKey(int tile, String layer, Map<String, Object> attrs, Geometry geom, int sortKey) {
    putWithGroupAndSortKey(tile, layer, attrs, geom, sortKey, false, 0, 0);
  }

  private void putWithGroup(int tile, String layer, Map<String, Object> attrs, Geometry geom, int sortKey, long group,
    int limit) {
    putWithGroupAndSortKey(tile, layer, attrs, geom, sortKey, true, group, limit);
  }

  private void putWithGroupAndSortKey(int tile, String layer, Map<String, Object> attrs, Geometry geom, int sortKey,
    boolean hasGroup, long group, int limit) {
    putWithIdGroupAndSortKey(id++, tile, layer, attrs, geom, sortKey, hasGroup, group, limit);
  }

  private void putWithIdGroupAndSortKey(long id, int tile, String layer, Map<String, Object> attrs, Geometry geom,
    int sortKey, boolean hasGroup, long group, int limit) {
    RenderedFeature feature = new RenderedFeature(
      TileCoord.decode(tile),
      new VectorTile.Feature(layer, id, VectorTile.encodeGeometry(geom), attrs),
      sortKey,
      hasGroup ? Optional.of(new RenderedFeature.Group(group, limit)) : Optional.empty()
    );
    featureWriter.accept(features.newRenderedFeatureEncoder().apply(feature));
  }

  private void put(PuTileArgs args) {
    putWithIdGroupAndSortKey(args.id(), args.tile(), args.layer(), args.attrs(), args.geom(), args.sortKey(),
      args.hasGroup(), args.group(), args.limit());
  }

  private Map<Long, Map<String, List<Feature>>> getFeatures() {
    Map<Long, Map<String, List<Feature>>> map = new TreeMap<>();
    for (FeatureGroup.TileFeatures tile : features) {
      for (var feature : VectorTile.decode(tile.getVectorTile().encode())) {
        map.computeIfAbsent(tile.tileCoord().encoded(), (i) -> new TreeMap<>())
          .computeIfAbsent(feature.layer(), l -> new ArrayList<>())
          .add(new Feature(feature.tags(), decodeSilently(feature.geometry())));
      }
    }
    return map;
  }


  private Map<Long, Map<String, List<Feature>>> getFeaturesInTwoTileRanges(long splitTile) {
    Map<Long, Map<String, List<Feature>>> map = new TreeMap<>();
    List<FeatureGroup.TileFeatures> tiles = new ArrayList<>();
    features.tilesInRange(0, splitTile).forEach(tiles::add);
    features.tilesInRange(splitTile, Long.MAX_VALUE).forEach(tiles::add);
    for (FeatureGroup.TileFeatures tile : tiles) {
      for (var feature : VectorTile.decode(tile.getVectorTile().encode())) {
        map.computeIfAbsent(tile.tileCoord().encoded(), (i) -> new TreeMap<>())
          .computeIfAbsent(feature.layer(), l -> new ArrayList<>())
          .add(new Feature(feature.tags(), decodeSilently(feature.geometry())));
      }
    }
    return map;
  }

  private record Feature(Map<String, Object> attrs, Geometry geom) {}

  @Test
  void testFeatureOrderDoesNotDependOnStringEncodingOrder() {
    assertEquals(
      featureOrderAfterEncodingKeysInOrder("a", "b"),
      featureOrderAfterEncodingKeysInOrder("b", "a")
    );
  }

  /**
   * Writing features from several threads assigns string IDs in a different order each run, so encode keys in a
   * specific order first, then return the order of tied features in another tile.
   */
  private List<Map<String, Object>> featureOrderAfterEncodingKeysInOrder(String... keys) {
    var group =
      FeatureGroup.newInMemoryFeatureGroup(TileOrder.TMS, new Profile.NullProfile(), config, Stats.inMemory());
    var encoder = group.newRenderedFeatureEncoder();
    try (var writer = group.writerForThread()) {
      for (String key : keys) {
        writer.accept(encoder.apply(new RenderedFeature(TileCoord.ofXYZ(0, 0, 0),
          new VectorTile.Feature("layer", 1, VectorTile.encodeGeometry(newPoint(1, 2)), Map.of(key, 1)), 0,
          Optional.empty())));
      }
      // features that tie on everything before their attributes: same tile, layer, sort key, ID and geometry type
      for (String key : List.of("a", "b")) {
        writer.accept(encoder.apply(new RenderedFeature(TileCoord.ofXYZ(1, 1, 1),
          new VectorTile.Feature("layer", 2, VectorTile.encodeGeometry(newPoint(3, 4)), Map.of(key, 1)), 0,
          Optional.empty())));
      }
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
    List<Map<String, Object>> result = new ArrayList<>();
    for (var tile : group) {
      if (tile.tileCoord().equals(TileCoord.ofXYZ(1, 1, 1))) {
        for (var feature : VectorTile.decode(tile.getVectorTile().encode())) {
          result.add(feature.tags());
        }
      }
    }
    return result;
  }

  @Test
  void testPutPoints() {
    put(3, "layer3", Map.of("a", 1.5d, "b", "string"), newPoint(5, 6));
    put(3, "layer4", Map.of("a", 1.5d, "b", "string"), newPoint(5, 6));
    put(2, "layer", Map.of("a", 1.5d, "b", "string"), newPoint(5, 6));
    put(1, "layer", Map.of("a", 1, "b", 2L), newPoint(1, 2));
    put(1, "layer2", Map.of("c", 3d, "d", true), newPoint(3, 4));
    features.prepare();
    assertEquals(new TreeMap<>(Map.of(
      1L, new TreeMap<>(Map.of(
        "layer", List.of(
          new Feature(Map.of("a", 1L, "b", 2L), newPoint(1, 2))
        ),
        "layer2", List.of(
          new Feature(Map.of("c", 3d, "d", true), newPoint(3, 4))
        )
      )), 2L, new TreeMap<>(Map.of(
        "layer", List.of(
          new Feature(Map.of("a", 1.5d, "b", "string"), newPoint(5, 6))
        )
      )), 3L, new TreeMap<>(Map.of(
        "layer3", List.of(
          new Feature(Map.of("a", 1.5d, "b", "string"), newPoint(5, 6))
        ),
        "layer4", List.of(
          new Feature(Map.of("a", 1.5d, "b", "string"), newPoint(5, 6))
        )
      )))), getFeatures());
  }

  @Test
  void testReadTileRanges() {
    put(3, "layer3", Map.of("a", 1.5d, "b", "string"), newPoint(5, 6));
    put(3, "layer4", Map.of("a", 1.5d, "b", "string"), newPoint(5, 6));
    put(2, "layer", Map.of("a", 1.5d, "b", "string"), newPoint(5, 6));
    put(1, "layer", Map.of("a", 1, "b", 2L), newPoint(1, 2));
    put(1, "layer2", Map.of("c", 3d, "d", true), newPoint(3, 4));
    features.prepare();
    assertEquals(new TreeMap<>(Map.of(
      1L, new TreeMap<>(Map.of(
        "layer", List.of(
          new Feature(Map.of("a", 1L, "b", 2L), newPoint(1, 2))
        ),
        "layer2", List.of(
          new Feature(Map.of("c", 3d, "d", true), newPoint(3, 4))
        )
      )), 2L, new TreeMap<>(Map.of(
        "layer", List.of(
          new Feature(Map.of("a", 1.5d, "b", "string"), newPoint(5, 6))
        )
      )), 3L, new TreeMap<>(Map.of(
        "layer3", List.of(
          new Feature(Map.of("a", 1.5d, "b", "string"), newPoint(5, 6))
        ),
        "layer4", List.of(
          new Feature(Map.of("a", 1.5d, "b", "string"), newPoint(5, 6))
        )
      )))), getFeaturesInTwoTileRanges(2));
  }

  @Test
  void testPutPointsWithSortKey() {
    putWithSortKey(
      1, "layer", Map.of("id", 1), newPoint(1, 2), 2
    );
    putWithSortKey(
      1, "layer", Map.of("id", 2), newPoint(3, 4), 1
    );
    features.prepare();
    assertEquals(new TreeMap<>(Map.of(
      1L, new TreeMap<>(Map.of(
        "layer", List.of(
          // order reversed because of sort-key
          new Feature(Map.of("id", 2L), newPoint(3, 4)),
          new Feature(Map.of("id", 1L), newPoint(1, 2))
        )
      )))), getFeatures());
  }

  @Test
  void testLimitPoints() {
    int x = 5, y = 6;
    putWithGroup(
      1, "layer", Map.of("id", 3), newPoint(x, y), 2, 1, 2
    );
    putWithGroup(
      1, "layer", Map.of("id", 2), newPoint(3, 4), 1, 1, 2
    );
    putWithGroup(
      1, "layer", Map.of("id", 1), newPoint(1, 2), 0, 1, 2
    );
    features.prepare();
    assertEquals(new TreeMap<>(Map.of(
      1L, new TreeMap<>(Map.of(
        "layer", List.of(
          // id=3 omitted because past limit
          // sorted by sortKey ascending
          new Feature(Map.of("id", 1L), newPoint(1, 2)),
          new Feature(Map.of("id", 2L), newPoint(3, 4))
        )
      )))), getFeatures());
  }

  @Test
  void testLimitPointsInDifferentGroups() {
    int x = 5, y = 6;
    putWithGroup(
      1, "layer", Map.of("id", 3), newPoint(x, y), 0, 2, 2
    );
    putWithGroup(
      1, "layer", Map.of("id", 1), newPoint(1, 2), 2, 1, 2
    );
    putWithGroup(
      1, "layer", Map.of("id", 2), newPoint(3, 4), 1, 1, 2
    );
    features.prepare();
    assertEquals(new TreeMap<>(Map.of(
      1L, new TreeMap<>(Map.of(
        "layer", List.of(
          // ordered by sort key
          new Feature(Map.of("id", 3L), newPoint(x, y)),
          new Feature(Map.of("id", 2L), newPoint(3, 4)),
          new Feature(Map.of("id", 1L), newPoint(1, 2))
        )
      )))), getFeatures());
  }

  @Test
  void testDontLimitPointsWithGroup() {
    int x = 5, y = 6;
    putWithGroup(
      1, "layer", Map.of("id", 3), newPoint(x, y), 0, 1, 0
    );
    putWithGroup(
      1, "layer", Map.of("id", 1), newPoint(1, 2), 2, 1, 0
    );
    putWithGroup(
      1, "layer", Map.of("id", 2), newPoint(3, 4), 1, 1, 0
    );
    features.prepare();
    assertEquals(new TreeMap<>(Map.of(
      1L, new TreeMap<>(Map.of(
        "layer", List.of(
          // order reversed because of sort-key,
          new Feature(Map.of("id", 3L), newPoint(x, y)),
          new Feature(Map.of("id", 2L), newPoint(3, 4)),
          new Feature(Map.of("id", 1L), newPoint(1, 2))
        )
      )))), getFeatures());
  }

  @Test
  void testProfileChangesGeometry() {
    features = FeatureGroup.newInMemoryFeatureGroup(TileOrder.TMS, new Profile.NullProfile() {
      @Override
      public List<VectorTile.Feature> postProcessLayerFeatures(String layer, int zoom, List<VectorTile.Feature> items) {
        Collections.reverse(items);
        return items;
      }
    }, config, Stats.inMemory());
    featureWriter = features.writerForThread();
    putWithGroup(
      1, "layer", Map.of("id", 3), newPoint(5, 6), 2, 1, 2
    );
    putWithGroup(
      1, "layer", Map.of("id", 1), newPoint(1, 2), 0, 1, 2
    );
    putWithGroup(
      1, "layer", Map.of("id", 2), newPoint(3, 4), 1, 1, 2
    );
    features.prepare();
    assertEquals(Map.of(
      1L, Map.of(
        "layer", List.of(
          // not sorted by sortKey asc because profile reversed it
          new Feature(Map.of("id", 2L), newPoint(3, 4)),
          new Feature(Map.of("id", 1L), newPoint(1, 2))
        )
      )), getFeatures());
  }

  @Test
  void testHilbertOrdering() {
    features =
      FeatureGroup.newInMemoryFeatureGroup(TileOrder.HILBERT, new Profile.NullProfile() {}, config, Stats.inMemory());
    featureWriter = features.writerForThread();

    // Hilbert tile IDs at zoom level 1:
    // 1 4
    // 2 3

    put(
      1, "layer", Map.of("id", 1), newPoint(0, 0)
    );
    put(
      2, "layer", Map.of("id", 2), newPoint(0, 0)
    );
    put(
      3, "layer", Map.of("id", 3), newPoint(0, 0)
    );
    put(
      4, "layer", Map.of("id", 4), newPoint(0, 0)
    );

    // calls sort()
    var iter = features.iterator();

    var tile = iter.next().tileCoord();
    assertEquals(0, tile.x());
    assertEquals(0, tile.y());
    tile = iter.next().tileCoord();
    assertEquals(0, tile.x());
    assertEquals(1, tile.y());
    tile = iter.next().tileCoord();
    assertEquals(1, tile.x());
    assertEquals(1, tile.y());
    tile = iter.next().tileCoord();
    assertEquals(1, tile.x());
    assertEquals(0, tile.y());
  }

  @Test
  void testTMSOrdering() {
    features =
      FeatureGroup.newInMemoryFeatureGroup(TileOrder.TMS, new Profile.NullProfile() {}, config, Stats.inMemory());
    featureWriter = features.writerForThread();

    // TMS tile IDs at zoom level 1:
    // 2 4
    // 1 3

    put(
      1, "layer", Map.of("id", 1), newPoint(0, 0)
    );
    put(
      2, "layer", Map.of("id", 2), newPoint(0, 0)
    );
    put(
      3, "layer", Map.of("id", 3), newPoint(0, 0)
    );
    put(
      4, "layer", Map.of("id", 4), newPoint(0, 0)
    );

    // calls sort()
    var iter = features.iterator();

    var tile = iter.next().tileCoord();
    assertEquals(0, tile.x());
    assertEquals(1, tile.y());
    tile = iter.next().tileCoord();
    assertEquals(0, tile.x());
    assertEquals(0, tile.y());
    tile = iter.next().tileCoord();
    assertEquals(1, tile.x());
    assertEquals(1, tile.y());
    tile = iter.next().tileCoord();
    assertEquals(1, tile.x());
    assertEquals(0, tile.y());
  }

  @TestFactory
  List<DynamicTest> testEncodeLongKey() {
    List<TileCoord> tiles = List.of(
      TileCoord.ofXYZ(0, 0, 0),
      TileCoord.ofXYZ(0, 0, 7),
      TileCoord.ofXYZ((1 << 7) - 1, (1 << 7) - 1, 7),
      TileCoord.ofXYZ(0, 0, 14),
      TileCoord.ofXYZ((1 << 14) - 1, (1 << 14) - 1, 14),
      // z15 edge cases
      TileCoord.ofXYZ(0, 0, 15),
      TileCoord.ofXYZ((1 << 15) - 1, (1 << 15) - 1, 15),
      TileCoord.ofXYZ(1, 0, 15),
      TileCoord.ofXYZ(0, 1, 15),
      // z16 edge cases
      TileCoord.ofXYZ(0, 0, 16),
      TileCoord.ofXYZ((1 << 16) - 1, (1 << 16) - 1, 16),
      TileCoord.ofXYZ(32768, 32768, 16),
      TileCoord.ofXYZ(1, 0, 16),
      TileCoord.ofXYZ(0, 1, 16),
      TileCoord.ofXYZ((1 << 16) - 1, 0, 16),
      TileCoord.ofXYZ(0, (1 << 16) - 1, 16)
    );
    List<Byte> layers = List.of((byte) 0, (byte) 1, (byte) 255);
    List<Integer> sortKeys = List.of(FeatureGroup.SORT_KEY_MIN, 0, FeatureGroup.SORT_KEY_MAX);
    List<Boolean> hasGroups = List.of(false, true);
    List<DynamicTest> result = new ArrayList<>();
    for (TileCoord tile : tiles) {
      for (byte layer : layers) {
        for (int sortKey : sortKeys) {
          for (boolean hasGroup : hasGroups) {
            long key = FeatureGroup.encodeKey(tile.encoded(), layer, sortKey, hasGroup);
            result.add(dynamicTest(tile + " " + layer + " " + sortKey + " " + hasGroup, () -> {
              assertEquals(tile.encoded(), FeatureGroup.extractTileFromKey(key), "tile");
              assertEquals(layer, FeatureGroup.extractLayerIdFromKey(key), "layer");
              assertEquals(sortKey, FeatureGroup.extractSortKeyFromKey(key), "sortKey");
              assertEquals(hasGroup, FeatureGroup.extractHasGroupFromKey(key), "hasGroup");
            }));
          }
        }
      }
    }
    return result;
  }

  @ParameterizedTest
  @CsvSource({
    "0,0,-2,true,   0,0,-1,false",
    "0,0,1,false,   0,0,2,false",
    "0,0,-1,false,  0,0,1,false",
    "-1,0,-2,false, -1,0,-1,false",
    "-1,0,1,false,  -1,0,2,false",
    "-1,0,-1,false, -1,0,1,false",
    "-1,0,-1,false, -1,0,-1,true",
    "1,0,1,false,   1,0,1,true"
  })
  void testEncodeLongKeyOrdering(
    long tileA, byte layerA, int sortKeyA, boolean hasGroupA,
    long tileB, byte layerB, int sortKeyB, boolean hasGroupB
  ) {
    assertTrue(
      Long.compareUnsigned(
        FeatureGroup.encodeKey(tileA, layerA, sortKeyA, hasGroupA),
        FeatureGroup.encodeKey(tileB, layerB, sortKeyB, hasGroupB)
      ) < 0
    );
  }

  @Test
  void testZ16HighTileIdsSortAfterLowerZooms() {
    // Bug 2 regression: encodeKey sets the sign bit for high z16 tile IDs,
    // which with signed comparison would sort before all z0-z15 tiles.
    TileCoord z0 = TileCoord.ofXYZ(0, 0, 0);
    TileCoord z14 = TileCoord.ofXYZ(8192, 8192, 14);
    TileCoord z15 = TileCoord.ofXYZ(16384, 16384, 15);
    // This z16 tile has an encoded ID > 2^32, which sets the sign bit in encodeKey
    TileCoord z16high = TileCoord.ofXYZ(65535, 65535, 16);

    long keyZ0 = FeatureGroup.encodeKey(z0.encoded(), (byte) 0, 0, false);
    long keyZ14 = FeatureGroup.encodeKey(z14.encoded(), (byte) 0, 0, false);
    long keyZ15 = FeatureGroup.encodeKey(z15.encoded(), (byte) 0, 0, false);
    long keyZ16 = FeatureGroup.encodeKey(z16high.encoded(), (byte) 0, 0, false);

    // z16 high tiles must sort after all lower zoom tiles (unsigned comparison)
    assertTrue(Long.compareUnsigned(keyZ0, keyZ14) < 0, "z0 < z14");
    assertTrue(Long.compareUnsigned(keyZ14, keyZ15) < 0, "z14 < z15");
    assertTrue(Long.compareUnsigned(keyZ15, keyZ16) < 0, "z15 < z16");

    // Verify SortableFeature.compareTo uses unsigned ordering
    var featureZ0 = new SortableFeature(keyZ0, new byte[]{});
    var featureZ16 = new SortableFeature(keyZ16, new byte[]{});
    assertTrue(featureZ0.compareTo(featureZ16) < 0,
      "z0 feature should sort before z16 high feature");
    assertTrue(featureZ16.compareTo(featureZ0) > 0,
      "z16 high feature should sort after z0 feature");
  }

  @Test
  void testZ16HighTileIteratesAfterLowerZoomTiles() {
    // Verify that FeatureGroup iterates z16 high tiles after lower zoom tiles end-to-end.
    TileCoord z0 = TileCoord.ofXYZ(0, 0, 0);
    TileCoord z16high = TileCoord.ofXYZ(50_000, 500, 16);

    // Put z16 first, then z0 — after sorting, z0 should come out first
    putTile(z16high, "layer", Map.of(), newPoint(1, 2));
    putTile(z0, "layer", Map.of(), newPoint(3, 4));
    features.prepare();

    List<TileCoord> tileOrder = new ArrayList<>();
    for (var tile : features) {
      tileOrder.add(tile.tileCoord());
    }
    assertEquals(List.of(z0, z16high), tileOrder,
      "z0 tile must appear before z16 high tile in FeatureGroup iteration order");
  }

  private void putTile(TileCoord tile, String layer, Map<String, Object> attrs, Geometry geom) {
    RenderedFeature feature = new RenderedFeature(
      tile,
      new VectorTile.Feature(layer, id++, VectorTile.encodeGeometry(geom), attrs),
      0,
      Optional.empty()
    );
    featureWriter.accept(features.newRenderedFeatureEncoder().apply(feature));
  }

  @ParameterizedTest(name = "{0}")
  @ArgumentsSource(SameFeatureGroupTestArgs.class)
  void testHasSameContents(String testName, boolean expectSame, PuTileArgs args0, PuTileArgs args1) {
    put(args0);
    put(args1);
    features.prepare();
    var iter = features.iterator();
    var tile0 = iter.next();
    var tile1 = iter.next();
    assertEquals(expectSame, tile0.hasSameContents(tile1));
  }

  @ParameterizedTest(name = "{0}")
  @ArgumentsSource(SameFeatureGroupTestArgs.class)
  void testGenerateContentHash(String testName, boolean expectSame, PuTileArgs args0, PuTileArgs args1)
    throws IOException {
    put(args0);
    put(args1);
    features.prepare();
    var iter = features.iterator();
    var tileHash0 = TileArchiveWriter.generateContentHash(
      Gzip.gzip(iter.next().getVectorTile().encode())
    );
    var tileHash1 = TileArchiveWriter.generateContentHash(
      Gzip.gzip(iter.next().getVectorTile().encode())
    );
    if (expectSame) {
      assertEquals(tileHash0, tileHash1);
    } else {
      assertNotEquals(tileHash0, tileHash1);
    }
  }

  @ParameterizedTest
  @CsvSource({
    "UNKNOWN,0",
    "LINE,2",
    "POLYGON,15",
    "POINT,14"
  })
  void testEncodeDecodeGeometryMetadata(String geomTypeString, int scale) {
    GeometryType geomType = GeometryType.valueOf(geomTypeString);
    byte encoded = FeatureGroup.encodeGeomTypeAndScale(new VectorTile.VectorGeometry(new int[0], geomType, scale));
    assertEquals(geomType, FeatureGroup.decodeGeomType(encoded));
    assertEquals(scale, FeatureGroup.decodeScale(encoded));
  }

  private static class SameFeatureGroupTestArgs implements ArgumentsProvider {

    @Override
    public Stream<? extends Arguments> provideArguments(ExtensionContext context) throws Exception {
      return Stream.of(
        argsOf(
          "same despite diff sort key", true,
          new PuTileArgs(1, 1, "layer", Map.of("id", 1), newPoint(1, 2), 1, true, 2, 3),
          new PuTileArgs(1, 2, "layer", Map.of("id", 1), newPoint(1, 2), 2, true, 2, 3)
        ),
        argsOf(
          "diff when geometry changes", false,
          new PuTileArgs(1, 1, "layer", Map.of("id", 1), newPoint(1, 2), 1, true, 2, 3),
          new PuTileArgs(1, 2, "layer", Map.of("id", 1), newPoint(1, 3), 1, true, 2, 3)
        ),
        argsOf(
          "diff when attrs changes", false,
          new PuTileArgs(1, 1, "layer", Map.of("id", 1), newPoint(1, 2), 1, true, 2, 3),
          new PuTileArgs(1, 2, "layer", Map.of("id", 2), newPoint(1, 2), 1, true, 2, 3)
        ),
        argsOf(
          "diff when layer changes", false,
          new PuTileArgs(1, 1, "layer", Map.of("id", 1), newPoint(1, 2), 1, true, 2, 3),
          new PuTileArgs(1, 2, "layer2", Map.of("id", 1), newPoint(1, 2), 1, true, 2, 3)
        ),
        argsOf(
          "diff when id changes", false,
          new PuTileArgs(1, 1, "layer", Map.of("id", 1), newPoint(1, 2), 1, true, 2, 3),
          new PuTileArgs(2, 2, "layer", Map.of("id", 1), newPoint(1, 2), 1, true, 2, 3)
        )
      );
    }

    private static Arguments argsOf(String testName, boolean expectSame, PuTileArgs args0,
      PuTileArgs args1) {
      return Arguments.of(testName, expectSame, args0, args1);
    }
  }

  private static record PuTileArgs(long id, int tile, String layer, Map<String, Object> attrs, Geometry geom,
    int sortKey, boolean hasGroup, long group, int limit) {}

  @Test
  void testStringEncoderSaveLoad(@TempDir Path dir) {
    var reuseConfig = PlanetilerConfig.from(com.onthegomap.planetiler.config.Arguments.of("reuse_featuredb", "true"));
    var stringsPath = dir.resolve("strings");
    var manifestPath = dir.resolve("manifest");
    var featureDbDir = dir.resolve("feature.db");

    var diskFeatures = FeatureGroup.newDiskBackedFeatureGroup(TileOrder.TMS, featureDbDir,
      new Profile.NullProfile(), reuseConfig, Stats.inMemory());
    var writer = diskFeatures.writerForThread();

    var feature = new RenderedFeature(
      TileCoord.decode(1),
      new VectorTile.Feature("mylayer", 1L, VectorTile.encodeGeometry(newPoint(1, 2)), Map.of("k", "v")),
      0,
      Optional.empty()
    );
    writer.accept(diskFeatures.newRenderedFeatureEncoder().apply(feature));
    diskFeatures.prepare();
    diskFeatures.saveStringEncoders(stringsPath);
    diskFeatures.saveChunkManifest(manifestPath);

    // read back from disk using reuse mode
    var reused = FeatureGroup.newDiskBackedFeatureGroup(TileOrder.TMS, featureDbDir,
      new Profile.NullProfile(), reuseConfig, Stats.inMemory(), true);
    reused.loadStringEncoders(stringsPath);
    reused.initFromManifest(manifestPath);

    var tiles = new ArrayList<FeatureGroup.TileFeatures>();
    reused.forEach(tiles::add);
    assertEquals(1, tiles.size());
    var decoded = VectorTile.decode(tiles.getFirst().getVectorTile().encode());
    assertEquals(1, decoded.size());
    assertEquals("mylayer", decoded.getFirst().layer());
    assertEquals(Map.of("k", "v"), decoded.getFirst().tags());
  }

  @Test
  void testAttributeValuesRoundTrip() {
    Map<String, Object> attrs = new TreeMap<>();
    attrs.put("string", "value");
    attrs.put("empty", "");
    attrs.put("int", 1);
    attrs.put("negative", -1_000_000);
    attrs.put("long", Long.MAX_VALUE);
    attrs.put("float", 1.5f);
    attrs.put("double", 2.25);
    attrs.put("true", true);
    attrs.put("false", false);
    attrs.put("other", List.of(1, 2));
    attrs.put("null", null);
    put(1, "layer", attrs, newPoint(1, 2));
    features.prepare();
    var tile = features.iterator().next().getVectorTile();
    var feature = VectorTile.decode(tile.encode()).getFirst();
    assertEquals(Map.of(
      "string", "value",
      "empty", "",
      "int", 1L,
      "negative", -1_000_000L,
      "long", Long.MAX_VALUE,
      "float", 1.5,
      "double", 2.25,
      "true", true,
      "false", false,
      "other", "[1, 2]"
    ), feature.tags());
  }

  @Test
  void testStringAttributesRoundTrip() {
    List<String> strings = List.of(
      "",
      "caf\u00e9 \u5730\u56f3 \ud83d\uddfa",
      "x".repeat(127),
      "x".repeat(128),
      "\u00e9".repeat(300),
      // bigger than a staging block, so it gets a block of its own
      "x".repeat(StagedFeatures.BLOCK_BYTES + 1)
    );
    for (int i = 0; i < strings.size(); i++) {
      put(i, "layer", Map.of("key", strings.get(i)), newPoint(1, 2));
    }
    // like String.getBytes(UTF_8), unpaired surrogates become "?"
    put(strings.size(), "layer", Map.of("key", "unpaired \ud800"), newPoint(1, 2));
    features.prepare();
    List<String> actual = new ArrayList<>();
    for (var tile : features) {
      actual.add((String) VectorTile.decode(tile.getVectorTile().encode()).getFirst().tags().get("key"));
    }
    List<String> expected = new ArrayList<>(strings);
    expected.add("unpaired ?");
    assertEquals(expected, actual);
  }

  @Test
  void testIdsAndGroupsRoundTripInIdOrder() {
    List<Long> ids = List.of(Long.MIN_VALUE, -1L, 256L, 0L, Long.MAX_VALUE, 255L, 1L, 1L << 40);
    for (long featureId : ids) {
      putWithIdGroupAndSortKey(featureId, 1, "layer", Map.of(), newPoint(1, 2), 0, true, -5, 100);
    }
    features.prepare();
    var decoded = features.iterator().next().getVectorTile().encode();
    List<Long> actualIds = new ArrayList<>();
    for (var feature : VectorTile.decode(decoded)) {
      actualIds.add(feature.id());
    }
    // features that tie on everything else come out in ID order, negative IDs last
    assertEquals(List.of(0L, 1L, 255L, 256L, 1L << 40, Long.MAX_VALUE, Long.MIN_VALUE, -1L), actualIds);
  }
}
