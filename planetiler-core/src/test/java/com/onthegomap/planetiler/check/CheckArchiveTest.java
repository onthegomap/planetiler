package com.onthegomap.planetiler.check;

import static com.onthegomap.planetiler.TestUtils.newMultiPolygon;
import static com.onthegomap.planetiler.TestUtils.newPoint;
import static com.onthegomap.planetiler.TestUtils.newPolygon;
import static com.onthegomap.planetiler.TestUtils.rectangleCoordList;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.common.primitives.Ints;
import com.onthegomap.planetiler.Profile;
import com.onthegomap.planetiler.archive.TileArchiveConfig;
import com.onthegomap.planetiler.archive.TileArchiveMetadata;
import com.onthegomap.planetiler.archive.TileArchives;
import com.onthegomap.planetiler.archive.TileEncodingResult;
import com.onthegomap.planetiler.config.Arguments;
import com.onthegomap.planetiler.config.PlanetilerConfig;
import com.onthegomap.planetiler.geo.TileCoord;
import com.onthegomap.planetiler.util.Gzip;
import com.onthegomap.planetiler.util.LayerAttrStats;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.locationtech.jts.geom.Geometry;
import org.maplibre.mlt.converter.ColumnMappingConfig;
import org.maplibre.mlt.converter.ConversionConfig;
import org.maplibre.mlt.converter.MltConverter;
import org.maplibre.mlt.data.Feature;
import org.maplibre.mlt.data.Layer;
import org.maplibre.mlt.data.MVTFeature;
import org.maplibre.mlt.data.MapboxVectorTile;
import vector_tile.VectorTileProto;

class CheckArchiveTest {
  private static final int[] SQUARE = {9, 200, 200, 26, 20, 0, 0, 20, 19, 0, 15};
  private static final int[] FILL = {9, 127, 127, 26, 8448, 0, 0, 8448, 8447, 0, 15};
  private static final List<LayerAttrStats.VectorLayer> WATER_Z0_TO_1 =
    List.of(new LayerAttrStats.VectorLayer("water", Map.of(), 0, 1));

  @TempDir
  Path tmpDir;

  private static VectorTileProto.Tile.Layer polygons(String layer, int[]... geometries) {
    var result = VectorTileProto.Tile.Layer.newBuilder().setVersion(2).setName(layer);
    for (int[] geometry : geometries) {
      result.addFeatures(VectorTileProto.Tile.Feature.newBuilder()
        .setType(VectorTileProto.Tile.GeomType.POLYGON)
        .addAllGeometry(Ints.asList(geometry)));
    }
    return result.build();
  }

  private static byte[] tile(VectorTileProto.Tile.Layer... layers) {
    return VectorTileProto.Tile.newBuilder().addAllLayers(List.of(layers)).build().toByteArray();
  }

  private static TileEncodingResult encoded(int hilbertId, byte[] tile) throws IOException {
    return new TileEncodingResult(TileCoord.hilbertDecode(hilbertId), Gzip.gzip(tile), OptionalLong.empty());
  }

  private CheckArchive.Result check(String extension, List<LayerAttrStats.VectorLayer> vectorLayers, String extraArgs,
    TileEncodingResult... tiles) throws IOException {
    var config = PlanetilerConfig.from(Arguments.fromArgs(("--maxzoom=1 " + extraArgs).split(" ")));
    var archiveConfig = TileArchiveConfig.from(tmpDir.resolve("archive." + extension).toString());
    try (var archive = TileArchives.newWriter(archiveConfig, config)) {
      archive.initialize();
      try (var writer = archive.newTileWriter()) {
        for (var tile : tiles) {
          writer.write(tile);
        }
      }
      archive.finish(new TileArchiveMetadata(new Profile.NullProfile(), config, vectorLayers));
    }
    return CheckArchive.check(archiveConfig, config, 10);
  }

  private static Map<String, Long> counts(CheckArchive.Result result) {
    return result.findings().counts().entrySet().stream()
      .collect(Collectors.toMap(e -> e.getKey().toString(), Map.Entry::getValue));
  }

  private Map<String, Long> checkPolygon(int... commands) throws IOException {
    var result = check("pmtiles", WATER_Z0_TO_1, "", encoded(0, tile(polygons("water", commands))));
    assertEquals(List.of(), result.archiveProblems());
    return counts(result);
  }

  @ParameterizedTest
  @ValueSource(strings = {"pmtiles", "mbtiles"})
  void testNoProblems(String extension) throws IOException {
    var result = check(extension, WATER_Z0_TO_1, "",
      encoded(0, tile(polygons("water", SQUARE, FILL))), encoded(1, tile(polygons("water", SQUARE))));
    assertEquals(List.of(), result.archiveProblems());
    assertEquals(Map.of(), counts(result));
    assertTrue(result.ok());
    assertEquals(2, result.tiles());
    assertEquals(3, result.polygons());
  }

  @Test
  void testInvalidPolygon() throws IOException {
    // bowtie with one side larger so that it has an area
    assertEquals(Map.of("invalid polygon in water z0", 1L),
      checkPolygon(9, 0, 0, 26, 400, 0, 399, 200, 200, 0, 15));
  }

  @Test
  void testOverlappingPartsAreValid() throws IOException {
    assertEquals(Map.of(),
      checkPolygon(9, 0, 0, 26, 20, 0, 0, 20, 19, 0, 15, 9, 0, 19, 26, 20, 0, 0, 20, 19, 0, 15));
  }

  @Test
  void testPolygonStartsWithHole() throws IOException {
    assertEquals(Map.of("polygon starts with a hole in water z0", 1L),
      checkPolygon(9, 0, 0, 26, 0, 20, 20, 0, 0, 19, 15));
  }

  @Test
  void testRingWithNoArea() throws IOException {
    assertEquals(Map.of("ring with no area in water z0", 1L), checkPolygon(9, 0, 0, 18, 20, 0, 20, 0, 15));
  }

  @Test
  void testBadGeometry() throws IOException {
    assertEquals(Map.of("geometry does not decode in water z0", 1L), checkPolygon(9, 0, 0, 26, 20, 0));
  }

  @Test
  void testBadTiles() throws IOException {
    var notGzipped = new TileEncodingResult(TileCoord.hilbertDecode(0), new byte[]{1, 2, 3}, OptionalLong.empty());
    var result = check("pmtiles", WATER_Z0_TO_1, "", notGzipped, encoded(1, new byte[]{1, 2, 3}));
    assertEquals(Map.of("tile does not decode z0", 1L, "tile does not decode z1", 1L), counts(result));
  }

  @Test
  void testRepeatedLayer() throws IOException {
    var result = check("pmtiles", WATER_Z0_TO_1, "",
      encoded(0, tile(polygons("water", SQUARE), polygons("water", SQUARE))));
    assertEquals(Map.of("layer name used twice in water z0", 1L), counts(result));
  }

  @Test
  void testVectorLayersDontMatchTiles() throws IOException {
    var result = check("pmtiles", List.of(new LayerAttrStats.VectorLayer("water", Map.of(), 1, 1)), "--minzoom=1",
      encoded(0, tile(polygons("water", SQUARE), polygons("land", SQUARE))));
    assertEquals(List.of(
      "metadata says the archive is at z1-1, but its tiles are at z0-0",
      "layer land is missing from vector_layers",
      "vector_layers says water is at z1-1, but its tiles are at z0-0"
    ), result.archiveProblems());
  }

  @Test
  void testNotClustered() throws IOException {
    var result = check("pmtiles", WATER_Z0_TO_1, "",
      encoded(1, tile(polygons("water", SQUARE))), encoded(0, tile(polygons("water", SQUARE, SQUARE))));
    assertTrue(result.archiveProblems().contains("header says the archive is not clustered"));
    assertTrue(result.archiveProblems().contains("tile contents have gaps or are not stored in tile order"));
  }

  private static byte[] mltTile(Geometry... geometries) throws IOException {
    List<Feature> features = new ArrayList<>();
    for (var geometry : geometries) {
      features.add(MVTFeature.builder().index(features.size()).id(features.size()).geometry(geometry)
        .properties(Map.of()).build());
    }
    var tile = new MapboxVectorTile(List.of(new Layer("water", features, 4096)));
    var conversionConfig = ConversionConfig.builder().build();
    var metadata = MltConverter.createTilesetMetadata(tile, conversionConfig, new ColumnMappingConfig(), true);
    return MltConverter.encode(tile, metadata, conversionConfig, null);
  }

  @ParameterizedTest
  @ValueSource(strings = {"pmtiles", "mbtiles"})
  void testMlt(String extension) throws IOException {
    var valid = newPolygon(rectangleCoordList(0, 100), List.of(rectangleCoordList(10, 20).reversed()));
    var bowtie = newPolygon(0, 0, 200, 0, 0, 200, 100, 200, 0, 0);
    var result = check(extension, WATER_Z0_TO_1, "--tile-format=mlt",
      encoded(0, mltTile(newPoint(1, 1), valid, newMultiPolygon(valid, bowtie))),
      encoded(1, new byte[]{1, 2, 3}));
    assertEquals(List.of(), result.archiveProblems());
    assertEquals(Map.of(
      "invalid polygon in water z0", 1L,
      "tile does not decode z1", 1L
    ), counts(result));
    assertEquals(2, result.polygons());
  }
}
