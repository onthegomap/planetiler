package com.onthegomap.planetiler.check;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.common.primitives.Bytes;
import com.onthegomap.planetiler.Profile;
import com.onthegomap.planetiler.VectorTile;
import com.onthegomap.planetiler.archive.TileArchiveConfig;
import com.onthegomap.planetiler.archive.TileArchiveMetadata;
import com.onthegomap.planetiler.archive.TileArchives;
import com.onthegomap.planetiler.archive.TileEncodingResult;
import com.onthegomap.planetiler.config.Arguments;
import com.onthegomap.planetiler.config.PlanetilerConfig;
import com.onthegomap.planetiler.geo.GeometryType;
import com.onthegomap.planetiler.geo.TileCoord;
import com.onthegomap.planetiler.util.Gzip;
import com.onthegomap.planetiler.util.LayerAttrStats;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.io.WKTReader;
import org.maplibre.mlt.converter.ColumnMappingConfig;
import org.maplibre.mlt.converter.ConversionConfig;
import org.maplibre.mlt.converter.MltConverter;
import org.maplibre.mlt.data.Layer;
import org.maplibre.mlt.data.MVTFeature;
import org.maplibre.mlt.data.MapboxVectorTile;

class CheckArchiveTest {
  private static final String SQUARE = "POLYGON((0 0, 2 0, 2 2, 0 2, 0 0))";
  private static final String BOWTIE = "POLYGON((0 0, 4 0, 0 4, 2 4, 0 0))";

  @TempDir
  Path tmpDir;

  private static byte[] mvt(String layer, VectorTile.VectorGeometry geometry) {
    return new VectorTile().addLayerFeatures(layer, List.of(new VectorTile.Feature(layer, 1, geometry, Map.of())))
      .encode();
  }

  private static byte[] mvt(String layer, String wkt) throws Exception {
    return mvt(layer, VectorTile.encodeGeometry(new WKTReader().read(wkt)));
  }

  private static byte[] mlt(String layer, String wkt) throws Exception {
    Geometry geometry = new WKTReader().read(wkt);
    var feature = MVTFeature.builder().index(0).id(1).geometry(geometry).properties(Map.of()).build();
    var tile = new MapboxVectorTile(List.of(new Layer(layer, List.of(feature), VectorTile.EXTENT)));
    var config = ConversionConfig.builder().build();
    var metadata = MltConverter.createTilesetMetadata(tile, config, new ColumnMappingConfig(), true);
    return MltConverter.encode(tile, metadata, config, null);
  }

  private static TileEncodingResult tile(int hilbertId, byte[] bytes) throws Exception {
    return new TileEncodingResult(TileCoord.hilbertDecode(hilbertId), Gzip.gzip(bytes), OptionalLong.empty());
  }

  /** Checks an archive with metadata that says it has a water layer at z0-1. */
  private CheckArchive.Result check(String fileName, String format, TileEncodingResult... tiles) throws Exception {
    var config = PlanetilerConfig.from(Arguments.of("maxzoom", "1", "tile_format", format));
    var output = TileArchiveConfig.from(tmpDir.resolve(fileName).toString());
    try (var archive = TileArchives.newWriter(output, config)) {
      archive.initialize();
      try (var writer = archive.newTileWriter()) {
        for (var tile : tiles) {
          writer.write(tile);
        }
      }
      archive.finish(new TileArchiveMetadata(new Profile.NullProfile(), config,
        List.of(new LayerAttrStats.VectorLayer("water", Map.of(), 0, 1))));
    }
    return CheckArchive.check(output, config, 1);
  }

  private void assertFinds(List<String> expected, String format, TileEncodingResult... tiles) throws Exception {
    var result = check("archive.pmtiles", format, tiles);
    List<String> problems = new ArrayList<>(result.archiveProblems());
    result.findings().counts().keySet().forEach(category -> problems.add(category.toString()));
    assertEquals(expected, problems);
    assertEquals(expected.isEmpty(), result.ok());
  }

  @ParameterizedTest
  @CsvSource({
    "archive.pmtiles, mvt",
    "archive.mbtiles, mvt",
    "archive.pmtiles, mlt",
    "archive.mbtiles, mlt",
  })
  void testFormats(String fileName, String format) throws Exception {
    var good = format.equals("mlt") ? mlt("water", SQUARE) : mvt("water", SQUARE);
    var bad = format.equals("mlt") ? mlt("water", BOWTIE) : mvt("water", BOWTIE);
    var result = check(fileName, format, tile(0, good), tile(1, bad), tile(2, new byte[]{1, 2, 3}));
    assertEquals(List.of(), result.archiveProblems());
    assertEquals("{invalid polygon in water z1=1, tile does not decode z1=1}", result.findings().counts().toString());
    assertEquals(3, result.tiles());
    assertEquals(2, result.polygons());
  }

  @ParameterizedTest
  @ValueSource(strings = {
    SQUARE,
    "POLYGON((0 0, 9 0, 9 9, 0 9, 0 0), (2 2, 2 4, 4 4, 4 2, 2 2))",
    "MULTIPOLYGON(((0 0, 2 0, 2 2, 0 2, 0 0)), ((1 1, 3 1, 3 3, 1 3, 1 1)))", // parts may overlap
    "LINESTRING(0 0, 1 1)",
    "MULTIPOINT(0 0, 1 1)",
  })
  void testValidGeometry(String wkt) throws Exception {
    assertFinds(List.of(), "mvt", tile(0, mvt("water", wkt)));
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
    "invalid polygon           | " + BOWTIE,
    "polygon starts with a hole| POLYGON((0 0, 0 2, 2 2, 2 0, 0 0))",
    "ring with no area         | POLYGON((0 0, 1 1, 2 2, 0 0))",
  })
  void testBadPolygon(String problem, String wkt) throws Exception {
    assertFinds(List.of(problem + " in water z0"), "mvt", tile(0, mvt("water", wkt)));
  }

  @ParameterizedTest
  @CsvSource({
    "POINT, 9 1", // ends too early
    "POINT, 9 1 1 9 1 1", // more commands after the points
    "LINE, 9 4 4", // no LineTo
    "LINE, 17 4 4 4 4 10 0 16", // MoveTo with 2 points
    "LINE, 9 4 4 18 0 16", // ends too early
    "LINE, 9 4 4 2", // LineTo with no points
    "LINE, 9 4 4 10 0 16 15", // ClosePath in a line
    "POLYGON, 9 0 0 18 20 0 0 20", // no ClosePath
    "POLYGON, 9 0 0 10 20 0 15", // 2 points
    "POLYGON, 9 0 0 18 20 0 0 20 23", // 2 ClosePaths
    "POLYGON, 12 0 0", // unknown command
    "UNKNOWN, 9 1 1",
  })
  void testBadGeometry(GeometryType type, String commands) throws Exception {
    int[] geometry = Stream.of(commands.split(" ")).mapToInt(Integer::parseInt).toArray();
    assertFinds(List.of("geometry does not decode in water z0"), "mvt",
      tile(0, mvt("water", new VectorTile.VectorGeometry(geometry, type, 0))));
  }

  @Test
  void testRepeatedLayer() throws Exception {
    var water = mvt("water", SQUARE);
    // concatenated protobuf messages merge their repeated fields
    assertFinds(List.of("layer name used twice in water z0"), "mvt", tile(0, Bytes.concat(water, water)));
  }

  @Test
  void testMetadataDoesntMatchTiles() throws Exception {
    var tile = Bytes.concat(mvt("water", SQUARE), mvt("land", SQUARE));
    assertFinds(List.of(
      "metadata says the archive is at z0-1, but its tiles are at z2-2",
      "layer land is missing from vector_layers",
      "vector_layers says water is at z0-1, but its tiles are at z2-2"
    ), "mvt", tile(5, tile));
  }

  @Test
  void testNotClustered() throws Exception {
    var result = check("archive.pmtiles", "mvt", tile(1, mvt("water", SQUARE)), tile(0, mvt("water", "POINT(0 0)")));
    assertTrue(result.archiveProblems().contains("header says the archive is not clustered"));
  }

  @Test
  void testKeepsLowestZoomExample() throws Exception {
    var bad = mvt("water", BOWTIE);
    var examples = check("archive.mbtiles", "mvt", tile(3, bad), tile(0, bad), tile(2, bad)).findings().examples();
    assertEquals(1, examples.size());
    assertTrue(examples.getFirst().toString().startsWith("invalid polygon in water 0/0/0 at "),
      examples.getFirst().toString());
  }
}
