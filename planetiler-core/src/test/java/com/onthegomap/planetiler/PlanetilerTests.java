package com.onthegomap.planetiler;

import static com.onthegomap.planetiler.TestUtils.*;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import com.fasterxml.jackson.dataformat.csv.CsvSchema;
import com.onthegomap.planetiler.archive.ReadableTileArchive;
import com.onthegomap.planetiler.archive.TileArchiveConfig;
import com.onthegomap.planetiler.archive.TileArchiveMetadata;
import com.onthegomap.planetiler.archive.TileArchiveWriter;
import com.onthegomap.planetiler.archive.TileCompression;
import com.onthegomap.planetiler.archive.TileFormat;
import com.onthegomap.planetiler.collection.FeatureGroup;
import com.onthegomap.planetiler.collection.LongLongMap;
import com.onthegomap.planetiler.collection.LongLongMultimap;
import com.onthegomap.planetiler.config.ArgumentHelp;
import com.onthegomap.planetiler.config.Arguments;
import com.onthegomap.planetiler.config.Bounds;
import com.onthegomap.planetiler.config.PlanetilerConfig;
import com.onthegomap.planetiler.files.ReadableFilesArchive;
import com.onthegomap.planetiler.geo.GeoUtils;
import com.onthegomap.planetiler.geo.GeometryException;
import com.onthegomap.planetiler.geo.SimplifyMethod;
import com.onthegomap.planetiler.geo.TileCoord;
import com.onthegomap.planetiler.geo.TileOrder;
import com.onthegomap.planetiler.mbtiles.Mbtiles;
import com.onthegomap.planetiler.pmtiles.ReadablePmtiles;
import com.onthegomap.planetiler.pmtiles.WriteablePmtiles;
import com.onthegomap.planetiler.reader.FileFormatException;
import com.onthegomap.planetiler.reader.ShapefileOptions;
import com.onthegomap.planetiler.reader.SimpleFeature;
import com.onthegomap.planetiler.reader.SimpleReader;
import com.onthegomap.planetiler.reader.SourceFeature;
import com.onthegomap.planetiler.reader.SourceFeatureProcessor;
import com.onthegomap.planetiler.reader.osm.OsmBlockSource;
import com.onthegomap.planetiler.reader.osm.OsmElement;
import com.onthegomap.planetiler.reader.osm.OsmInputFile;
import com.onthegomap.planetiler.reader.osm.OsmReader;
import com.onthegomap.planetiler.reader.osm.OsmRelationInfo;
import com.onthegomap.planetiler.reader.remote.CachedRangeFile;
import com.onthegomap.planetiler.stats.Stats;
import com.onthegomap.planetiler.stream.InMemoryStreamArchive;
import com.onthegomap.planetiler.util.BuildInfo;
import com.onthegomap.planetiler.util.FileUtils;
import com.onthegomap.planetiler.util.FunctionThatThrows;
import com.onthegomap.planetiler.util.Gzip;
import com.onthegomap.planetiler.util.OvertureStac;
import com.onthegomap.planetiler.util.StubDownloader;
import com.onthegomap.planetiler.util.TileSizeStats;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.DoubleStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryCollection;
import org.locationtech.jts.geom.MultiPolygon;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.io.InputStreamInStream;
import org.locationtech.jts.io.WKBReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * In-memory tests with fake data and profiles to ensure all features work end-to-end.
 */
@Slow
class PlanetilerTests {

  private static final Logger LOGGER = LoggerFactory.getLogger(PlanetilerTests.class);

  private static final String TEST_PROFILE_NAME = "test name";
  private static final String TEST_PROFILE_DESCRIPTION = "test description";
  private static final String TEST_PROFILE_ATTRIBUTION = "test attribution";
  private static final String TEST_PROFILE_VERSION = "test version";
  private static final int Z16_TILES = 1 << 16;
  private static final double Z16_WIDTH = 1d / Z16_TILES;
  private static final int Z15_TILES = 1 << 15;
  private static final double Z15_WIDTH = 1d / Z15_TILES;
  private static final int Z14_TILES = 1 << 14;
  private static final double Z14_WIDTH = 1d / Z14_TILES;
  private static final int Z13_TILES = 1 << 13;
  private static final double Z13_WIDTH = 1d / Z13_TILES;
  private static final int Z12_TILES = 1 << 12;
  private static final double Z12_WIDTH = 1d / Z12_TILES;
  private static final int Z11_TILES = 1 << 11;
  private static final double Z11_WIDTH = 1d / Z11_TILES;
  private static final int Z4_TILES = 1 << 4;
  private static final Polygon WORLD_POLYGON = newPolygon(
    worldCoordinateList(
      Z14_WIDTH / 2, Z14_WIDTH / 2,
      1 - Z14_WIDTH / 2, Z14_WIDTH / 2,
      1 - Z14_WIDTH / 2, 1 - Z14_WIDTH / 2,
      Z14_WIDTH / 2, 1 - Z14_WIDTH / 2,
      Z14_WIDTH / 2, Z14_WIDTH / 2
    ),
    List.of()
  );
  private final Stats stats = Stats.inMemory();

  @TempDir
  Path tempDir;

  private static <T extends OsmElement> T with(T elem, Consumer<T> fn) {
    fn.accept(elem);
    return elem;
  }

  private <F extends SourceFeature> void processReaderFeatures(FeatureGroup featureGroup, Profile profile,
    PlanetilerConfig config, List<F> features) {
    SourceFeatureProcessor.processFiles(
      "test",
      List.of(Path.of("mock-path")), path -> new SimpleReader<F>("test") {
        @Override
        public long getFeatureCount() {
          return features.size();
        }

        @Override
        public void readFeatures(Consumer<F> next) {
          features.forEach(next);
        }

        @Override
        public void close() { /* pass */ }
      }, featureGroup, config, profile, stats
    );
  }

  private void processOsmFeatures(FeatureGroup featureGroup, Profile profile, PlanetilerConfig config,
    List<? extends OsmElement> osmElements) throws IOException {
    OsmBlockSource elems = next -> {
      // process the same order they come in from an OSM file
      next.accept(OsmBlockSource.Block.of(osmElements.stream().filter(e -> e instanceof OsmElement.Other).toList()));
      next.accept(OsmBlockSource.Block.of(osmElements.stream().filter(e -> e instanceof OsmElement.Node).toList()));
      next.accept(OsmBlockSource.Block.of(osmElements.stream().filter(e -> e instanceof OsmElement.Way).toList()));
      next.accept(OsmBlockSource.Block.of(osmElements.stream().filter(e -> e instanceof OsmElement.Relation).toList()));
    };
    var nodeMap = LongLongMap.newInMemory();
    var multipolygons = LongLongMultimap.newInMemoryReplaceableMultimap();
    try (var reader = new OsmReader("osm", () -> elems, nodeMap, multipolygons, profile, Stats.inMemory())) {
      reader.pass1(config);
      reader.pass2(featureGroup, config);
    }
  }

  private PlanetilerResults run(
    Map<String, String> args,
    Runner runner,
    Profile profile
  ) throws Exception {
    PlanetilerConfig config = PlanetilerConfig.from(Arguments.of(args));
    FeatureGroup featureGroup = FeatureGroup.newInMemoryFeatureGroup(TileOrder.TMS, profile, config, stats);
    runner.run(featureGroup, profile, config);
    featureGroup.prepare();
    try (Mbtiles db = Mbtiles.newInMemoryDatabase(config.arguments())) {
      TileArchiveWriter.writeOutput(featureGroup, db, () -> 0L, new TileArchiveMetadata(profile, config),
        null, config, stats);
      TestUtils.assertPassesArchiveCheck(db);
      var tileMap = TestUtils.getTileMap(db);
      tileMap.values().forEach(fs -> fs.forEach(f -> f.geometry().validate()));
      int tileDataCount = db.compactDb() ? TestUtils.getTilesDataCount(db) : 0;
      return new PlanetilerResults(tileMap, db.metadata().toMap(), tileDataCount);
    }
  }

  private PlanetilerResults runWithReaderFeatures(
    Map<String, String> args,
    List<SimpleFeature> features,
    BiConsumer<SourceFeature, FeatureCollector> profileFunction
  ) throws Exception {
    return run(
      args,
      (featureGroup, profile, config) -> processReaderFeatures(featureGroup, profile, config, features),
      TestProfile.processSourceFeatures(profileFunction)
    );
  }

  private PlanetilerResults runWithReaderFeatures(
    Map<String, String> args,
    List<SimpleFeature> features,
    BiConsumer<SourceFeature, FeatureCollector> profileFunction,
    LayerPostprocessFunction postProcess
  ) throws Exception {
    return run(
      args,
      (featureGroup, profile, config) -> processReaderFeatures(featureGroup, profile, config, features),
      new TestProfile(profileFunction, a -> null, postProcess)
    );
  }

  private PlanetilerResults runWithReaderFeaturesProfile(
    Map<String, String> args,
    List<SimpleFeature> features,
    Profile profileToUse
  ) throws Exception {
    return run(
      args,
      (featureGroup, profile, config) -> processReaderFeatures(featureGroup, profile, config, features),
      profileToUse
    );
  }


  private PlanetilerResults runWithOsmElements(
    Map<String, String> args,
    List<OsmElement> features,
    Profile profileToUse
  ) throws Exception {
    return run(
      args,
      (featureGroup, profile, config) -> processOsmFeatures(featureGroup, profile, config, features),
      profileToUse
    );
  }

  private PlanetilerResults runWithOsmElements(
    Map<String, String> args,
    List<OsmElement> features,
    Function<OsmElement.Relation, List<OsmRelationInfo>> preprocessOsmRelation,
    BiConsumer<SourceFeature, FeatureCollector> profileFunction
  ) throws Exception {
    return run(
      args,
      (featureGroup, profile, config) -> processOsmFeatures(featureGroup, profile, config, features),
      new TestProfile(profileFunction, preprocessOsmRelation, (a, b, c) -> c)
    );
  }

  private static SimpleFeature newReaderFeature(Geometry geometry, Map<String, Object> attrs) {
    return SimpleFeature.create(geometry, attrs);
  }

  @Test
  void testMetadataButNoPoints() throws Exception {
    var results = runWithReaderFeatures(
      Map.of("threads", "1"),
      List.of(),
      (sourceFeature, features) -> {
      }
    );
    assertEquals(Map.of(), results.tiles);
    assertSubmap(Map.of(
      "name", TEST_PROFILE_NAME,
      "description", TEST_PROFILE_DESCRIPTION,
      "attribution", TEST_PROFILE_ATTRIBUTION,
      "version", TEST_PROFILE_VERSION,
      "type", "baselayer",
      "format", "pbf",
      "minzoom", "0",
      "maxzoom", "14",
      "center", "0,0",
      "bounds", "-180,-85.05113,180,85.05113"
    ), results.metadata);
    assertSubmap(Map.of(
      "planetiler:version", BuildInfo.get().version()
    ), results.metadata);
    assertSameJson(
      "[]",
      results.metadata.get("vector_layers")
    );
  }

  @Test
  void testOverrideMetadata() throws Exception {
    var results = runWithReaderFeatures(
      Map.of(
        "archive_name", "override_name",
        "archive_description", "override_description",
        "archive_attribution", "override_attribution",
        "archive_version", "override_version",
        "archive_type", "override_type"
      ),
      List.of(),
      (sourceFeature, features) -> {
      }
    );
    assertEquals(Map.of(), results.tiles);
    assertSubmap(Map.of(
      "name", "override_name",
      "description", "override_description",
      "attribution", "override_attribution",
      "version", "override_version",
      "type", "override_type"
    ), results.metadata);
  }

  @ParameterizedTest
  @CsvSource({
    "false, mvt",
    "true, mvt",
    "false, mlt",
    "true, mlt",
  })
  void testSinglePoint(boolean anyGeom, String tileType) throws Exception {
    double x = 0.5 + Z15_WIDTH / 4;
    double y = 0.5 + Z15_WIDTH / 4;
    double lat = GeoUtils.getWorldLat(y);
    double lng = GeoUtils.getWorldLon(x);

    var results = runWithReaderFeatures(
      Map.of("threads", "1", "maxzoom", "16", "tile-format", tileType),
      List.of(
        newReaderFeature(newPoint(lng, lat), Map.of(
          "attr", "value"
        ))
      ),
      (in, features) -> (anyGeom ? features.anyGeometry("layer") : features.point("layer"))
        .setZoomRange(13, 16)
        .setAttr("name", "name value")
        .inheritAttrFromSource("attr")
    );

    assertSubmap(Map.of(
      TileCoord.ofXYZ(Z16_TILES / 2, Z16_TILES / 2, 16), List.of(
        feature(newPoint(128, 128), Map.of(
          "attr", "value",
          "name", "name value"
        ))
      ),
      TileCoord.ofXYZ(Z15_TILES / 2, Z15_TILES / 2, 15), List.of(
        feature(newPoint(64, 64), Map.of(
          "attr", "value",
          "name", "name value"
        ))
      ),
      TileCoord.ofXYZ(Z14_TILES / 2, Z14_TILES / 2, 14), List.of(
        feature(newPoint(32, 32), Map.of(
          "attr", "value",
          "name", "name value"
        ))
      ),
      TileCoord.ofXYZ(Z13_TILES / 2, Z13_TILES / 2, 13), List.of(
        feature(newPoint(16, 16), Map.of(
          "attr", "value",
          "name", "name value"
        ))
      )
    ), results.tiles);
    assertSameJson(
      """
        [
          {"id": "layer", "fields": {"name": "String", "attr": "String"}, "minzoom": 13, "maxzoom": 16}
        ]
        """,
      results.metadata.get("vector_layers")
    );
  }

  @Test
  void testAttributeTypeCoercion() throws Exception {
    double x = 0.5 + Z14_WIDTH / 4;
    double y = 0.5 + Z14_WIDTH / 4;
    double lat = GeoUtils.getWorldLat(y);
    double lng = GeoUtils.getWorldLon(x);

    var results = runWithReaderFeatures(
      Map.of("threads", "1", "maxzoom", "15", "tile-format", "mlt"),
      List.of(
        newReaderFeature(newPoint(lng, lat), Map.of(
          "attr", "string"
        )),
        newReaderFeature(newPoint(lng, lat), Map.of(
          "attr", 1
        )),
        newReaderFeature(newPoint(lng, lat), Map.of(
          "attr", 1.5
        )),
        newReaderFeature(newPoint(lng, lat), Map.of(
          "attr", true
        ))
      ),
      (in, features) -> features.point("layer")
        .setZoomRange(15, 15)
        .inheritAttrFromSource("attr")
    );

    assertListsContainSameElements(List.of(
      feature("layer", newPoint(128, 128), Map.of(
        "attr", "string"
      )),
      feature("layer", newPoint(128, 128), Map.of(
        "attr", "1"
      )),
      feature("layer", newPoint(128, 128), Map.of(
        "attr", "1.5"
      )),
      feature("layer", newPoint(128, 128), Map.of(
        "attr", "true"
      ))
    ), results.tiles.get(TileCoord.ofXYZ(Z15_TILES / 2, Z15_TILES / 2, 15)));
    assertSameJson(
      """
        [
          {"id": "layer", "fields": {"attr": "String"}, "minzoom": 15, "maxzoom": 15}
        ]
        """,
      results.metadata.get("vector_layers")
    );
  }

  @Test
  void testMultiPoint() throws Exception {
    double x1 = 0.5 + Z14_WIDTH / 2;
    double y1 = 0.5 + Z14_WIDTH / 2;
    double x2 = x1 + Z13_WIDTH / 256d;
    double y2 = y1 + Z13_WIDTH / 256d;
    double lat1 = GeoUtils.getWorldLat(y1);
    double lng1 = GeoUtils.getWorldLon(x1);
    double lat2 = GeoUtils.getWorldLat(y2);
    double lng2 = GeoUtils.getWorldLon(x2);

    var results = runWithReaderFeatures(
      Map.of("threads", "1"),
      List.of(
        newReaderFeature(newMultiPoint(
          newPoint(lng1, lat1),
          newPoint(lng2, lat2)
        ), Map.of(
          "attr", "value"
        ))
      ),
      (in, features) -> features.point("layer")
        .setZoomRange(13, 14)
        .setAttr("name", "name value")
        .inheritAttrFromSource("attr")
    );

    assertSubmap(Map.of(
      TileCoord.ofXYZ(Z14_TILES / 2, Z14_TILES / 2, 14), List.of(
        feature(newMultiPoint(
          newPoint(128, 128),
          newPoint(130, 130)
        ), Map.of(
          "attr", "value",
          "name", "name value"
        ))
      ),
      TileCoord.ofXYZ(Z13_TILES / 2, Z13_TILES / 2, 13), List.of(
        feature(newMultiPoint(
          newPoint(64, 64),
          newPoint(65, 65)
        ), Map.of(
          "attr", "value",
          "name", "name value"
        ))
      )
    ), results.tiles);
  }

  static Stream<org.junit.jupiter.params.provider.Arguments> pointCollections() {
    double x1 = 0.5 + Z14_WIDTH / 2;
    double y1 = 0.5 + Z14_WIDTH / 2;
    double x2 = x1 + Z13_WIDTH / 256d;
    double y2 = y1 + Z13_WIDTH / 256d;
    double lat1 = GeoUtils.getWorldLat(y1);
    double lng1 = GeoUtils.getWorldLon(x1);
    double lat2 = GeoUtils.getWorldLat(y2);
    double lng2 = GeoUtils.getWorldLon(x2);

    return Stream.of(
      // one collection with several points
      org.junit.jupiter.params.provider.Arguments.of(List.of(
        newReaderFeature(GeoUtils.JTS_FACTORY.createGeometryCollection(Set.of(
          newPoint(lng1, lat1),
          newPoint(lng2, lat2)
        ).toArray(Geometry[]::new)), Map.of(
          "attr", "value"
        ))
      )),
      // nested collections, i.e. several collection, each with one point, in one collection
      org.junit.jupiter.params.provider.Arguments.of(List.of(
        newReaderFeature(GeoUtils.JTS_FACTORY.createGeometryCollection(Set.of(
          GeoUtils.JTS_FACTORY.createGeometryCollection(Set.of(newPoint(lng1, lat1)).toArray(Geometry[]::new)),
          GeoUtils.JTS_FACTORY.createGeometryCollection(Set.of(newPoint(lng2, lat2)).toArray(Geometry[]::new))
        ).toArray(Geometry[]::new)), Map.of(
          "attr", "value"
        ))
      ))
    );
  }

  // note: Same as testMultiPoint() but we get list of points in the result, not one multipoint
  @ParameterizedTest
  @MethodSource("pointCollections")
  void testPointCollection(List<SimpleFeature> points) throws Exception {
    var results = runWithReaderFeatures(
      Map.of("threads", "1"),
      points,
      (in, features) -> features.point("layer")
        .setZoomRange(13, 14)
        .setAttr("name", "name value")
        .inheritAttrFromSource("attr")
    );

    assertSubmap(Map.of(
      TileCoord.ofXYZ(Z14_TILES / 2, Z14_TILES / 2, 14), List.of(
        feature(newPoint(128, 128), Map.of(
          "attr", "value",
          "name", "name value"
        )),
        feature(newPoint(130, 130), Map.of(
          "attr", "value",
          "name", "name value"
        ))
      ),
      TileCoord.ofXYZ(Z13_TILES / 2, Z13_TILES / 2, 13), List.of(
        feature(newPoint(64, 64), Map.of(
          "attr", "value",
          "name", "name value"
        )),
        feature(newPoint(65, 65), Map.of(
          "attr", "value",
          "name", "name value"
        ))
      )
    ), results.tiles);
  }

  @Test
  void testLabelGridLimit() throws Exception {
    double y = 0.5 + Z14_WIDTH / 2;
    double lat = GeoUtils.getWorldLat(y);

    double x1 = 0.5 + Z14_WIDTH / 4;
    double lng1 = GeoUtils.getWorldLon(x1);
    double lng2 = GeoUtils.getWorldLon(x1 + Z14_WIDTH * 10d / 256);
    double lng3 = GeoUtils.getWorldLon(x1 + Z14_WIDTH * 20d / 256);

    var results = runWithReaderFeatures(
      Map.of("threads", "1"),
      List.of(
        newReaderFeature(newPoint(lng1, lat), Map.of("rank", "1")),
        newReaderFeature(newPoint(lng2, lat), Map.of("rank", "2")),
        newReaderFeature(newPoint(lng3, lat), Map.of("rank", "3"))
      ),
      (in, features) -> features.point("layer")
        .setZoomRange(13, 14)
        .inheritAttrFromSource("rank")
        .setSortKey(Integer.parseInt(in.getTag("rank").toString()))
        .setPointLabelGridSizeAndLimit(13, 128, 2)
        .setBufferPixels(128)
    );

    assertSubmap(Map.of(
      TileCoord.ofXYZ(Z14_TILES / 2, Z14_TILES / 2, 14), List.of(
        feature(newPoint(64, 128), Map.of("rank", "1")),
        feature(newPoint(74, 128), Map.of("rank", "2")),
        feature(newPoint(84, 128), Map.of("rank", "3"))
      ),
      TileCoord.ofXYZ(Z13_TILES / 2, Z13_TILES / 2, 13), List.of(
        // omit rank=3 due to label grid size
        feature(newPoint(32, 64), Map.of("rank", "1")),
        feature(newPoint(37, 64), Map.of("rank", "2"))
      )
    ), results.tiles);
  }


  @Test
  void testMinSize() throws Exception {
    double x = 0.5 + Z14_WIDTH / 4;
    double y = 0.5 + Z14_WIDTH / 4;
    double lat = GeoUtils.getWorldLat(y);
    double lng = GeoUtils.getWorldLon(x);
    double delta = 5e-5;

    var results = runWithReaderFeatures(
      Map.of("threads", "1", "maxzoom", "15"),
      List.of(
        newReaderFeature(newPoint(lng, lat), Map.of(
          "type", "point"
        )),
        newReaderFeature(rectangle(lng - delta, lat - delta, lng + delta, lat + delta), Map.of(
          "type", "poly"
        )),
        newReaderFeature(newLineString(lng - delta, lat, lng + delta, lat), Map.of(
          "type", "line"
        ))
      ),
      (in, features) -> features.centroid("layer")
        .setZoomRange(13, 15)
        .setMinPixelSizeAtAllZooms(1)
        .inheritAttrFromSource("type")
    );

    assertEquals(Map.of(
      TileCoord.ofXYZ(Z15_TILES / 2, Z15_TILES / 2, 15), List.of(
        feature(newPoint(128, 128), Map.of("type", "line")),
        feature(newPoint(128, 128), Map.of("type", "poly"))
      // omit point when min size is set
      ),
      TileCoord.ofXYZ(Z14_TILES / 2, Z14_TILES / 2, 14), List.of(
        feature(newPoint(64, 64), Map.of("type", "line")),
        feature(newPoint(64, 64), Map.of("type", "poly"))
      ) // features are too small at z13
    ), results.tiles);
  }

  @ParameterizedTest
  @CsvSource({
    "false,RETAIN_IMPORTANT_POINTS",
    "false,RETAIN_EFFECTIVE_AREAS",
    "false,RETAIN_WEIGHTED_EFFECTIVE_AREAS",
    "true,RETAIN_IMPORTANT_POINTS",
  })
  void testLineString(boolean anyGeom, SimplifyMethod simplifyStrategy) throws Exception {
    double x1 = 0.5 + Z14_WIDTH / 2;
    double y1 = 0.5 + Z14_WIDTH / 2;
    double x2 = x1 + Z14_WIDTH;
    double y2 = y1 + Z14_WIDTH;
    double ymid = (y1 + y2) / 2;
    double xmid = (x1 + x2) / 2;
    double lat1 = GeoUtils.getWorldLat(y1);
    double lng1 = GeoUtils.getWorldLon(x1);
    double latMid = GeoUtils.getWorldLat(ymid);
    double lngMid = GeoUtils.getWorldLon(xmid);
    double lat2 = GeoUtils.getWorldLat(y2);
    double lng2 = GeoUtils.getWorldLon(x2);

    var results = runWithReaderFeatures(
      Map.of("threads", "1"),
      List.of(
        newReaderFeature(newLineString(lng1, lat1, lngMid, latMid, lng2, lat2), Map.of(
          "attr", "value"
        ))
      ),
      (in, features) -> (anyGeom ? features.anyGeometry("layer") : features.line("layer"))
        .setZoomRange(13, 14)
        .setPixelTolerance(1)
        .setSimplifyMethod(simplifyStrategy)
        .setBufferPixels(4)
    );

    assertSubmap(Map.of(
      TileCoord.ofXYZ(Z14_TILES / 2, Z14_TILES / 2, 14), List.of(
        feature(newLineString(128, 128, 260, 260), Map.of())
      ),
      TileCoord.ofXYZ(Z14_TILES / 2 + 1, Z14_TILES / 2 + 1, 14), List.of(
        feature(newLineString(-4, -4, 128, 128), Map.of())
      ),
      TileCoord.ofXYZ(Z13_TILES / 2, Z13_TILES / 2, 13), List.of(
        feature(newLineString(64, 64, 192, 192), Map.of())
      )
    ), results.tiles);
  }

  @Test
  void testPartialLine() throws Exception {
    double x1 = 0.5 + Z14_WIDTH / 2;
    double y1 = 0.5 + Z14_WIDTH / 2;
    double x2 = x1 + Z14_WIDTH;
    double y2 = y1 + Z14_WIDTH;
    double lat1 = GeoUtils.getWorldLat(y1);
    double lng1 = GeoUtils.getWorldLon(x1);
    double lat2 = GeoUtils.getWorldLat(y2);
    double lng2 = GeoUtils.getWorldLon(x2);

    var results = runWithReaderFeatures(
      Map.of("threads", "1"),
      List.of(
        newReaderFeature(newLineString(lng1, lat1, lng2, lat2), Map.of(
          "attr", "value"
        ))
      ),
      (in, features) -> features.partialLine("layer", 0, 0.5)
        .setZoomRange(13, 14)
        .setBufferPixels(4)
    );

    assertSubmap(Map.of(
      TileCoord.ofXYZ(Z14_TILES / 2, Z14_TILES / 2, 14), List.of(
        feature(newLineString(128, 128, 256, 256), Map.of())
      ),
      TileCoord.ofXYZ(Z14_TILES / 2 + 1, Z14_TILES / 2 + 1, 14), List.of(
        feature(newLineString(-4, -4, 0, 0), Map.of())
      ),
      TileCoord.ofXYZ(Z13_TILES / 2, Z13_TILES / 2, 13), List.of(
        feature(newLineString(64, 64, 128, 128), Map.of())
      )
    ), results.tiles);
  }

  @Test
  void testLineWithPartialAttr() throws Exception {
    double x1 = 0.5 + Z14_WIDTH / 2;
    double y1 = 0.5 + Z14_WIDTH / 2;
    double x2 = x1 + Z14_WIDTH;
    double y2 = y1 + Z14_WIDTH;
    double lat1 = GeoUtils.getWorldLat(y1);
    double lng1 = GeoUtils.getWorldLon(x1);
    double lat2 = GeoUtils.getWorldLat(y2);
    double lng2 = GeoUtils.getWorldLon(x2);

    var results = runWithReaderFeatures(
      Map.of("threads", "1"),
      List.of(
        newReaderFeature(newLineString(lng1, lat1, lng2, lat2), Map.of(
          "attr", "value"
        ))
      ),
      (in, features) -> features.line("layer")
        .linearRange(0, 0.25).setAttrWithMinzoom("k", "v", 14)
        .entireLine()
        .setZoomRange(13, 14)
        .setBufferPixels(4)
    );

    assertSubmap(Map.of(
      TileCoord.ofXYZ(Z14_TILES / 2, Z14_TILES / 2, 14), List.of(
        feature(newLineString(192, 192, 260, 260), Map.of()),
        feature(newLineString(128, 128, 192, 192), Map.of("k", "v"))
      ),
      TileCoord.ofXYZ(Z14_TILES / 2 + 1, Z14_TILES / 2 + 1, 14), List.of(
        feature(newLineString(-4, -4, 128, 128), Map.of())
      ),
      TileCoord.ofXYZ(Z13_TILES / 2, Z13_TILES / 2, 13), List.of(
        feature(newLineString(64, 64, 192, 192), Map.of())
      )
    ), results.tiles);
  }

  @Test
  void testLineStringDegenerateWhenUnscaled() throws Exception {
    double x1 = 0.5 + Z12_WIDTH / 2;
    double y1 = 0.5 + Z12_WIDTH / 2;
    double x2 = x1 + Z12_WIDTH / 4096 / 3;
    double y2 = y1 + Z12_WIDTH / 4096 / 3;
    double lat1 = GeoUtils.getWorldLat(y1);
    double lng1 = GeoUtils.getWorldLon(x1);
    double lat2 = GeoUtils.getWorldLat(y2);
    double lng2 = GeoUtils.getWorldLon(x2);

    var results = runWithReaderFeatures(
      Map.of("threads", "1"),
      List.of(
        newReaderFeature(newLineString(lng1, lat1, lng2, lat2), Map.of(
          "attr", "value"
        ))
      ),
      (in, features) -> features.line("layer")
        .setZoomRange(12, 12)
        .setMinPixelSize(0)
        .setBufferPixels(4)
    );

    assertSubmap(Map.of(), results.tiles);
  }

  @Test
  void testNumPointsAttr() throws Exception {
    double x1 = 0.5 + Z14_WIDTH / 2;
    double y1 = 0.5 + Z14_WIDTH / 2 - Z14_WIDTH / 2;
    double x2 = x1 + Z14_WIDTH;
    double y2 = y1 + Z14_WIDTH + Z14_WIDTH / 2;
    double x3 = x2 + Z14_WIDTH;
    double y3 = y2 + Z14_WIDTH;
    double lat1 = GeoUtils.getWorldLat(y1);
    double lng1 = GeoUtils.getWorldLon(x1);
    double lat2 = GeoUtils.getWorldLat(y2);
    double lng2 = GeoUtils.getWorldLon(x2);
    double lat3 = GeoUtils.getWorldLat(y3);
    double lng3 = GeoUtils.getWorldLon(x3);

    var results = runWithReaderFeatures(
      Map.of("threads", "1"),
      List.of(
        newReaderFeature(newLineString(lng1, lat1, lng2, lat2, lng3, lat3), Map.of(
          "attr", "value"
        ))
      ),
      (in, features) -> features.line("layer")
        .setZoomRange(13, 14)
        .setBufferPixels(4)
        .setNumPointsAttr("_numpoints")
    );

    assertSubmap(Map.of(
      TileCoord.ofXYZ(Z14_TILES / 2 + 2, Z14_TILES / 2 + 2, 14), List.of(
        feature(newLineString(-4, -4, 128, 128), Map.of(
          "_numpoints", 3L
        ))
      )
    ), results.tiles);
  }

  static Stream<org.junit.jupiter.params.provider.Arguments> lineCollections() {
    double x1 = 0.5 + Z14_WIDTH / 2;
    double y1 = 0.5 + Z14_WIDTH / 2;
    double x2 = x1 + Z14_WIDTH;
    double y2 = y1 + Z14_WIDTH;
    double lat1 = GeoUtils.getWorldLat(y1);
    double lng1 = GeoUtils.getWorldLon(x1);
    double lat2 = GeoUtils.getWorldLat(y2);
    double lng2 = GeoUtils.getWorldLon(x2);

    return Stream.of(
      // simple multiline
      org.junit.jupiter.params.provider.Arguments.of(List.of(
        newReaderFeature(newMultiLineString(
          newLineString(lng1, lat1, lng2, lat2),
          newLineString(lng2, lat2, lng1, lat1)
        ), Map.of(
          "attr", "value"
        ))
      )),
      // one collection with several lines
      org.junit.jupiter.params.provider.Arguments.of(List.of(
        newReaderFeature(GeoUtils.JTS_FACTORY.createGeometryCollection(Set.of(
          newLineString(lng1, lat1, lng2, lat2),
          newLineString(lng2, lat2, lng1, lat1)
        ).toArray(Geometry[]::new)), Map.of(
          "attr", "value"
        ))
      )),
      // nested collections, i.e. several collection, each with one line, in one collection
      org.junit.jupiter.params.provider.Arguments.of(List.of(
        newReaderFeature(GeoUtils.JTS_FACTORY.createGeometryCollection(Set.of(
          GeoUtils.JTS_FACTORY
            .createGeometryCollection(Set.of(newLineString(lng1, lat1, lng2, lat2)).toArray(Geometry[]::new)),
          GeoUtils.JTS_FACTORY
            .createGeometryCollection(Set.of(newLineString(lng2, lat2, lng1, lat1)).toArray(Geometry[]::new))
        ).toArray(Geometry[]::new)), Map.of(
          "attr", "value"
        ))
      ))
    );
  }

  @ParameterizedTest
  @MethodSource("lineCollections")
  void testMultiLineString(List<SimpleFeature> lines) throws Exception {
    var results = runWithReaderFeatures(
      Map.of("threads", "1"),
      lines,
      (in, features) -> features.line("layer")
        .setZoomRange(13, 14)
        .setBufferPixels(4)
    );

    assertSubmap(Map.of(
      TileCoord.ofXYZ(Z14_TILES / 2, Z14_TILES / 2, 14), List.of(
        feature(newMultiLineString(
          newLineString(128, 128, 260, 260),
          newLineString(260, 260, 128, 128)
        ), Map.of())
      ),
      TileCoord.ofXYZ(Z14_TILES / 2 + 1, Z14_TILES / 2 + 1, 14), List.of(
        feature(newMultiLineString(
          newLineString(-4, -4, 128, 128),
          newLineString(128, 128, -4, -4)
        ), Map.of())
      ),
      TileCoord.ofXYZ(Z13_TILES / 2, Z13_TILES / 2, 13), List.of(
        feature(newMultiLineString(
          newLineString(64, 64, 192, 192),
          newLineString(192, 192, 64, 64)
        ), Map.of())
      )
    ), results.tiles);
  }

  public List<Coordinate> z14CoordinateList(double... coords) {
    List<Coordinate> points = newCoordinateList(coords);
    points.forEach(c -> {
      c.x = GeoUtils.getWorldLon(0.5 + c.x * Z14_WIDTH);
      c.y = GeoUtils.getWorldLat(0.5 + c.y * Z14_WIDTH);
    });
    return points;
  }

  public List<Coordinate> z14PixelRectangle(double min, double max) {
    List<Coordinate> points = rectangleCoordList(min / 256d, max / 256d);
    points.forEach(c -> {
      c.x = GeoUtils.getWorldLon(0.5 + c.x * Z14_WIDTH);
      c.y = GeoUtils.getWorldLat(0.5 + c.y * Z14_WIDTH);
    });
    return points;
  }

  public List<Coordinate> z14CoordinatePixelList(double... coords) {
    return z14CoordinateList(DoubleStream.of(coords).map(c -> c / 256d).toArray());
  }

  public Point z14Point(double x, double y) {
    return newPoint(
      GeoUtils.getWorldLon(0.5 + x * Z14_WIDTH / 256),
      GeoUtils.getWorldLat(0.5 + y * Z14_WIDTH / 256)
    );
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testPolygonWithHoleSpanningMultipleTiles(boolean anyGeom) throws Exception {
    List<Coordinate> outerPoints = z14CoordinateList(
      0.5, 0.5,
      3.5, 0.5,
      3.5, 2.5,
      0.5, 2.5,
      0.5, 0.5
    );
    List<Coordinate> innerPoints = z14CoordinateList(
      1.25, 1.25,
      1.75, 1.25,
      1.75, 1.75,
      1.25, 1.75,
      1.25, 1.25
    );

    var results = runWithReaderFeatures(
      Map.of("threads", "1"),
      List.of(
        newReaderFeature(newPolygon(
          outerPoints,
          List.of(innerPoints)
        ), Map.of())
      ),
      (in, features) -> (anyGeom ? features.anyGeometry("layer") : features.polygon("layer"))
        .setZoomRange(12, 14)
        .setBufferPixels(4)
    );

    assertEquals(Map.ofEntries(
      // Z12
      newTileEntry(Z12_TILES / 2, Z12_TILES / 2, 12, List.of(
        feature(newPolygon(
          rectangleCoordList(32, 32, 256 - 32, 128 + 32),
          List.of(
            rectangleCoordList(64 + 16, 128 - 16) // hole
          )
        ), Map.of())
      )),

      // Z13
      newTileEntry(Z13_TILES / 2, Z13_TILES / 2, 13, List.of(
        feature(newPolygon(
          rectangleCoordList(64, 256 + 4),
          List.of(rectangleCoordList(128 + 32, 256 - 32)) // hole
        ), Map.of())
      )),
      newTileEntry(Z13_TILES / 2 + 1, Z13_TILES / 2, 13, List.of(
        feature(rectangle(-4, 64, 256 - 64, 256 + 4), Map.of())
      )),
      newTileEntry(Z13_TILES / 2, Z13_TILES / 2 + 1, 13, List.of(
        feature(rectangle(64, -4, 256 + 4, 64), Map.of())
      )),
      newTileEntry(Z13_TILES / 2 + 1, Z13_TILES / 2 + 1, 13, List.of(
        feature(rectangle(-4, -4, 256 - 64, 64), Map.of())
      )),

      // Z14 - row 1
      newTileEntry(Z14_TILES / 2, Z14_TILES / 2, 14, List.of(
        feature(tileBottomRight(4), Map.of())
      )),
      newTileEntry(Z14_TILES / 2 + 1, Z14_TILES / 2, 14, List.of(
        feature(tileBottom(4), Map.of())
      )),
      newTileEntry(Z14_TILES / 2 + 2, Z14_TILES / 2, 14, List.of(
        feature(tileBottom(4), Map.of())
      )),
      newTileEntry(Z14_TILES / 2 + 3, Z14_TILES / 2, 14, List.of(
        feature(tileBottomLeft(4), Map.of())
      )),
      // Z14 - row 2
      newTileEntry(Z14_TILES / 2, Z14_TILES / 2 + 1, 14, List.of(
        feature(tileRight(4), Map.of())
      )),
      newTileEntry(Z14_TILES / 2 + 1, Z14_TILES / 2 + 1, 14, List.of(
        feature(newPolygon(
          tileFill(4),
          List.of(newCoordinateList(
            64, 64,
            192, 64,
            192, 192,
            64, 192,
            64, 64
          ))
        ), Map.of())
      )),
      newTileEntry(Z14_TILES / 2 + 2, Z14_TILES / 2 + 1, 14, List.of(
        feature(newPolygon(tileFill(4), List.of()), Map.of())
      )),
      newTileEntry(Z14_TILES / 2 + 3, Z14_TILES / 2 + 1, 14, List.of(
        feature(tileLeft(4), Map.of())
      )),
      // Z14 - row 3
      newTileEntry(Z14_TILES / 2, Z14_TILES / 2 + 2, 14, List.of(
        feature(tileTopRight(4), Map.of())
      )),
      newTileEntry(Z14_TILES / 2 + 1, Z14_TILES / 2 + 2, 14, List.of(
        feature(tileTop(4), Map.of())
      )),
      newTileEntry(Z14_TILES / 2 + 2, Z14_TILES / 2 + 2, 14, List.of(
        feature(tileTop(4), Map.of())
      )),
      newTileEntry(Z14_TILES / 2 + 3, Z14_TILES / 2 + 2, 14, List.of(
        feature(tileTopLeft(4), Map.of())
      ))
    ), results.tiles);
  }

  @Test
  void testZ15Fill() throws Exception {
    List<Coordinate> outerPoints = z14CoordinateList(
      -2, -2,
      2, -2,
      2, 2,
      -2, 2,
      -2, -2
    );

    var results = runWithReaderFeatures(
      Map.of("threads", "1", "maxzoom", "15"),
      List.of(
        newReaderFeature(newPolygon(
          outerPoints
        ), Map.of())
      ),
      (in, features) -> features.polygon("layer")
        .setZoomRange(15, 15)
        .setBufferPixels(4)
    );

    assertEquals(List.of(
      feature(newPolygon(tileFill(4)), Map.of())
    ), results.tiles.get(TileCoord.ofXYZ(Z15_TILES / 2, Z15_TILES / 2, 15)));
  }

  @Test
  void testZ16Fill() throws Exception {
    List<Coordinate> outerPoints = z14CoordinateList(
      -2, -2,
      2, -2,
      2, 2,
      -2, 2,
      -2, -2
    );

    var results = runWithReaderFeatures(
      Map.of("threads", "1", "maxzoom", "16"),
      List.of(
        newReaderFeature(newPolygon(
          outerPoints
        ), Map.of())
      ),
      (in, features) -> features.polygon("layer")
        .setZoomRange(16, 16)
        .setBufferPixels(4)
    );

    assertEquals(List.of(
      feature(newPolygon(tileFill(4)), Map.of())
    ), results.tiles.get(TileCoord.ofXYZ(Z16_TILES / 2, Z16_TILES / 2, 16)));
  }

  @Test
  void testZ16HighTileIdSortOrder() throws Exception {
    // Verify that z16 tiles with high IDs (where FeatureGroup.encodeKey sets bit 63) sort correctly.
    // A point at z16 tile x=50000 produces an encoded tile ID > 2^32, so tile << 31 sets bit 63.
    double x16 = (50_000 + 0.5) * Z16_WIDTH;
    double y16 = (500 + 0.5) * Z16_WIDTH;
    double lat16 = GeoUtils.getWorldLat(y16);
    double lng16 = GeoUtils.getWorldLon(x16);
    // A point near the center for z0
    double lat0 = GeoUtils.getWorldLat(0.5);
    double lng0 = GeoUtils.getWorldLon(0.5);

    var results = runWithReaderFeatures(
      Map.of("threads", "1", "maxzoom", "16"),
      List.of(
        newReaderFeature(newPoint(lng16, lat16), Map.of("name", "z16point")),
        newReaderFeature(newPoint(lng0, lat0), Map.of("name", "z0point"))
      ),
      (in, features) -> features.point("layer")
        .setZoomRange(0, 16)
        .inheritAttrFromSource("name")
    );

    var z0Tile = TileCoord.ofXYZ(0, 0, 0);
    var z16Tile = TileCoord.ofXYZ(50_000, 500, 16);
    assertTrue(results.tiles.containsKey(z0Tile), "z0 tile should be in output");
    assertTrue(results.tiles.containsKey(z16Tile), "z16 tile should be in output");

    // results.tiles is a TreeMap ordered by TileCoord.encoded(), verify z16 comes after z0
    var tileCoords = new ArrayList<>(results.tiles.keySet());
    assertTrue(tileCoords.indexOf(z0Tile) < tileCoords.indexOf(z16Tile),
      "z0 tile must appear before z16 high tile in output order");
  }

  @Test
  void testEmptyTileAfterPostProcessingOmittedFromArchive() throws Exception {
    var results = runWithReaderFeatures(
      Map.of("threads", "1", "maxzoom", "6"),
      List.of(
        newReaderFeature(WORLD_POLYGON, Map.of()),
        newReaderFeature(newPoint(0.5, 0.5), Map.of())
      ),
      (in, features) -> features.anyGeometry("layer"),
      (layer, zoom, features) -> List.of()
    );

    assertEquals(Map.of(), results.tiles());
    assertEquals(0, results.tileDataCount());
  }

  @Test
  void testSingleEmptyTileOmittedFromArchive() throws Exception {
    List<SimpleFeature> features = List.of(
      newReaderFeature(WORLD_POLYGON, Map.of()),
      newReaderFeature(newPoint(0.5, 0.5), Map.of())
    );
    FunctionThatThrows<TileCoord, PlanetilerResults> run = tileToRemove -> run(
      Map.of("threads", "1", "maxzoom", "6"),
      (featureGroup, profile, config) -> processReaderFeatures(featureGroup, profile, config, features),
      new TestProfile(
        (in, f) -> f.anyGeometry("layer"),
        a -> null,
        (tileCoord, layers) -> tileCoord.equals(tileToRemove) ? Map.of() : layers
      )
    );

    TileCoord toOmit = TileCoord.ofXYZ(54, 63, 6);
    var result1 = run.apply(null);
    var result2 = run.apply(toOmit);

    assertEquals(result1.tiles.size() - 1, result2.tiles.size());

    var expectedTiles = new TreeMap<>(result1.tiles);
    expectedTiles.remove(toOmit);
    assertEquals(expectedTiles, result2.tiles);
  }

  @Test
  void testFullWorldPolygon() throws Exception {
    var results = runWithReaderFeatures(
      Map.of("threads", "1"),
      List.of(
        newReaderFeature(WORLD_POLYGON, Map.of())
      ),
      (in, features) -> features.polygon("layer")
        .setZoomRange(0, 6)
        .setBufferPixels(4)
    );

    assertEquals(5461, results.tiles.size());
    // spot-check one filled tile
    assertEquals(List.of(rectangle(-4, 256 + 4).norm()), results.tiles.get(TileCoord.ofXYZ(
      Z4_TILES / 2, Z4_TILES / 2, 4
    )).stream().map(d -> d.geometry().geom().norm()).toList());
  }

  @Test
  void testSkipFill() throws Exception {
    var results = runWithReaderFeatures(
      Map.of("threads", "1", "skip-filled-tiles", "true"),
      List.of(
        newReaderFeature(WORLD_POLYGON, Map.of())
      ),
      (in, features) -> features.polygon("layer")
        .setZoomRange(0, 6)
        .setBufferPixels(4)
    );

    assertEquals(481, results.tiles.size());
    // spot-check one filled tile does not exist
    assertNull(results.tiles.get(TileCoord.ofXYZ(
      Z4_TILES / 2, Z4_TILES / 2, 4
    )));
  }

  @Test
  void testSkipZooms() throws Exception {
    double x = 0.5 + Z14_WIDTH / 2;
    double y = 0.5 + Z14_WIDTH / 2;
    double lat = GeoUtils.getWorldLat(y);
    double lng = GeoUtils.getWorldLon(x);

    var results = runWithReaderFeatures(
      Map.of("threads", "1", "skip-zooms", "13"),
      List.of(
        newReaderFeature(newPoint(lng, lat), Map.of("attr", "value"))
      ),
      (in, features) -> features.point("layer")
        .setZoomRange(12, 14)
        .inheritAttrFromSource("attr"),
      (layer, zoom, items) -> {
        assertNotEquals(13, zoom, "skipped zoom should not be post-processed");
        return items;
      }
    );

    assertEquals(Set.of(
      TileCoord.ofXYZ(Z12_TILES / 2, Z12_TILES / 2, 12),
      TileCoord.ofXYZ(Z14_TILES / 2, Z14_TILES / 2, 14)
    ), results.tiles.keySet());
    assertSubmap(Map.of(
      "minzoom", "0",
      "maxzoom", "14"
    ), results.metadata);
  }

  @ParameterizedTest
  @CsvSource({
    "chesapeake.wkb, 4076",
    "mdshore.wkb,    19904",
    "njshore.wkb,    10571",
    "kobroor.wkb,    21693"
  })
  void testComplexShorelinePolygons__TAKES_A_MINUTE_OR_TWO(String fileName, int expected)
    throws Exception {
    LOGGER.warn("Testing complex shoreline processing for " + fileName + " ...");
    Geometry geometry = new WKBReader()
      .read(new InputStreamInStream(Files.newInputStream(TestUtils.pathToResource(fileName))));
    assertNotNull(geometry);

    // automatically checks for self-intersections
    var results = runWithReaderFeatures(
      Map.of("threads", "1"),
      List.of(
        newReaderFeature(geometry, Map.of())
      ),
      (in, features) -> features.polygon("layer")
        .setZoomRange(0, 14)
        .setBufferPixels(4)
    );

    assertEquals(expected, results.tiles.size());
  }

  @Test
  void testReorderNestedMultipolygons() throws Exception {
    List<Coordinate> outerPoints1 = worldRectangle(10d / 256, 240d / 256);
    List<Coordinate> innerPoints1 = worldRectangle(20d / 256, 230d / 256);
    List<Coordinate> outerPoints2 = worldRectangle(30d / 256, 220d / 256);
    List<Coordinate> innerPoints2 = worldRectangle(40d / 256, 210d / 256);

    var results = runWithReaderFeatures(
      Map.of("threads", "1"),
      List.of(
        newReaderFeature(newMultiPolygon(
          newPolygon(outerPoints2, List.of(innerPoints2)),
          newPolygon(outerPoints1, List.of(innerPoints1))
        ), Map.of())
      ),
      (in, features) -> features.polygon("layer")
        .setZoomRange(0, 0)
        .setBufferPixels(0)
    );

    var tileContents = results.tiles.get(TileCoord.ofXYZ(0, 0, 0));
    assertEquals(1, tileContents.size());
    Geometry geom = tileContents.getFirst().geometry().geom();
    assertTrue(geom instanceof MultiPolygon, geom.toString());
    MultiPolygon multiPolygon = (MultiPolygon) geom;
    assertSameNormalizedFeature(newPolygon(
      rectangleCoordList(10, 240),
      List.of(rectangleCoordList(20, 230))
    ), multiPolygon.getGeometryN(0));
    assertSameNormalizedFeature(newPolygon(
      rectangleCoordList(30, 220),
      List.of(rectangleCoordList(40, 210))
    ), multiPolygon.getGeometryN(1));
    assertEquals(2, multiPolygon.getNumGeometries());
  }

  @Test
  void testOsmPoint() throws Exception {
    var results = runWithOsmElements(
      Map.of("threads", "1"),
      List.of(
        with(new OsmElement.Node(1, 0, 0), t -> t.setTag("attr", "value"))
      ),
      (in, features) -> {
        if (in.isPoint()) {
          features.point("layer")
            .setZoomRange(0, 0)
            .setAttr("name", "name value")
            .inheritAttrFromSource("attr");
        }
      }
    );

    assertSubmap(Map.of(
      TileCoord.ofXYZ(0, 0, 0), List.of(
        feature(newPoint(128, 128), Map.of(
          "attr", "value",
          "name", "name value"
        ), 11)
      )
    ), results.tiles);
  }

  @Test
  void testOsmPointSkipPass1() throws Exception {
    var results = run(
      Map.of("threads", "1"),
      (featureGroup, profile, config) -> {
        List<? extends OsmElement> osmElements = List.<OsmElement>of(
          with(new OsmElement.Node(1, 0, 0), t -> t.setTag("attr", "value"))
        );
        OsmBlockSource elems = next -> {
          // process the same order they come in from an OSM file
          next.accept(
            OsmBlockSource.Block.of(osmElements.stream().filter(e -> e instanceof OsmElement.Other).toList()));
          next.accept(OsmBlockSource.Block.of(osmElements.stream().filter(e -> e instanceof OsmElement.Node).toList()));
          next.accept(OsmBlockSource.Block.of(osmElements.stream().filter(e -> e instanceof OsmElement.Way).toList()));
          next.accept(
            OsmBlockSource.Block.of(osmElements.stream().filter(e -> e instanceof OsmElement.Relation).toList()));
        };
        var nodeMap = LongLongMap.newInMemory();
        var multipolygons = LongLongMultimap.newInMemoryReplaceableMultimap();
        try (var reader = new OsmReader("osm", () -> elems, nodeMap, multipolygons, profile, Stats.inMemory())) {
          // skip pass 1
          reader.pass2(featureGroup, config);
        }
      },
      TestProfile.processSourceFeatures((in, features) -> {
        if (in.isPoint()) {
          features.point("layer")
            .setZoomRange(0, 0)
            .setAttr("name", "name value")
            .inheritAttrFromSource("attr");
        }
      })
    );

    assertSubmap(Map.of(
      TileCoord.ofXYZ(0, 0, 0), List.of(
        feature(newPoint(128, 128), Map.of(
          "attr", "value",
          "name", "name value"
        ))
      )
    ), results.tiles);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testOsmUntaggedNodes(boolean processUntaggedNodes) throws Exception {
    var results = runWithOsmElements(
      Map.of("threads", "1"),
      List.of(
        new OsmElement.Node(1, 0, 0),
        with(new OsmElement.Node(2, GeoUtils.getWorldLat(0.75), GeoUtils.getWorldLon(0.75)),
          t -> t.setTag("attr", "value"))
      ),
      new Profile() {
        @Override
        public boolean processUntaggedOsmNodes() {
          return processUntaggedNodes;
        }

        @Override
        public void processFeature(SourceFeature in, FeatureCollector features) {
          features.point("layer")
            .setZoomRange(0, 0)
            .inheritAttrFromSource("attr");
        }
      }
    );

    var untagged = feature(newPoint(128, 128), Map.of());
    var tagged = feature(newPoint(192, 192), Map.of("attr", "value"));
    assertSubmap(Map.of(
      TileCoord.ofXYZ(0, 0, 0), processUntaggedNodes ? List.of(untagged, tagged) : List.of(tagged)
    ), results.tiles);
  }

  @Test
  void testExceptionWhileProcessingOsm() {
    assertThrows(RuntimeException.class, () -> runWithOsmElements(
      Map.of("threads", "1"),
      List.of(
        with(new OsmElement.Node(1, 0, 0), t -> t.setTag("attr", "value"))
      ),
      (in, features) -> {
        throw new ExpectedError();
      }
    ));
  }

  @Test
  void testOsmLine() throws Exception {
    var results = runWithOsmElements(
      Map.of("threads", "1"),
      List.of(
        new OsmElement.Node(1, 0, 0),
        new OsmElement.Node(2, GeoUtils.getWorldLat(0.75), GeoUtils.getWorldLon(0.75)),
        with(new OsmElement.Way(3), way -> {
          way.setTag("attr", "value");
          way.nodes().add(1, 2);
        })
      ),
      (in, features) -> {
        if (in.canBeLine()) {
          features.line("layer")
            .setZoomRange(0, 0)
            .setAttr("name", "name value")
            .inheritAttrFromSource("attr");
        }
      }
    );

    assertSubmap(Map.of(
      TileCoord.ofXYZ(0, 0, 0), List.of(
        feature(newLineString(128, 128, 192, 192), Map.of(
          "attr", "value",
          "name", "name value"
        ), 32)
      )
    ), results.tiles);
  }

  @Test
  void testOsmLineOrPolygon() throws Exception {
    var results = runWithOsmElements(
      Map.of("threads", "1"),
      List.of(
        new OsmElement.Node(1, GeoUtils.getWorldLat(0.25), GeoUtils.getWorldLon(0.25)),
        new OsmElement.Node(2, GeoUtils.getWorldLat(0.25), GeoUtils.getWorldLon(0.75)),
        new OsmElement.Node(3, GeoUtils.getWorldLat(0.75), GeoUtils.getWorldLon(0.75)),
        new OsmElement.Node(4, GeoUtils.getWorldLat(0.75), GeoUtils.getWorldLon(0.25)),
        with(new OsmElement.Way(6), way -> {
          way.setTag("attr", "value");
          way.nodes().add(1, 2, 3, 4, 1);
        })
      ),
      (in, features) -> {
        if (in.canBeLine()) {
          features.line("layer")
            .setZoomRange(0, 0)
            .setAttr("name", "name value1")
            .inheritAttrFromSource("attr");
        }
        if (in.canBePolygon()) {
          features.polygon("layer")
            .setZoomRange(0, 0)
            .setAttr("name", "name value2")
            .inheritAttrFromSource("attr");
        }
      }
    );

    assertSubmap(sortListValues(Map.of(
      TileCoord.ofXYZ(0, 0, 0), List.of(
        feature(newLineString(
          64, 64,
          192, 64,
          192, 192,
          64, 192,
          64, 64
        ), Map.of(
          "attr", "value",
          "name", "name value1"
        )),
        feature(rectangle(64, 192), Map.of(
          "attr", "value",
          "name", "name value2"
        ))
      )
    )), sortListValues(results.tiles));
  }

  @Test
  void testSplitAmbiguousOsmPolygon() throws Exception {
    var results = runWithOsmElements(
      Map.of("threads", "1"),
      List.of(
        new OsmElement.Node(1, GeoUtils.getWorldLat(120 / 256d), GeoUtils.getWorldLon(120 / 256d)),
        new OsmElement.Node(2, GeoUtils.getWorldLat(120 / 256d), GeoUtils.getWorldLon(140 / 256d)),
        new OsmElement.Node(3, GeoUtils.getWorldLat(140 / 256d), GeoUtils.getWorldLon(140 / 256d)),
        new OsmElement.Node(4, GeoUtils.getWorldLat(0.5), GeoUtils.getWorldLon(0.5)),
        with(new OsmElement.Way(4), way -> {
          way.setTag("attr", "value1");
          way.nodes().add(1, 2, 3, 1);
        }),
        with(new OsmElement.Way(5), way -> {
          way.setTag("attr", "value2");
          way.nodes().add(2, 4);
        })
      ),
      new Profile() {
        @Override
        public void processFeature(SourceFeature sourceFeature, FeatureCollector features) {
          if (sourceFeature.canBeLine()) {
            features.splitLine("split")
              .setZoomRange(0, 0)
              .inheritAttrFromSource("attr");
            features.anyGeometry("any")
              .setZoomRange(0, 0)
              .inheritAttrFromSource("attr");
            features.line("full")
              .setZoomRange(0, 0)
              .inheritAttrFromSource("attr");
            features.polygon("full-polygon")
              .setZoomRange(0, 0)
              .inheritAttrFromSource("attr");
          }
        }

        @Override
        public boolean splitOsmWayAtIntersections(OsmElement.Way way) {
          return true;
        }
      }
    );

    assertSubmap(Map.of(
      TileCoord.ofXYZ(0, 0, 0), List.of(
        new ComparableFeature(new NormGeometry(TestUtils.newPolygon(120, 120, 140, 120, 140, 140, 120, 120)), "any",
          Map.of(
            "attr", "value1"
          ), 42L),
        new ComparableFeature(new NormGeometry(TestUtils.newLineString(140, 120, 128, 128)), "any", Map.of(
          "attr", "value2"
        ), 52L),
        new ComparableFeature(new NormGeometry(TestUtils.newLineString(120, 120, 140, 120, 140, 140, 120, 120)), "full",
          Map.of(
            "attr", "value1"
          ), 42L),
        new ComparableFeature(new NormGeometry(TestUtils.newLineString(140, 120, 128, 128)), "full", Map.of(
          "attr", "value2"
        ), 52L),

        new ComparableFeature(new NormGeometry(TestUtils.newPolygon(120, 120, 140, 120, 140, 140, 120, 120)),
          "full-polygon",
          Map.of(
            "attr", "value1"
          ), 42L),

        new ComparableFeature(new NormGeometry(TestUtils.newLineString(120, 120, 140, 120)), "split", Map.of(
          "attr", "value1"
        ), 42L),
        new ComparableFeature(new NormGeometry(TestUtils.newLineString(140, 120, 128, 128)), "split", Map.of(
          "attr", "value2"
        ), 52L),
        new ComparableFeature(new NormGeometry(TestUtils.newLineString(140, 120, 140, 140, 120, 120)), "split", Map.of(
          "attr", "value1"
        ), 142L)
      )
    ), results.tiles);
  }

  @Test
  void testSplitOsmLineWithLoop() throws Exception {
    var results = runWithOsmElements(
      Map.of("threads", "1"),
      List.of(
        new OsmElement.Node(1, GeoUtils.getWorldLat(0.5), GeoUtils.getWorldLon(0.25)),
        new OsmElement.Node(2, GeoUtils.getWorldLat(0.5), GeoUtils.getWorldLon(0.5)),
        new OsmElement.Node(3, GeoUtils.getWorldLat(0.5), GeoUtils.getWorldLon(0.75)),
        new OsmElement.Node(4, GeoUtils.getWorldLat(0.75), GeoUtils.getWorldLon(0.5)),
        with(new OsmElement.Way(4), way -> {
          way.setTag("attr", "value1");
          way.nodes().add(1, 2, 3, 4, 2);
        })
      ),
      new Profile() {
        @Override
        public void processFeature(SourceFeature sourceFeature, FeatureCollector features) {
          if (sourceFeature.canBeLine()) {
            features.splitLine("layer")
              .setZoomRange(0, 0)
              .inheritAttrFromSource("attr");
          }
        }

        @Override
        public boolean splitOsmWayAtIntersections(OsmElement.Way way) {
          return true;
        }
      }
    );

    assertSubmap(Map.of(
      TileCoord.ofXYZ(0, 0, 0), List.of(
        feature(newLineString(64, 128, 128, 128), Map.of(
          "attr", "value1"
        ), 42),
        feature(newLineString(128, 128, 192, 128, 128, 192, 128, 128), Map.of(
          "attr", "value1"
        ), 142)
      )
    ), results.tiles);
  }

  @ParameterizedTest
  @ValueSource(strings = {"multipolygon", "boundary", "land_area"})
  void testOsmMultipolygon(String relationType) throws Exception {
    record TestRelationInfo(long id, String name) implements OsmRelationInfo {}
    var results = runWithOsmElements(
      Map.of("threads", "1"),
      List.of(
        new OsmElement.Node(1, GeoUtils.getWorldLat(0.125), GeoUtils.getWorldLon(0.125)),
        new OsmElement.Node(2, GeoUtils.getWorldLat(0.125), GeoUtils.getWorldLon(0.875)),
        new OsmElement.Node(3, GeoUtils.getWorldLat(0.875), GeoUtils.getWorldLon(0.875)),
        new OsmElement.Node(4, GeoUtils.getWorldLat(0.875), GeoUtils.getWorldLon(0.125)),

        new OsmElement.Node(5, GeoUtils.getWorldLat(0.25), GeoUtils.getWorldLon(0.25)),
        new OsmElement.Node(6, GeoUtils.getWorldLat(0.25), GeoUtils.getWorldLon(0.75)),
        new OsmElement.Node(7, GeoUtils.getWorldLat(0.75), GeoUtils.getWorldLon(0.75)),
        new OsmElement.Node(8, GeoUtils.getWorldLat(0.75), GeoUtils.getWorldLon(0.25)),

        new OsmElement.Node(9, GeoUtils.getWorldLat(0.375), GeoUtils.getWorldLon(0.375)),
        new OsmElement.Node(10, GeoUtils.getWorldLat(0.375), GeoUtils.getWorldLon(0.625)),
        new OsmElement.Node(11, GeoUtils.getWorldLat(0.625), GeoUtils.getWorldLon(0.625)),
        new OsmElement.Node(12, GeoUtils.getWorldLat(0.625), GeoUtils.getWorldLon(0.375)),
        new OsmElement.Node(13, GeoUtils.getWorldLat(0.375 + 1e-12), GeoUtils.getWorldLon(0.375)),

        with(new OsmElement.Way(14), way -> way.nodes().add(1, 2, 3, 4, 1)),
        with(new OsmElement.Way(15), way -> way.nodes().add(5, 6, 7, 8, 5)),
        with(new OsmElement.Way(16), way -> way.nodes().add(9, 10, 11, 12, 13)),

        with(new OsmElement.Relation(17), rel -> {
          rel.setTag("type", relationType);
          rel.setTag("attr", "value");
          rel.setTag("should_emit", "yes");
          rel.members().add(new OsmElement.Relation.Member(OsmElement.Type.WAY, 14, "outer"));
          rel.members().add(new OsmElement.Relation.Member(OsmElement.Type.WAY, 15, null)); // missing
          rel.members().add(new OsmElement.Relation.Member(OsmElement.Type.WAY, 16, "inner")); // incorrect
          rel.members().add(new OsmElement.Relation.Member(OsmElement.Type.WAY, 14, "outer")); // duplicate
        }),
        with(new OsmElement.Relation(18), rel -> {
          rel.setTag("type", "relation");
          rel.setTag("name", "rel name");
          rel.members().add(new OsmElement.Relation.Member(OsmElement.Type.RELATION, 17, "outer"));
        })
      ),
      in -> in.hasTag("type", "relation") ?
        List.of(new TestRelationInfo(in.id(), in.getString("name"))) :
        null,
      (in, features) -> {
        if (in.hasTag("should_emit")) {
          features.polygon("layer")
            .setZoomRange(0, 0)
            .setAttr("name", "name value")
            .inheritAttrFromSource("attr")
            .setAttr("relname",
              in.relationInfo(TestRelationInfo.class).stream().map(c -> c.relation().name).findFirst().orElse(null));
        }
      }
    );

    assertSubmap(Map.of(
      TileCoord.ofXYZ(0, 0, 0), List.of(
        feature(newMultiPolygon(
          newPolygon(
            rectangleCoordList(0.125 * 256, 0.875 * 256),
            List.of(
              rectangleCoordList(0.25 * 256, 0.75 * 256)
            )
          ),
          rectangle(0.375 * 256, 0.625 * 256)
        ), Map.of(
          "attr", "value",
          "name", "name value",
          "relname", "rel name"
        ), 173)
      )
    ), results.tiles);
  }

  static Stream<org.junit.jupiter.params.provider.Arguments> polygonCollections() {
    double x1 = 0.125;
    double y1 = 0.125;
    double x2 = 0.875;
    double y2 = 0.875;
    double x3 = 0.25;
    double y3 = 0.25;
    double x4 = 0.75;
    double y4 = 0.75;
    double x5 = 0.375;
    double y5 = 0.375;
    double x6 = 0.625;
    double y6 = 0.625;
    double lat1 = GeoUtils.getWorldLat(y1);
    double lng1 = GeoUtils.getWorldLon(x1);
    double lat2 = GeoUtils.getWorldLat(y2);
    double lng2 = GeoUtils.getWorldLon(x2);
    double lat3 = GeoUtils.getWorldLat(y3);
    double lng3 = GeoUtils.getWorldLon(x3);
    double lat4 = GeoUtils.getWorldLat(y4);
    double lng4 = GeoUtils.getWorldLon(x4);
    double lat5 = GeoUtils.getWorldLat(y5);
    double lng5 = GeoUtils.getWorldLon(x5);
    double lat6 = GeoUtils.getWorldLat(y6);
    double lng6 = GeoUtils.getWorldLon(x6);

    var polygon1 = newPolygon(
      rectangleCoordList(lng1, lat1, lng2, lat2),
      List.of(rectangleCoordList(lng3, lat3, lng4, lat4))
    );
    var polygon2 = rectangle(lng5, lat5, lng6, lat6);

    return Stream.of(
      // one collection with several polygons
      org.junit.jupiter.params.provider.Arguments.of(List.of(
        newReaderFeature(GeoUtils.JTS_FACTORY.createGeometryCollection(Set.of(
          polygon1,
          polygon2
        ).toArray(Geometry[]::new)), Map.of(
          "attr", "value"
        ))
      )),
      // nested collections, i.e. several collection, each with one polygon, in one collection
      org.junit.jupiter.params.provider.Arguments.of(List.of(
        newReaderFeature(GeoUtils.JTS_FACTORY.createGeometryCollection(Set.of(
          GeoUtils.JTS_FACTORY
            .createGeometryCollection(Set.of(polygon1).toArray(Geometry[]::new)),
          GeoUtils.JTS_FACTORY
            .createGeometryCollection(Set.of(polygon2).toArray(Geometry[]::new))
        ).toArray(Geometry[]::new)), Map.of(
          "attr", "value"
        ))
      ))
    );
  }

  @ParameterizedTest
  @MethodSource("polygonCollections")
  void testPolygonCollection(List<SimpleFeature> polygons) throws Exception {
    var results = runWithReaderFeatures(
      Map.of("threads", "1"),
      polygons,
      (in, features) -> features.polygon("layer")
        .setZoomRange(0, 0)
        .setAttr("name", "name value")
        .inheritAttrFromSource("attr")
    );

    assertSubmap(Map.of(
      TileCoord.ofXYZ(0, 0, 0), List.of(
        feature(rectangle(0.375 * 256, 0.625 * 256), Map.of(
          "attr", "value",
          "name", "name value"
        )),
        feature(newPolygon(
          rectangleCoordList(0.125 * 256, 0.875 * 256),
          List.of(
            rectangleCoordList(0.25 * 256, 0.75 * 256)
          )
        ), Map.of(
          "attr", "value",
          "name", "name value"
        ))
      )
    ), results.tiles);
  }

  @Test
  void testMixedCollection() throws Exception {
    double lat1 = GeoUtils.getWorldLat(0.125);
    double lng1 = GeoUtils.getWorldLon(0.125);
    var point = newPoint(lng1, lat1);

    double lat2 = GeoUtils.getWorldLat(0.25);
    double lng2 = GeoUtils.getWorldLon(0.25);
    double lat3 = GeoUtils.getWorldLat(0.75);
    double lng3 = GeoUtils.getWorldLon(0.75);
    var line = newLineString(lng2, lat2, lng3, lat3);

    double lat5 = GeoUtils.getWorldLat(0.375);
    double lng5 = GeoUtils.getWorldLon(0.375);
    double lat6 = GeoUtils.getWorldLat(0.625);
    double lng6 = GeoUtils.getWorldLon(0.625);
    var polygon = rectangle(lng5, lat5, lng6, lat6);

    var input = List.of(newReaderFeature(GeoUtils.JTS_FACTORY.createGeometryCollection(Set.of(
      point,
      line,
      polygon
    ).toArray(Geometry[]::new)), Map.of(
      "attr", "value"
    )));

    var results = runWithReaderFeatures(
      Map.of("threads", "1"),
      input,
      (in, features) -> {
        try {
          // FeatureCollector.anyGeometry() & co. expect just one feature hence to process several possibly even mixed
          // type features from collection we need a profile to do the iteration itself:
          var geom = in.worldGeometry();
          if (geom instanceof GeometryCollection collection) {
            for (int i = 0; i < collection.getNumGeometries(); i++) {
              features.geometry("layer", collection.getGeometryN(i))
                .setZoomRange(0, 0)
                .setAttr("name", "name value")
                .inheritAttrFromSource("attr");
            }
          } else {
            throw new RuntimeException("only collections expected in this test");
          }
        } catch (GeometryException e) {
          throw new RuntimeException(e);
        }
      }
    );

    assertSubmap(Map.of(
      TileCoord.ofXYZ(0, 0, 0), List.of(
        feature(newPoint(32, 32), Map.of(
          "attr", "value",
          "name", "name value"
        )),
        feature(rectangle(0.375 * 256, 0.625 * 256), Map.of(
          "attr", "value",
          "name", "name value"
        )),
        feature(newLineString(64, 64, 192, 192), Map.of(
          "attr", "value",
          "name", "name value"
        ))
      )
    ), results.tiles);
  }

  @Test
  void testOsmLineInRelation() throws Exception {
    record TestRelationInfo(long id, String name) implements OsmRelationInfo {}
    var results = runWithOsmElements(
      Map.of("threads", "1"),
      List.of(
        new OsmElement.Node(1, 0, 0),
        new OsmElement.Node(2, GeoUtils.getWorldLat(0.375), 0),
        new OsmElement.Node(3, GeoUtils.getWorldLat(0.25), 0),
        new OsmElement.Node(4, GeoUtils.getWorldLat(0.125), 0),
        with(new OsmElement.Way(5), way -> {
          way.setTag("attr", "value1");
          way.nodes().add(1, 2);
        }),
        with(new OsmElement.Way(6), way -> {
          way.setTag("attr", "value2");
          way.nodes().add(3, 4);
        }),
        with(new OsmElement.Relation(6), rel -> {
          rel.setTag("name", "relation name");
          rel.members().add(new OsmElement.Relation.Member(OsmElement.Type.WAY, 6, "role"));
        })
      ),
      (relation) -> {
        if (relation.hasTag("name", "relation name")) {
          return List.of(new TestRelationInfo(relation.id(), relation.getString("name")));
        }
        return null;
      }, (in, features) -> {
        var relationInfos = in.relationInfo(TestRelationInfo.class);
        var firstRelation = relationInfos.stream().findFirst();
        if (in.canBeLine()) {
          features.line("layer")
            .setZoomRange(0, 0)
            .setAttr("relname", firstRelation.map(d -> d.relation().name).orElse(null))
            .inheritAttrFromSource("attr")
            .setAttr("relrole", firstRelation.map(OsmReader.RelationMember::role).orElse(null));
        }
      }
    );

    assertSubmap(sortListValues(Map.of(
      TileCoord.ofXYZ(0, 0, 0), List.of(
        feature(newLineString(128, 128, 128, 0.375 * 256), Map.of(
          "attr", "value1"
        )),
        feature(newLineString(128, 0.25 * 256, 128, 0.125 * 256), Map.of(
          "attr", "value2",
          "relname", "relation name",
          "relrole", "role"
        ))
      )
    )), sortListValues(results.tiles));
  }

  @Test
  void testOsmPointInRelation() throws Exception {
    record TestRelationInfo(long id, String name) implements OsmRelationInfo {}
    var results = runWithOsmElements(
      Map.of("threads", "1"),
      List.of(
        with(new OsmElement.Node(1, 0, 0), node -> node.setTag("attr", "value1")),
        with(new OsmElement.Node(2, GeoUtils.getWorldLat(0.25), GeoUtils.getWorldLon(0.25)),
          node -> node.setTag("attr", "value2")),
        with(new OsmElement.Relation(3), rel -> {
          rel.setTag("name", "relation name");
          rel.members().add(new OsmElement.Relation.Member(OsmElement.Type.NODE, 2, "stop"));
        })
      ),
      relation -> List.of(new TestRelationInfo(relation.id(), relation.getString("name"))),
      (in, features) -> {
        var firstRelation = in.relationInfo(TestRelationInfo.class).stream().findFirst();
        if (in.isPoint()) {
          features.point("layer")
            .setZoomRange(0, 0)
            .inheritAttrFromSource("attr")
            .setAttr("relname", firstRelation.map(d -> d.relation().name).orElse(null))
            .setAttr("relrole", firstRelation.map(OsmReader.RelationMember::role).orElse(null));
        }
      }
    );

    assertSubmap(sortListValues(Map.of(
      TileCoord.ofXYZ(0, 0, 0), List.of(
        feature(newPoint(128, 128), Map.of(
          "attr", "value1"
        )),
        feature(newPoint(64, 64), Map.of(
          "attr", "value2",
          "relname", "relation name",
          "relrole", "stop"
        ))
      )
    )), sortListValues(results.tiles));
  }

  @Test
  void testOsmRelationInfoOrderDoesNotDependOnRelationProcessingOrder() throws Exception {
    // Pass 1 processes relations from several threads when the node map supports parallel writes, so the order it sees
    // them in changes from run to run. Processing them out of order from a single thread reproduces that reliably.
    List<OsmElement.Relation> relations = List.of(
      // way 5 is in relations 1-3, and relation 4 which is in relations 6-8
      routeRelationWithMembers(1, OsmElement.Type.WAY, 5, "a"),
      routeRelationWithMembers(2, OsmElement.Type.WAY, 5, "b"),
      routeRelationWithMembers(3, OsmElement.Type.WAY, 5, "c"),
      routeRelationWithMembers(4, OsmElement.Type.WAY, 5, "d"),
      routeRelationWithMembers(6, OsmElement.Type.RELATION, 4, "e"),
      routeRelationWithMembers(7, OsmElement.Type.RELATION, 4, "f"),
      routeRelationWithMembers(8, OsmElement.Type.RELATION, 4, "g")
    );
    String inIdOrder = relationInfoOrderForWay(relations);
    assertEquals(inIdOrder, relationInfoOrderForWay(relations.reversed()));
    assertEquals(inIdOrder, relationInfoOrderForWay(List.of(
      relations.get(2), relations.get(5), relations.get(0), relations.get(3),
      relations.get(6), relations.get(1), relations.get(4)
    )));
  }

  private static OsmElement.Relation routeRelationWithMembers(long id, OsmElement.Type type, long ref, String role) {
    var relation = new OsmElement.Relation(id);
    relation.setTag("type", "route");
    relation.members().add(new OsmElement.Relation.Member(type, ref, role));
    return relation;
  }

  /** Returns the relation IDs and roles that way 5 sees (including super-relations), in the order they are returned. */
  private String relationInfoOrderForWay(List<OsmElement.Relation> relations) throws Exception {
    record TestRelationInfo(long id) implements OsmRelationInfo {}
    List<OsmElement> elements = new ArrayList<>(List.of(
      new OsmElement.Node(1, 0, 0),
      new OsmElement.Node(2, GeoUtils.getWorldLat(0.375), 0),
      with(new OsmElement.Way(5), way -> way.nodes().add(1, 2))
    ));
    elements.addAll(relations);
    var results = runWithOsmElements(
      Map.of("threads", "1"),
      elements,
      relation -> List.of(new TestRelationInfo(relation.id())),
      (in, features) -> features.line("layer")
        .setZoomRange(0, 0)
        .setAttr("relations", in.relationInfo(TestRelationInfo.class, true).stream()
          .map(member -> member.relation().id() + ":" + member.role())
          .collect(Collectors.joining(",")))
    );
    return (String) results.tiles.get(TileCoord.ofXYZ(0, 0, 0)).getFirst().attrs().get("relations");
  }

  @Test
  void testPreprocessOsmNodesAndWays() throws Exception {
    HashMap<Long, Long> nodes1 = new HashMap<>();
    Set<Long> nodes2 = new HashSet<>();
    var profile = new Profile.NullProfile() {
      @Override
      public void preprocessOsmNode(OsmElement.Node node) {
        if (node.hasTag("a", "b")) {
          nodes1.put(node.id(), node.id());
        }
      }

      @Override
      public void preprocessOsmWay(OsmElement.Way way) {
        Long featureId = nodes1.get(way.nodes().get(0));
        if (featureId != null) {
          nodes2.add(featureId);
        }
      }

      @Override
      public void processFeature(SourceFeature sourceFeature, FeatureCollector features) {
        if (sourceFeature.isPoint() && nodes2.contains(sourceFeature.id())) {
          features.point("start_nodes")
            .setMaxZoom(0);
        }
      }
    };
    var results = run(
      Map.of("threads", "1"),
      (featureGroup, p, config) -> processOsmFeatures(featureGroup, p, config, List.of(
        with(new OsmElement.Node(1, 0, 0), node -> node.setTag("a", "b")),
        new OsmElement.Node(2, GeoUtils.getWorldLat(0.375), 0),
        with(new OsmElement.Way(3), way -> {
          way.nodes().add(1, 2);
        }),
        with(new OsmElement.Way(4), way -> {
          way.nodes().add(1, 2);
        })
      )),
      profile
    );

    assertSubmap(sortListValues(Map.of(
      TileCoord.ofXYZ(0, 0, 0), List.of(
        feature(newPoint(128, 128), Map.of())
      )
    )), sortListValues(results.tiles));
  }

  @Test
  void testPostProcessNodeUseLabelGridRank() throws Exception {
    double y = 0.5 + Z14_WIDTH / 2;
    double lat = GeoUtils.getWorldLat(y);

    double x1 = 0.5 + Z14_WIDTH / 4;
    double lng1 = GeoUtils.getWorldLon(x1);
    double lng2 = GeoUtils.getWorldLon(x1 + Z14_WIDTH * 10d / 256);
    double lng3 = GeoUtils.getWorldLon(x1 + Z14_WIDTH * 20d / 256);

    var results = runWithReaderFeatures(
      Map.of("threads", "1"),
      List.of(
        newReaderFeature(newPoint(lng1, lat), Map.of("rank", "1")),
        newReaderFeature(newPoint(lng2, lat), Map.of("rank", "2")),
        newReaderFeature(newPoint(lng3, lat), Map.of("rank", "3"))
      ),
      (in, features) -> features.point("layer")
        .setZoomRange(13, 14)
        .inheritAttrFromSource("rank")
        .setSortKey(Integer.parseInt(in.getTag("rank").toString()))
        .setPointLabelGridPixelSize(13, 8)
        .setBufferPixels(8),
      (layer, zoom, items) -> {
        if ("layer".equals(layer) && zoom == 13) {
          List<VectorTile.Feature> result = new ArrayList<>(items.size());
          Map<Long, Integer> rankInGroup = new HashMap<>();
          for (var item : items) {
            result.add(item.copyWithExtraAttrs(Map.of(
              "grouprank", rankInGroup.merge(item.group(), 1, Integer::sum)
            )));
          }
          return result;
        } else {
          return items;
        }
      }
    );

    assertSubmap(Map.of(
      TileCoord.ofXYZ(Z14_TILES / 2, Z14_TILES / 2, 14), List.of(
        feature(newPoint(64, 128), Map.of("rank", "1")),
        feature(newPoint(74, 128), Map.of("rank", "2")),
        feature(newPoint(84, 128), Map.of("rank", "3"))
      ),
      TileCoord.ofXYZ(Z13_TILES / 2, Z13_TILES / 2, 13), List.of(
        feature(newPoint(32, 64), Map.of("rank", "1", "grouprank", 1L)),
        feature(newPoint(37, 64), Map.of("rank", "2", "grouprank", 2L)),
        // separate group
        feature(newPoint(42, 64), Map.of("rank", "3", "grouprank", 1L))
      )
    ), results.tiles);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testMergeLineStrings(boolean connectEndpoints) throws Exception {
    double y = 0.5 + Z16_WIDTH / 2;
    double lat = GeoUtils.getWorldLat(y);

    double x1 = 0.5 + Z16_WIDTH / 4;
    double lng1 = GeoUtils.getWorldLon(x1);
    double lng2 = GeoUtils.getWorldLon(x1 + Z16_WIDTH * 10d / 256);
    double lng3 = GeoUtils.getWorldLon(x1 + Z16_WIDTH * 20d / 256);
    double lng4 = GeoUtils.getWorldLon(x1 + Z16_WIDTH * 30d / 256);

    var results = runWithReaderFeatures(
      Map.of("threads", "1", "maxzoom", "16"),
      List.of(
        // merge at z13 (same "group"):
        newReaderFeature(newLineString(
          lng1, lat,
          lng2, lat
        ), Map.of("group", "1", "other", "1")),
        newReaderFeature(newLineString(
          lng2, lat,
          lng3, lat
        ), Map.of("group", "1", "other", "2")),
        // don't merge at z13:
        newReaderFeature(newLineString(
          lng3, lat,
          lng4, lat
        ), Map.of("group", "2", "other", "3"))
      ),
      (in, features) -> features.line("layer")
        .setMinZoom(13)
        .setAttrWithMinzoom("z14attr", in.getTag("other"), 14)
        .inheritAttrFromSource("group"),
      (layer, zoom, items) -> connectEndpoints ?
        FeatureMerge.mergeLineStrings(items, 0, 0, 0) :
        FeatureMerge.mergeMultiLineString(items)
    );

    assertSubmap(sortListValues(Map.of(
      TileCoord.ofXYZ(Z16_TILES / 2, Z16_TILES / 2, 16), List.of(
        feature(newLineString(64, 128, 74, 128), Map.of("group", "1", "z14attr", "1")),
        feature(newLineString(74, 128, 84, 128), Map.of("group", "1", "z14attr", "2")),
        feature(newLineString(84, 128, 94, 128), Map.of("group", "2", "z14attr", "3"))
      ),
      TileCoord.ofXYZ(Z15_TILES / 2, Z15_TILES / 2, 15), List.of(
        feature(newLineString(32, 64, 37, 64), Map.of("group", "1", "z14attr", "1")),
        feature(newLineString(37, 64, 42, 64), Map.of("group", "1", "z14attr", "2")),
        feature(newLineString(42, 64, 47, 64), Map.of("group", "2", "z14attr", "3"))
      ),
      TileCoord.ofXYZ(Z14_TILES / 2, Z14_TILES / 2, 14), List.of(
        feature(newLineString(16, 32, 18.5, 32), Map.of("group", "1", "z14attr", "1")),
        feature(newLineString(18.5, 32, 21, 32), Map.of("group", "1", "z14attr", "2")),
        feature(newLineString(21, 32, 23.5, 32), Map.of("group", "2", "z14attr", "3"))
      ),
      TileCoord.ofXYZ(Z13_TILES / 2, Z13_TILES / 2, 13), connectEndpoints ? List.of(
        // merge since they have same attrs
        feature(newLineString(8, 16, 10.5, 16), Map.of("group", "1")),
        feature(newLineString(10.5, 16, 11.75, 16), Map.of("group", "2"))
      ) : List.of(
        feature(newMultiLineString(
          newLineString(8, 16, 9.25, 16),
          newLineString(9.25, 16, 10.5, 16)
        ), Map.of("group", "1")),
        feature(newLineString(10.5, 16, 11.75, 16), Map.of("group", "2"))
      )
    )), sortListValues(results.tiles));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void postProcessTileFeatures(boolean postProcessLayersToo) throws Exception {
    double y = 0.5 + Z15_WIDTH / 2;
    double lat = GeoUtils.getWorldLat(y);

    double x1 = 0.5 + Z15_WIDTH / 4;
    double lng1 = GeoUtils.getWorldLon(x1);
    double lng2 = GeoUtils.getWorldLon(x1 + Z15_WIDTH * 10d / 256);

    List<SimpleFeature> features1 = List.of(
      newReaderFeature(newPoint(lng1, lat), Map.of("from", "a")),
      newReaderFeature(newPoint(lng2, lat), Map.of("from", "b"))
    );
    var testProfile = new Profile.NullProfile() {
      @Override
      public void processFeature(SourceFeature sourceFeature, FeatureCollector features) {
        features.point(sourceFeature.getString("from"))
          .inheritAttrFromSource("from")
          .setMinZoom(15);
      }

      @Override
      public Map<String, List<VectorTile.Feature>> postProcessTileFeatures(TileCoord tileCoord,
        Map<String, List<VectorTile.Feature>> layers) {
        List<VectorTile.Feature> features = new ArrayList<>();
        features.addAll(layers.get("a"));
        features.addAll(layers.get("b"));
        return Map.of("c", features);
      }

      @Override
      public List<VectorTile.Feature> postProcessLayerFeatures(String layer, int zoom, List<VectorTile.Feature> items) {
        return postProcessLayersToo ? items.reversed() : items;
      }
    };
    var results = run(
      Map.of("threads", "1", "maxzoom", "15"),
      (featureGroup, profile, config) -> processReaderFeatures(featureGroup, profile, config, features1),
      testProfile);

    assertSubmap(sortListValues(Map.of(
      TileCoord.ofXYZ(Z15_TILES / 2, Z15_TILES / 2, 15), List.of(
        feature(newPoint(64, 128), "c", Map.of("from", "a")),
        feature(newPoint(74, 128), "c", Map.of("from", "b"))
      )
    )), sortListValues(results.tiles));
  }

  @Test
  void testMergeLineStringsIgnoresRoundingIntersections() throws Exception {
    double y = 0.5 + Z14_WIDTH / 2;
    double lat = GeoUtils.getWorldLat(y);
    double lat2a = GeoUtils.getWorldLat(y + Z14_WIDTH * 0.5 / 4096);
    double lat2b = GeoUtils.getWorldLat(y + Z14_WIDTH * 1.5 / 4096);
    double lat3 = GeoUtils.getWorldLat(y + Z14_WIDTH * 10 / 4096);

    double x1 = 0.5 + Z14_WIDTH / 4;
    double lng1 = GeoUtils.getWorldLon(x1);
    double lng2 = GeoUtils.getWorldLon(x1 + Z14_WIDTH * 10d / 256);
    double lng3 = GeoUtils.getWorldLon(x1 + Z14_WIDTH * 20d / 256);

    var results = runWithReaderFeatures(
      Map.of("threads", "1"),
      List.of(
        // group two parallel lines that almost touch at the midpoint
        // need to retain extra precision while merging to ensure it
        // doesn't confuse the line merger
        newReaderFeature(newLineString(
          lng1, lat,
          lng2, lat2a
        ), Map.of()),
        newReaderFeature(newLineString(
          lng2, lat2a,
          lng3, lat
        ), Map.of()),

        newReaderFeature(newLineString(
          lng1, lat3,
          lng2, lat2b
        ), Map.of()),
        newReaderFeature(newLineString(
          lng2, lat2b,
          lng3, lat3
        ), Map.of())
      ),
      (in, features) -> features.line("layer").setZoomRange(13, 13),
      (layer, zoom, items) -> FeatureMerge.mergeLineStrings(items, 0, 0, 0)
    );

    assertSubmap(sortListValues(Map.of(
      TileCoord.ofXYZ(Z13_TILES / 2, Z13_TILES / 2, 13), List.of(
        feature(newMultiLineString(
          newLineString(32, 64.3125, 37, 64.0625, 42, 64.3125),
          newLineString(32, 64, 37, 64.0625, 42, 64)
        ), Map.of())
      )
    )), sortListValues(results.tiles));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testMergePolygons(boolean unionOverlapping) throws Exception {
    var results = runWithReaderFeatures(
      Map.of("threads", "1"),
      List.of(
        // merge same group:
        newReaderFeature(newPolygon(z14CoordinatePixelList(
          10, 10,
          20, 10,
          20, 20,
          10, 20,
          10, 10
        )), Map.of("group", "1")),
        newReaderFeature(newPolygon(z14CoordinatePixelList(
          20.5, 10,
          30, 10,
          30, 20,
          20.5, 20,
          20.5, 10
        )), Map.of("group", "1")),
        // don't merge - different group:
        newReaderFeature(newPolygon(z14CoordinatePixelList(
          10, 20.5,
          20, 20.5,
          20, 30,
          10, 30,
          10, 20.5
        )), Map.of("group", "2"))
      ),
      (in, features) -> features.polygon("layer")
        .setZoomRange(14, 14)
        .inheritAttrFromSource("group"),
      (layer, zoom, items) -> unionOverlapping ? FeatureMerge.mergeNearbyPolygons(
        items,
        0,
        0,
        1,
        1
      ) : FeatureMerge.mergeMultiPolygon(items)
    );

    if (unionOverlapping) {
      assertSubmap(sortListValues(Map.of(
        TileCoord.ofXYZ(Z14_TILES / 2, Z14_TILES / 2, 14), List.of(
          feature(rectangle(10, 10, 30, 20), Map.of("group", "1")),
          feature(rectangle(10, 20.5, 20, 30), Map.of("group", "2"))
        )
      )), sortListValues(results.tiles));
    } else {
      assertSubmap(sortListValues(Map.of(
        TileCoord.ofXYZ(Z14_TILES / 2, Z14_TILES / 2, 14), List.of(
          feature(
            newMultiPolygon(
              rectangle(10, 10, 20, 20),
              rectangle(20.5, 10, 30, 20)
            ), Map.of("group", "1")),
          feature(rectangle(10, 20.5, 20, 30), Map.of("group", "2"))
        )
      )), sortListValues(results.tiles));
    }
  }

  @Test
  void testCombineMultiPoint() throws Exception {
    var results = runWithReaderFeatures(
      Map.of("threads", "1"),
      List.of(
        // merge same group:
        newReaderFeature(z14Point(0, 0), Map.of("group", "1")),
        newReaderFeature(newMultiPoint(
          z14Point(1, 1),
          z14Point(2, 2)
        ), Map.of("group", "1")),
        // don't merge - different group:
        newReaderFeature(z14Point(3, 3), Map.of("group", "2"))
      ),
      (in, features) -> features.point("layer")
        .setZoomRange(14, 14)
        .setBufferPixels(0)
        .inheritAttrFromSource("group"),
      (layer, zoom, items) -> FeatureMerge.mergeMultiPoint(items)
    );

    assertSubmap(sortListValues(Map.of(
      TileCoord.ofXYZ(Z14_TILES / 2, Z14_TILES / 2, 14), List.of(
        feature(newMultiPoint(
          newPoint(0, 0),
          newPoint(1, 1),
          newPoint(2, 2)
        ), Map.of("group", "1")),
        feature(newPoint(3, 3), Map.of("group", "2"))
      )
    )), sortListValues(results.tiles));
  }

  @Test
  void testReduceMaxPointBuffer() throws Exception {
    var results = runWithReaderFeatures(
      Map.of(
        "threads", "1",
        "max-point-buffer", "1"
      ),
      List.of(
        newReaderFeature(z14Point(0, 0), Map.of("group", "1")),
        newReaderFeature(newMultiPoint(
          z14Point(-1, -1),
          z14Point(-2, -2) // should get filtered out
        ), Map.of("group", "1")),
        // don't merge - different group:
        newReaderFeature(z14Point(257, 257), Map.of("group", "2")),
        newReaderFeature(z14Point(258, 258), Map.of("group", "3")) // filter out
      ),
      (in, features) -> features.point("layer")
        .setZoomRange(14, 14)
        .setBufferPixels(10)
        .inheritAttrFromSource("group")
    );

    assertSubmap(sortListValues(Map.of(
      TileCoord.ofXYZ(Z14_TILES / 2, Z14_TILES / 2, 14), List.of(
        feature(newPoint(-1, -1), Map.of("group", "1")),
        feature(newPoint(0, 0), Map.of("group", "1")),
        feature(newPoint(257, 257), Map.of("group", "2"))
      )
    )), sortListValues(results.tiles));
  }

  @Test
  void testReaderProfileFinish() throws Exception {
    double y = 0.5 + Z14_WIDTH / 2;
    double lat = GeoUtils.getWorldLat(y);

    double x1 = 0.5 + Z14_WIDTH / 4;
    double lng1 = GeoUtils.getWorldLon(x1);
    double lng2 = GeoUtils.getWorldLon(x1 + Z14_WIDTH * 10d / 256);

    var results = runWithReaderFeaturesProfile(
      Map.of("threads", "1"),
      List.of(
        newReaderFeature(newPoint(lng1, lat), Map.of("a", 1, "b", 2)),
        newReaderFeature(newPoint(lng2, lat), Map.of("a", 3, "b", 4))
      ),
      new Profile.NullProfile() {
        private final List<SourceFeature> featureList = new CopyOnWriteArrayList<>();

        @Override
        public void processFeature(SourceFeature in, FeatureCollector features) {
          featureList.add(in);
        }

        @Override
        public void finish(String name, FeatureCollector.Factory featureCollectors,
          Consumer<FeatureCollector.Feature> next) {
          if ("test".equals(name)) {
            for (SourceFeature in : featureList) {
              var features = featureCollectors.get(in);
              features.point("layer")
                .setZoomRange(13, 14)
                .inheritAttrFromSource("a");
              for (var feature : features) {
                next.accept(feature);
              }
            }
          }
        }
      }
    );

    assertSubmap(sortListValues(Map.of(
      TileCoord.ofXYZ(Z14_TILES / 2, Z14_TILES / 2, 14), List.of(
        feature(newPoint(64, 128), Map.of("a", 1L)),
        feature(newPoint(74, 128), Map.of("a", 3L))
      ),
      TileCoord.ofXYZ(Z13_TILES / 2, Z13_TILES / 2, 13), List.of(
        // merge 32->37 and 37->42 since they have same attrs
        feature(newPoint(32, 64), Map.of("a", 1L)),
        feature(newPoint(37, 64), Map.of("a", 3L))
      )
    )), sortListValues(results.tiles));
  }

  @Test
  void testOsmProfileFinish() throws Exception {
    double y = 0.5 + Z14_WIDTH / 2;
    double lat = GeoUtils.getWorldLat(y);

    double x1 = 0.5 + Z14_WIDTH / 4;
    double lng1 = GeoUtils.getWorldLon(x1);
    double lng2 = GeoUtils.getWorldLon(x1 + Z14_WIDTH * 10d / 256);

    var results = runWithOsmElements(
      Map.of("threads", "1"),
      List.of(
        with(new OsmElement.Node(1, lat, lng1), t -> t.setTag("a", 1)),
        with(new OsmElement.Node(2, lat, lng2), t -> t.setTag("a", 3))
      ),
      new Profile.NullProfile() {
        private final List<SourceFeature> featureList = new CopyOnWriteArrayList<>();

        @Override
        public void processFeature(SourceFeature in, FeatureCollector features) {
          featureList.add(in);
        }

        @Override
        public void finish(String name, FeatureCollector.Factory featureCollectors,
          Consumer<FeatureCollector.Feature> next) {
          if ("osm".equals(name)) {
            for (SourceFeature in : featureList) {
              var features = featureCollectors.get(in);
              features.point("layer")
                .setZoomRange(13, 14)
                .inheritAttrFromSource("a");
              for (var feature : features) {
                next.accept(feature);
              }
            }
          }
        }
      }
    );

    assertSubmap(sortListValues(Map.of(
      TileCoord.ofXYZ(Z14_TILES / 2, Z14_TILES / 2, 14), List.of(
        feature(newPoint(64, 128), Map.of("a", 1L)),
        feature(newPoint(74, 128), Map.of("a", 3L))
      ),
      TileCoord.ofXYZ(Z13_TILES / 2, Z13_TILES / 2, 13), List.of(
        // merge 32->37 and 37->42 since they have same attrs
        feature(newPoint(32, 64), Map.of("a", 1L)),
        feature(newPoint(37, 64), Map.of("a", 3L))
      )
    )), sortListValues(results.tiles));
  }

  @Test
  void testOsmProfileFinishForwardingProfile() throws Exception {
    double y = 0.5 + Z14_WIDTH / 2;
    double lat = GeoUtils.getWorldLat(y);

    double x1 = 0.5 + Z14_WIDTH / 4;
    double lng1 = GeoUtils.getWorldLon(x1);
    double lng2 = GeoUtils.getWorldLon(x1 + Z14_WIDTH * 10d / 256);
    ForwardingProfile profile = new ForwardingProfile() {
      @Override
      public String name() {
        return "test";
      }
    };

    List<SourceFeature> featureList = new CopyOnWriteArrayList<>();
    profile.registerSourceHandler("osm", (in, features) -> featureList.add(in));
    profile.registerHandler((ForwardingProfile.FinishHandler) (name, featureCollectors, next) -> {
      if ("osm".equals(name)) {
        for (SourceFeature in : featureList) {
          var features = featureCollectors.get(in);
          features.point("layer")
            .setZoomRange(13, 14)
            .inheritAttrFromSource("a");
          for (var feature : features) {
            next.accept(feature);
          }
        }
      }
    });

    var results = runWithOsmElements(
      Map.of("threads", "1"),
      List.of(
        with(new OsmElement.Node(1, lat, lng1), t -> t.setTag("a", 1)),
        with(new OsmElement.Node(2, lat, lng2), t -> t.setTag("a", 3))
      ),
      profile
    );

    assertSubmap(sortListValues(Map.of(
      TileCoord.ofXYZ(Z14_TILES / 2, Z14_TILES / 2, 14), List.of(
        feature(newPoint(64, 128), Map.of("a", 1L)),
        feature(newPoint(74, 128), Map.of("a", 3L))
      ),
      TileCoord.ofXYZ(Z13_TILES / 2, Z13_TILES / 2, 13), List.of(
        // merge 32->37 and 37->42 since they have same attrs
        feature(newPoint(32, 64), Map.of("a", 1L)),
        feature(newPoint(37, 64), Map.of("a", 3L))
      )
    )), sortListValues(results.tiles));
  }

  private <K extends Comparable<? super K>, V extends List<?>> Map<K, ?> sortListValues(Map<K, V> input) {
    Map<K, List<?>> result = new TreeMap<>();
    for (var entry : input.entrySet()) {
      List<?> sorted = entry.getValue().stream().sorted(Comparator.comparing(Object::toString)).toList();
      result.put(entry.getKey(), sorted);
    }
    return result;
  }

  private Map.Entry<TileCoord, List<TestUtils.ComparableFeature>> newTileEntry(int x, int y, int z,
    List<TestUtils.ComparableFeature> features) {
    return Map.entry(TileCoord.ofXYZ(x, y, z), features);
  }

  private interface Runner {

    void run(FeatureGroup featureGroup, Profile profile, PlanetilerConfig config) throws Exception;
  }

  private interface LayerPostprocessFunction {

    List<VectorTile.Feature> process(String layer, int zoom, List<VectorTile.Feature> items)
      throws GeometryException;
  }

  private interface TilePostprocessFunction {

    Map<String, List<VectorTile.Feature>> process(TileCoord tileCoord, Map<String, List<VectorTile.Feature>> layers)
      throws GeometryException;
  }

  private record PlanetilerResults(
    Map<TileCoord, List<TestUtils.ComparableFeature>> tiles, Map<String, String> metadata, int tileDataCount
  ) {}

  private record TestProfile(
    @Override String name,
    @Override String description,
    @Override String attribution,
    @Override String version,
    BiConsumer<SourceFeature, FeatureCollector> processFeature,
    Function<OsmElement.Relation, List<OsmRelationInfo>> preprocessOsmRelation,
    LayerPostprocessFunction postprocessLayerFeatures,
    TilePostprocessFunction postprocessTileFeatures
  ) implements Profile {

    TestProfile(
      BiConsumer<SourceFeature, FeatureCollector> processFeature,
      Function<OsmElement.Relation, List<OsmRelationInfo>> preprocessOsmRelation,
      LayerPostprocessFunction postprocessLayerFeatures
    ) {
      this(TEST_PROFILE_NAME, TEST_PROFILE_DESCRIPTION, TEST_PROFILE_ATTRIBUTION, TEST_PROFILE_VERSION, processFeature,
        preprocessOsmRelation, postprocessLayerFeatures, null);
    }

    TestProfile(
      BiConsumer<SourceFeature, FeatureCollector> processFeature,
      Function<OsmElement.Relation, List<OsmRelationInfo>> preprocessOsmRelation,
      TilePostprocessFunction postprocessTileFeatures
    ) {
      this(TEST_PROFILE_NAME, TEST_PROFILE_DESCRIPTION, TEST_PROFILE_ATTRIBUTION, TEST_PROFILE_VERSION, processFeature,
        preprocessOsmRelation, null, postprocessTileFeatures);
    }

    static TestProfile processSourceFeatures(BiConsumer<SourceFeature, FeatureCollector> processFeature) {
      return new TestProfile(processFeature, (a) -> null, (a, b, c) -> c);
    }

    @Override
    public List<OsmRelationInfo> preprocessOsmRelation(
      OsmElement.Relation relation) {
      return preprocessOsmRelation == null ? null : preprocessOsmRelation.apply(relation);
    }

    @Override
    public void processFeature(SourceFeature sourceFeature, FeatureCollector features) {
      processFeature.accept(sourceFeature, features);
    }

    @Override
    public void release() {}

    @Override
    public List<VectorTile.Feature> postProcessLayerFeatures(String layer, int zoom,
      List<VectorTile.Feature> items) throws GeometryException {
      return postprocessLayerFeatures == null ? null : postprocessLayerFeatures.process(layer, zoom, items);
    }

    @Override
    public Map<String, List<VectorTile.Feature>> postProcessTileFeatures(TileCoord tileCoord,
      Map<String, List<VectorTile.Feature>> layers) throws GeometryException {
      return postprocessTileFeatures == null ? null : postprocessTileFeatures.process(tileCoord, layers);
    }
  }

  private static <T> List<T> orEmpty(List<T> in) {
    return in == null ? List.of() : in;
  }

  @Test
  void testBadRelation() throws Exception {
    // this threw an exception in OsmMultipolygon.build
    OsmXml osmInfo = TestUtils.readOsmXml("bad_spain_relation.xml");
    List<OsmElement> elements = convertToOsmElements(osmInfo);

    var results = runWithOsmElements(
      Map.of("threads", "1"),
      elements,
      (in, features) -> {
        if (in.hasTag("landuse", "forest")) {
          features.polygon("layer")
            .setZoomRange(12, 14)
            .setBufferPixels(4);
        }
      }
    );

    assertEquals(11, results.tiles.size());
  }

  private static List<OsmElement> convertToOsmElements(OsmXml osmInfo) {
    List<OsmElement> elements = new ArrayList<>();
    for (var node : orEmpty(osmInfo.nodes())) {
      var newNode = new OsmElement.Node(node.id(), node.lat(), node.lon());
      elements.add(newNode);
      for (var tag : orEmpty(node.tags())) {
        newNode.setTag(tag.k(), tag.v());
      }
    }
    for (var way : orEmpty(osmInfo.ways())) {
      var readerWay = new OsmElement.Way(way.id());
      elements.add(readerWay);
      for (var tag : orEmpty(way.tags())) {
        readerWay.setTag(tag.k(), tag.v());
      }
      for (var nodeRef : orEmpty(way.nodeRefs())) {
        readerWay.nodes().add(nodeRef.ref());
      }
    }
    for (var relation : orEmpty(osmInfo.relation())) {
      var readerRelation = new OsmElement.Relation(relation.id());
      elements.add(readerRelation);
      for (var tag : orEmpty(relation.tags())) {
        readerRelation.setTag(tag.k(), tag.v());
      }
      for (var member : orEmpty(relation.members())) {
        readerRelation.members().add(new OsmElement.Relation.Member(switch (member.type()) {
          case "way" -> OsmElement.Type.WAY;
          case "relation" -> OsmElement.Type.RELATION;
          case "node" -> OsmElement.Type.NODE;
          default -> throw new IllegalStateException("Unexpected value: " + member.type());
        }, member.ref(), member.role()));
      }
    }
    return elements;
  }

  @Test
  void testIssue496BaseballMultipolygon() throws Exception {
    // this generated a polygon that covered an entire z11 tile where the buffer intersected the baseball field
    OsmXml osmInfo = TestUtils.readOsmXml("issue_496_baseball_multipolygon.xml");
    List<OsmElement> elements = convertToOsmElements(osmInfo);

    var results = runWithOsmElements(
      Map.of("threads", "1"),
      elements,
      (in, features) -> {
        if (in.hasTag("natural", "sand")) {
          features.polygon("test")
            .setBufferPixels(4)
            .setPixelTolerance(0.5)
            .setMinPixelSize(0.1)
            .setAttr("id", in.id());
        }
      }
    );

    double areaAtZ14 = 20;

    for (var entry : results.tiles().entrySet()) {
      var tile = entry.getKey();
      for (var feature : entry.getValue()) {
        var geom = feature.geometry().geom();
        double area = geom.getArea();
        double expectedMaxArea = areaAtZ14 / (1 << (14 - tile.z()));
        assertTrue(area < expectedMaxArea, "tile=" + tile + " area=" + area + " geom=" + geom);
      }
    }

    assertEquals(8, results.tiles.size());
  }

  @Test
  void testIssue509LenaDelta() throws Exception {
    OsmXml osmInfo = TestUtils.readOsmXml("issue_509_lena_delta.xml");
    List<OsmElement> elements = convertToOsmElements(osmInfo);

    var results = runWithOsmElements(
      Map.of("threads", "1"),
      elements,
      (in, features) -> {
        if (in.hasTag("natural", "water")) {
          features.polygon("water").setAttr("id", in.id()).setMinZoom(10);
        }
      }
    );

    Map<Integer, Integer> counts = new TreeMap<>();
    for (var tile : results.tiles().keySet()) {
      counts.merge(tile.z(), 1, Integer::sum);
    }

    assertEquals(Map.of(
      10, 39,
      11, 125,
      12, 397,
      13, 1160,
      14, 3108
    ), counts);
  }

  @Test
  void testIssue546Terschelling() throws Exception {
    Geometry geometry = new WKBReader()
      .read(
        new InputStreamInStream(Files.newInputStream(TestUtils.pathToResource("issue_546_terschelling.wkb"))));
    geometry = GeoUtils.worldToLatLonCoords(geometry);

    assertNotNull(geometry);

    // automatically checks for self-intersections
    var results = runWithReaderFeatures(
      Map.of("threads", "1"),
      List.of(
        newReaderFeature(geometry, Map.of())
      ),
      (in, features) -> features.polygon("ocean")
        .setBufferPixels(4.0)
        .setMinZoom(0)
    );


    // this lat/lon is in the middle of an island and should not be covered by
    for (int z = 4; z <= 14; z++) {
      double lat = 53.391958;
      double lon = 5.2438441;

      var coord = TileCoord.aroundLngLat(lon, lat, z);
      var problematicTile = results.tiles.get(coord);
      if (z == 14) {
        assertNull(problematicTile);
        continue;
      }
      double scale = Math.pow(2, coord.z());

      double tileX = (GeoUtils.getWorldX(lon) * scale - coord.x()) * 256;
      double tileY = (GeoUtils.getWorldY(lat) * scale - coord.y()) * 256;

      var point = newPoint(tileX, tileY);

      assertEquals(1, problematicTile.size());
      var geomCompare = problematicTile.getFirst().geometry();
      geomCompare.validate();
      var geom = geomCompare.geom();

      assertFalse(geom.covers(point), "z" + z);
    }
  }

  private static TileArchiveConfig.Format extractFormat(Arguments arguments) {
    String id = arguments.getString("output-format", "archive format to write", "mbtiles");
    return Stream.of(TileArchiveConfig.Format.values())
      .filter(fmt -> fmt.id().equals(id))
      .findFirst()
      .orElseThrow(() -> new IllegalArgumentException("unhandled output format"));
  }

  private static TileFormat extractTileFormat(String args) {
    final Optional<TileFormat> format = Stream.of(TileFormat.values())
      .filter(fmt -> args.contains("--tile-format=" + fmt.id()))
      .findFirst();

    if (format.isPresent()) {
      return format.get();
    } else if (args.contains("--tile-format=")) {
      throw new IllegalArgumentException("unhandled tile format");
    } else {
      return TileFormat.MVT;
    }
  }

  private static TileCompression extractTileCompression(String args) {
    if (args.contains("tile-compression=none")) {
      return TileCompression.NONE;
    } else if (args.contains("tile-compression=gzip")) {
      return TileCompression.GZIP;
    } else if (args.contains("tile-compression=")) {
      throw new IllegalArgumentException("unhandled tile compression");
    } else {
      return TileCompression.GZIP;
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {
    "",
    "--process-threads=2 --threads=4",
    "--free-osm-after-read",
    "--compress-temp",
    "--osm-parse-node-bounds",
    "--tile-format=mlt",
    "--tile-format=mlt --mlt-fastpfor --mlt-fsst --mlt-reorder-features --mlt-shared-dict --exclude-ids --mlt-tessellate-polygons --mlt-polygon-outline",
    "--exclude-ids",
    "--output-format=pmtiles",
    "--output-format=pmtiles --tile-format=mlt",
    "--output-format=csv",
    "--output-format=tsv",
    "--output-format=proto",
    "--output-format=pbf",
    "--output-format=pbf --tile-format=mlt",
    "--output-format=json",
    "--output-format=files",
    "--output-format=files --tile-format=mlt",
    "--tile-compression=none",
    "--tile-compression=gzip",
    "--output-layerstats",
    "--max-point-buffer=1",
    "--osm-test-path=monaco-latest.lz4.osm.pbf",
    "--parallel-tmp-io",
    "--read-sources-sequentially",
    "--features-in-memory",
  })
  void testPlanetilerRunner(String args) throws Exception {
    // Test-only options are read through the same instance the run gets, so they don't count as unknown options.
    var arguments = Arguments.fromArgs(("--tmpdir=" + tempDir.resolve("data") + " " + args).split("\\s+"));
    Path originalOsm =
      TestUtils.pathToResource(arguments.getString("osm-test-path", "osm-test-path", "monaco-latest.osm.pbf"));
    Path tempOsm = tempDir.resolve("monaco-temp.osm.pbf");
    final TileCompression tileCompression = extractTileCompression(args);

    final TileArchiveConfig.Format format = extractFormat(arguments);
    final TileFormat tileFormat = extractTileFormat(args);
    final String outputUri;
    final Path outputPath;
    switch (format) {
      case FILES -> {
        outputPath = tempDir.resolve("output");
        outputUri = outputPath + "?format=files";
      }
      default -> {
        outputPath = tempDir.resolve("output." + format.id());
        outputUri = outputPath.toString();
      }
    }

    final ReadableTileArchiveFactory readableTileArchiveFactory = switch (format) {
      case MBTILES -> Mbtiles::newReadOnlyDatabase;
      case CSV -> p -> InMemoryStreamArchive.fromCsv(p, ",");
      case TSV -> p -> InMemoryStreamArchive.fromCsv(p, "\t");
      case JSON -> InMemoryStreamArchive::fromJson;
      case PMTILES -> ReadablePmtiles::newReadFromFile;
      case PROTO, PBF -> InMemoryStreamArchive::fromProtobuf;
      case FILES -> p -> ReadableFilesArchive.newReader(p, Arguments.of());
    };


    Files.copy(originalOsm, tempOsm);
    Planetiler.create(arguments)
      .setProfile(new Profile.NullProfile() {
        @Override
        public void processFeature(SourceFeature source, FeatureCollector features) {
          if (source.canBePolygon() && source.hasTag("building", "yes")) {
            features.polygon("building").setZoomRange(0, 14).setMinPixelSize(1);
          } else if (source.isPoint() && source.hasTag("place")) {
            features.point("place").setZoomRange(0, 14).inheritAttrFromSource("name");
          }
        }
      })
      // the sources after OSM run in one stage, unless --read-sources-sequentially
      .readSourcesTogether()
      .addOsmSource("osm", tempOsm)
      .addNaturalEarthSource("ne", TestUtils.pathToResource("natural_earth_vector.sqlite"))
      .addShapefileSource("shapefile", TestUtils.pathToResource("shapefile.zip"))
      .addGeoPackageSource("geopackage", TestUtils.pathToResource("geopackage.gpkg.zip"), null)
      .addGeoJsonSource("geojson", TestUtils.pathToResource("featurecollection.geojson"), null)
      .setOutput(outputUri)
      .run();

    // make sure it got deleted after write
    if (args.contains("free-osm-after-read")) {
      assertFalse(Files.exists(tempOsm));
    }

    try (var db = readableTileArchiveFactory.create(outputPath)) {
      int features = 0;
      int featuresWithIds = 0;
      int monacoPoints = 0;
      var tileMap = TestUtils.getTileMap(db, tileCompression, tileFormat);
      for (var tile : tileMap.values()) {
        for (var feature : tile) {
          feature.geometry().validate();
          features++;
          if (feature.hasTag("name", "Monaco")) {
            monacoPoints++;
          }
          if (feature.id() != 0) {
            featuresWithIds++;
          }
        }
      }

      assertEquals(30, monacoPoints, "monaco points");

      int expectedFeatures = args.contains("max-point-buffer=1") ? 2311 : 2313;

      assertEquals(22, tileMap.size(), "num tiles");
      assertEquals(expectedFeatures, features, "num feature");

      int expectedIds = args.contains("exclude-ids") ? 0 : expectedFeatures;
      assertEquals(expectedIds, featuresWithIds);

      final boolean checkMetadata = switch (format) {
        case MBTILES -> true;
        case PMTILES -> true;
        default -> db.metadata() != null;
      };

      if (checkMetadata) {
        TestUtils.assertPassesArchiveCheck(db);
        assertSubmap(Map.of(
          "format", switch (tileFormat) {
            case MLT -> "application/vnd.maplibre-tile";
            case UNKNOWN, MVT -> "pbf";
          },
          "planetiler:version", BuildInfo.get().version(),
          "planetiler:osm:osmosisreplicationtime", "2021-04-21T20:21:46Z",
          "planetiler:osm:osmosisreplicationseq", "2947",
          "planetiler:osm:osmosisreplicationurl", "http://download.geofabrik.de/europe/monaco-updates"
        ), db.metadata().toMap());
      }
    }

    final Path layerstats = outputPath.resolveSibling(outputPath.getFileName().toString() + ".layerstats.tsv.gz");
    if (args.contains("--output-layerstats")) {
      assertTrue(Files.exists(layerstats));
      byte[] data = Files.readAllBytes(layerstats);
      byte[] uncompressed = Gzip.gunzip(data);
      String[] lines = new String(uncompressed, StandardCharsets.UTF_8).split("\n");
      assertEquals(33, lines.length);

      assertEquals(List.of(
        "z",
        "x",
        "y",
        "hilbert",
        "archived_tile_bytes",
        "layer",
        "layer_bytes",
        "layer_features",
        "layer_geometries",
        "layer_attr_bytes",
        "layer_attr_keys",
        "layer_attr_values"
      ), List.of(lines[0].split("\t")), lines[0]);

      var mapper = new CsvMapper();
      var reader = mapper
        .readerFor(Map.class)
        .with(CsvSchema.emptySchema().withColumnSeparator('\t').withLineSeparator("\n").withHeader());
      try (var items = reader.readValues(uncompressed)) {
        while (items.hasNext()) {
          @SuppressWarnings("unchecked") Map<String, String> next = (Map<String, String>) items.next();
          int z = Integer.parseInt(next.get("z"));
          int x = Integer.parseInt(next.get("x"));
          int y = Integer.parseInt(next.get("y"));
          long hilbert = Long.parseLong(next.get("hilbert"));
          assertEquals(hilbert, TileCoord.ofXYZ(x, y, z).hilbertEncoded());
          assertTrue(Integer.parseInt(next.get("z")) <= 14, "bad z: " + next);
        }
      }

      // ensure tilestats standalone executable produces same output
      var standaloneLayerstatsOutput = tempDir.resolve("layerstats2.tsv.gz");
      TileSizeStats.main("--input=" + outputPath, "--output=" + standaloneLayerstatsOutput);
      byte[] standaloneData = Files.readAllBytes(standaloneLayerstatsOutput);
      byte[] standaloneUncompressed = Gzip.gunzip(standaloneData);
      assertEquals(
        new String(uncompressed, StandardCharsets.UTF_8),
        new String(standaloneUncompressed, StandardCharsets.UTF_8)
      );
    } else {
      assertFalse(Files.exists(layerstats));
    }
  }

  @Test
  void testPlanetilerRunnerShapefile() throws Exception {
    Path mbtiles = tempDir.resolve("output.mbtiles");
    Path resourceDir = TestUtils.pathToResource("");

    Planetiler.create(Arguments.fromArgs("--tmpdir=" + tempDir.resolve("data")))
      .setProfile(new Profile.NullProfile() {
        @Override
        public void processFeature(SourceFeature source, FeatureCollector features) {
          features.point("stations")
            .setZoomRange(0, 14)
            .setAttr("source", source.getSource())
            .setAttr("layer", source.getSourceLayer());
        }
      })
      // Match *.shp within [shapefile.zip, shapefile-copy.zip]
      .addShapefileGlobSource("shapefile-glob", resourceDir, "shape*.zip")
      // Match *.shp within shapefile.zip
      .addShapefileGlobSource("shapefile-glob-zip", resourceDir.resolve("shapefile.zip"), "*.shp")
      // Match *.shp within shapefile.zip
      .addShapefileSource("shapefile", resourceDir.resolve("shapefile.zip"))
      .setOutput(mbtiles)
      .run();

    try (Mbtiles db = Mbtiles.newReadOnlyDatabase(mbtiles)) {
      TestUtils.assertPassesArchiveCheck(db);
      long fileCount = 0, globCount = 0, globZipCount = 0;
      var tileMap = TestUtils.getTileMap(db);
      for (var tile : tileMap.values()) {
        for (var feature : tile) {
          feature.geometry().validate();
          assertEquals("stations", feature.attrs().get("layer"));
          switch ((String) feature.attrs().get("source")) {
            case "shapefile" -> fileCount++;
            case "shapefile-glob" -> globCount++;
            case "shapefile-glob-zip" -> globZipCount++;
          }
        }
      }

      assertTrue(fileCount > 0);
      // `shapefile` and `shapefile-glob-zip` both match only one file.
      assertEquals(fileCount, globZipCount);
      // `shapefile-glob` matches two input files, should have 2x number of features of `shapefile`.
      assertEquals(2 * fileCount, globCount);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {
    "",
    "--write-threads=2 --process-threads=2 --feature-read-threads=2 --threads=4",
    "--input-file=geopackage.gpkg"
  })
  void testPlanetilerRunnerGeoPackage(String args) throws Exception {
    Path mbtiles = tempDir.resolve("output.mbtiles");
    var arguments = Arguments.fromArgs((args + " --tmpdir=" + tempDir.resolve("data")).split("\\s+"));
    String inputFile = arguments.getString("input-file", "", "geopackage.gpkg.zip");

    Planetiler.create(arguments)
      .setProfile(new Profile.NullProfile() {
        @Override
        public void processFeature(SourceFeature source, FeatureCollector features) {
          features.point("stations")
            .setZoomRange(0, 14)
            .setAttr("name", source.getString("name"));
        }
      })
      .addGeoPackageSource("geopackage", TestUtils.pathToResource(inputFile), null)
      .setOutput(mbtiles)
      .run();

    try (Mbtiles db = Mbtiles.newReadOnlyDatabase(mbtiles)) {
      TestUtils.assertPassesArchiveCheck(db);
      Set<String> uniqueNames = new HashSet<>();
      long featureCount = 0;
      var tileMap = TestUtils.getTileMap(db);
      for (var tile : tileMap.values()) {
        for (var feature : tile) {
          feature.geometry().validate();
          featureCount++;
          uniqueNames.add((String) feature.attrs().get("name"));
        }
      }

      assertTrue(featureCount > 0);
      assertEquals(86, uniqueNames.size());
      assertTrue(uniqueNames.contains("Van Dörn Street"));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {
    "",
    "--write-threads=2 --process-threads=2 --feature-read-threads=2 --threads=4"
  })
  void testPlanetilerRunnerParquet(String args) throws Exception {
    Path mbtiles = tempDir.resolve("output.mbtiles");

    Planetiler.create(Arguments.fromArgs((args + " --tmpdir=" + tempDir.resolve("data")).split("\\s+")))
      .setProfile(new Profile.NullProfile() {
        @Override
        public void processFeature(SourceFeature source, FeatureCollector features) {
          features.polygon("buildings")
            .setZoomRange(0, 14)
            .setMinPixelSize(0)
            .setAttr("id", source.getString("id"));
        }
      })
      .addParquetSource("parquet", List.of(TestUtils.pathToResource("parquet").resolve("boston.parquet")))
      .setOutput(mbtiles)
      .run();

    try (Mbtiles db = Mbtiles.newReadOnlyDatabase(mbtiles)) {
      TestUtils.assertPassesArchiveCheck(db);
      Set<String> uniqueIds = new HashSet<>();
      long featureCount = 0;
      var tileMap = TestUtils.getTileMap(db);
      for (int z = 14; z >= 11; z--) {
        var coord = TileCoord.aroundLngLat(-71.07448, 42.35626, z);
        assertTrue(tileMap.containsKey(coord), "contain " + coord);
      }
      for (var tile : tileMap.values()) {
        for (var feature : tile) {
          feature.geometry().validate();
          featureCount++;
          uniqueIds.add((String) feature.attrs().get("id"));
        }
      }

      assertTrue(featureCount > 0);
      assertEquals(3, uniqueIds.size());
    }
  }

  @Test
  void testPlanetilerRunnerOvertureSource() throws Exception {
    Path mbtiles = tempDir.resolve("output.mbtiles");
    // Pre-populate the download directory with a real parquet file so we can test addOvertureSource
    // without hitting the network. The boston.parquet file contains building polygons near Boston.
    Path overtureDir = tempDir.resolve("overture-buildings");
    var dest = overtureDir.resolve("theme=buildings").resolve("type=building").resolve("part-00000.parquet");
    FileUtils.createParentDirectories(dest);
    Files.copy(TestUtils.pathToResource("parquet").resolve("boston.parquet"), dest);

    Planetiler.create(Arguments.fromArgs(
      "--tmpdir=" + tempDir.resolve("data"),
      // Override the download directory so addOvertureSource picks up our pre-placed file.
      // No --download flag here — we're verifying that existing files are processed correctly.
      "overture-buildings_path=" + overtureDir
    ))
      .setProfile(new Profile.NullProfile() {
        @Override
        public void processFeature(SourceFeature source, FeatureCollector features) {
          features.polygon("buildings")
            .setZoomRange(0, 14)
            .setMinPixelSize(0)
            .setAttr("id", source.getString("id"));
        }
      })
      .addOvertureSource("overture-buildings", "buildings", "building", overtureDir)
      .setOutput(mbtiles)
      .run();

    try (var db = com.onthegomap.planetiler.mbtiles.Mbtiles.newReadOnlyDatabase(mbtiles)) {
      TestUtils.assertPassesArchiveCheck(db);
      long featureCount = 0;
      for (var tile : TestUtils.getTileMap(db).values()) {
        for (var feature : tile) {
          feature.geometry().validate();
          featureCount++;
        }
      }
      assertTrue(featureCount > 0, "expected features from overture source");
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"streaming", "cached"})
  void testPlanetilerRunnerRemoteParquet(String mode) throws Exception {
    String url = "http://host/boston.parquet";
    var downloader = new StubDownloader(PlanetilerConfig.defaults())
      .put(url, Files.readAllBytes(TestUtils.pathToResource("parquet").resolve("boston.parquet")));
    // feature ids come from the file's path, so the local run reads the same path the remote one would cache to
    Path path = tempDir.resolve("sources").resolve("boston.parquet");
    Path remoteOutput = tempDir.resolve("remote.mbtiles");
    Path localOutput = tempDir.resolve("local.mbtiles");
    var profile = new Profile.NullProfile() {
      @Override
      public void processFeature(SourceFeature source, FeatureCollector features) {
        features.polygon("buildings")
          .setZoomRange(0, 14)
          .setMinPixelSize(0)
          .setAttr("id", source.getString("id"));
      }
    };

    Planetiler.create(Arguments.fromArgs("--tmpdir=" + tempDir.resolve("data"), "--download=" + mode))
      .setDownloader(downloader)
      .setProfile(profile)
      .addParquetSource("parquet", path, url)
      .setOutput(remoteOutput)
      .run();
    assertFalse(downloader.requests().isEmpty());
    assertEquals(mode.equals("cached"), Files.exists(path), "cached keeps a local copy, streaming doesn't");

    if (!Files.exists(path)) {
      FileUtils.createParentDirectories(path);
      Files.copy(TestUtils.pathToResource("parquet").resolve("boston.parquet"), path);
    }
    Planetiler.create(Arguments.fromArgs("--tmpdir=" + tempDir.resolve("data")))
      .setProfile(profile)
      .addParquetSource("parquet", List.of(path))
      .setOutput(localOutput)
      .run();

    try (
      Mbtiles remote = Mbtiles.newReadOnlyDatabase(remoteOutput);
      Mbtiles local = Mbtiles.newReadOnlyDatabase(localOutput)
    ) {
      TestUtils.assertPassesArchiveCheck(remote);
      TestUtils.assertPassesArchiveCheck(local);
      var tiles = TestUtils.getTileMap(local);
      assertFalse(tiles.isEmpty());
      assertEquals(tiles, TestUtils.getTileMap(remote));
    }
  }

  @ParameterizedTest
  @CsvSource({
    "full, false, true", "cached, false, true", "streaming, false, true",
    "full, true, true", "cached, true, true", "streaming, true, true",
    // the bounds come from the header of the downloaded file when the server can't send just the start of it
    "full, true, false", "streaming, true, false"
  })
  void testOvertureFilesListedForBoundsFromOsmFile(String mode, boolean downloadOsm, boolean ranges)
    throws IOException {
    Path localOsm = TestUtils.pathToResource("monaco-latest.osm.pbf");
    Path osmPath = downloadOsm ? tempDir.resolve("sources").resolve("monaco.osm.pbf") : localOsm;
    String osmUrl = "http://host/monaco.osm.pbf";
    List<Envelope> lookups = new CopyOnWriteArrayList<>();
    var downloader = new StubDownloader(PlanetilerConfig.defaults()).put(osmUrl, Files.readAllBytes(localOsm));
    if (!ranges) {
      downloader.ignoreRanges();
    }

    Planetiler.create(Arguments.fromArgs("--tmpdir=" + tempDir.resolve("data"), "--download=" + mode))
      .setDownloader(downloader)
      .setOvertureStac(recordingOvertureStac(lookups))
      .setProfile(new Profile.NullProfile())
      .addOsmSource("osm", osmPath, osmUrl)
      .addOvertureSource("overture-buildings", "buildings", "building", tempDir.resolve("overture"))
      .setOutput(tempDir.resolve("output.mbtiles"))
      .run();

    assertEquals(1, lookups.size());
    assertEquals(new OsmInputFile(localOsm).getLatLonBounds(), lookups.getFirst());
  }

  @Test
  void testPartiallyDownloadedInputs() throws Exception {
    Path parquet = tempDir.resolve("sources").resolve("boston.parquet");
    markAsPartialDownload(TestUtils.pathToResource("parquet").resolve("boston.parquet"), parquet);
    Path osm = tempDir.resolve("sources").resolve("monaco.osm.pbf");
    markAsPartialDownload(TestUtils.pathToResource("monaco-latest.osm.pbf"), osm);

    // parquet sources read the ranges a cached run fetched while offline
    Planetiler.create(Arguments.fromArgs("--tmpdir=" + tempDir.resolve("data"), "--download=false"))
      .setProfile((SourceFeature source, FeatureCollector features) -> features.polygon("buildings"))
      .addParquetSource("parquet", parquet, "http://host/boston.parquet")
      .setOutput(tempDir.resolve("parquet.mbtiles"))
      .run();

    // other sources can only be read complete
    var planetiler = Planetiler.create(Arguments.fromArgs("--tmpdir=" + tempDir.resolve("data"), "--download=false"))
      .setProfile(new Profile.NullProfile())
      .addOsmSource("osm", osm, "http://host/monaco.osm.pbf")
      .setOutput(tempDir.resolve("osm.mbtiles"));
    var exception = assertThrows(IllegalArgumentException.class, planetiler::run);
    assertTrue(exception.getMessage().contains("only partially downloaded"), exception.getMessage());
  }

  /** Copies {@code source} to {@code dest} with the files a partial {@code CachedRangeFile} leaves next to it. */
  private static void markAsPartialDownload(Path source, Path dest) throws IOException {
    FileUtils.createParentDirectories(dest);
    Files.copy(source, dest);
    long length = Files.size(dest);
    Files.writeString(CachedRangeFile.metaPath(dest), "{\"length\":" + length + "}");
    Files.writeString(CachedRangeFile.rangesPath(dest), "0 " + length + "\n");
  }

  /** Returns a STAC catalog without files that records the bounds of each lookup in {@code lookups}. */
  private static OvertureStac recordingOvertureStac(List<Envelope> lookups) {
    return new OvertureStac(new StubDownloader(PlanetilerConfig.defaults())) {
      @Override
      public List<String> getParquetUrls(String catalogUrl, String theme, String type, Bounds bounds, Path savedList,
        boolean refresh) {
        // copy since the bounds get updated in place once they are known
        lookups.add(new Envelope(bounds.latLon()));
        return List.of();
      }
    };
  }

  private void runWithProfile(Path tempDir, Profile profile, boolean force) {
    Planetiler.create(Arguments.of("tmpdir", tempDir, "force", Boolean.toString(force)))
      .setProfile(profile)
      .addOsmSource("osm", TestUtils.pathToResource("monaco-latest.osm.pbf"))
      .addNaturalEarthSource("ne", TestUtils.pathToResource("natural_earth_vector.sqlite"))
      .addShapefileSource("shapefile", TestUtils.pathToResource("shapefile.zip"))
      .addGeoPackageSource("geopackage", TestUtils.pathToResource("geopackage.gpkg.zip"), null)
      .setOutput(tempDir.resolve("output.mbtiles"))
      .run();
  }

  @Test
  void testPlanetilerMemoryCheck() {
    assertThrows(Exception.class, () -> runWithProfile(tempDir, new Profile.NullProfile() {
      @Override
      public long estimateIntermediateDiskBytes(long osmSize) {
        return Long.MAX_VALUE / 10L;
      }
    }, false)
    );
    assertThrows(Exception.class, () -> runWithProfile(tempDir, new Profile.NullProfile() {
      @Override
      public long estimateOutputBytes(long osmSize) {
        return Long.MAX_VALUE / 10L;
      }
    }, false)
    );
    assertThrows(Exception.class, () -> runWithProfile(tempDir, new Profile.NullProfile() {
      @Override
      public long estimateRamRequired(long osmSize) {
        return Long.MAX_VALUE / 10L;
      }
    }, false)
    );
  }

  @Test
  void testPlanetilerMemoryCheckForce() throws Exception {
    runWithProfile(tempDir, new Profile.NullProfile() {
      @Override
      public long estimateIntermediateDiskBytes(long osmSize) {
        return Long.MAX_VALUE / 10L;
      }
    }, true);
    runWithProfile(tempDir, new Profile.NullProfile() {
      @Override
      public long estimateOutputBytes(long osmSize) {
        return Long.MAX_VALUE / 10L;
      }
    }, true);
    runWithProfile(tempDir, new Profile.NullProfile() {
      @Override
      public long estimateRamRequired(long osmSize) {
        return Long.MAX_VALUE / 10L;
      }
    }, true);
  }

  @Test
  void testHandleProfileException() throws Exception {
    var results = runWithOsmElements(
      Map.of("threads", "1"),
      List.of(
        with(new OsmElement.Node(1, 0, 0), t -> t.setTag("attr", "value"))
      ),
      (in, features) -> {
        throw new IllegalStateException("intentional exception!") {

          // suppress stack trace in logs
          @Override
          public synchronized Throwable fillInStackTrace() {
            return this;
          }
        };
      }
    );

    assertSubmap(Map.of(), results.tiles);
  }


  private PlanetilerResults runForCompactTest(boolean compactDbEnabled) throws Exception {
    return runWithReaderFeatures(
      Map.of("threads", "1", "mbtiles-compact", Boolean.toString(compactDbEnabled)),
      List.of(
        newReaderFeature(WORLD_POLYGON, Map.of())
      ),
      (in, features) -> features.polygon("layer")
        .setZoomRange(0, 2)
        .setBufferPixels(1)
    );
  }

  @Test
  void testCompactDb() throws Exception {

    var compactResult = runForCompactTest(true);
    var nonCompactResult = runForCompactTest(false);

    assertEquals(nonCompactResult.tiles, compactResult.tiles);
    assertTrue(
      compactResult.tileDataCount() < compactResult.tiles.size(),
      "tileDataCount=%s should be less than tileCount=%s".formatted(
        compactResult.tileDataCount(), compactResult.tiles.size()
      )
    );
  }


  private PlanetilerResults runForMaxZoomTest(Map<String, String> attrs) throws Exception {
    double z8Pixel = 1d / (1 << 8) / 256d;
    double tileMiddle = 0.5 + Z14_WIDTH / 2;
    return runWithReaderFeatures(
      attrs,
      List.of(
        newReaderFeature(newLineString(worldCoordinateList(
          tileMiddle, tileMiddle,
          tileMiddle + z8Pixel / 2, tileMiddle
        )), Map.of())
      ),
      (in, features) -> features.line("layer").setBufferPixels(0).setZoomRange(0, 14)
    );
  }

  @Test
  void testRenderMaxzoom() throws Exception {

    var baseResult = runForMaxZoomTest(Map.of(
      "minzoom", "0",
      "maxzoom", "14")
    );
    var maxzoomResult = runForMaxZoomTest(Map.of(
      "minzoom", "0",
      "maxzoom", "8"
    ));
    var renderMaxzoomResult = runForMaxZoomTest(Map.of(
      "minzoom", "0",
      "maxzoom", "8",
      "render_maxzoom", "8"
    ));

    // the feature is too small to include at z8, unless z8 is the max zoom for rendering to support overzooming
    var z8Tile = TileCoord.ofXYZ((1 << 8) / 2, (1 << 8) / 2, 8);
    assertFalse(baseResult.tiles.containsKey(z8Tile));
    assertTrue(renderMaxzoomResult.tiles.containsKey(z8Tile));
    assertFalse(maxzoomResult.tiles.containsKey(z8Tile));
  }

  private PlanetilerResults runForBoundsTest(int minzoom, int maxzoom, String key, String value) throws Exception {
    return runForBoundsTest(minzoom, maxzoom, Map.of(key, value));
  }

  private PlanetilerResults runForBoundsTest(int minzoom, int maxzoom, Map<String, String> boundsArgs)
    throws Exception {
    var args = new HashMap<>(boundsArgs);
    args.put("threads", "1");
    return runWithReaderFeatures(
      args,
      List.of(
        newReaderFeature(WORLD_POLYGON, Map.of())
      ),
      (in, features) -> features.polygon("layer")
        .setZoomRange(minzoom, maxzoom)
        .setBufferPixels(0)
    );
  }

  @Test
  void testBoundFilters() throws Exception {
    var origResult = runForBoundsTest(0, 2, "", "");
    var bboxResult = runForBoundsTest(0, 2, "bounds", "1,-85.05113,180,-1");
    var polyResult = runForBoundsTest(0, 2, "polygon", TestUtils.pathToResource("bottomrightearth.poly").toString());

    assertEquals(1 + 4 + 16, origResult.tiles.size());
    assertEquals(Set.of(
      TileCoord.ofXYZ(0, 0, 0),
      TileCoord.ofXYZ(1, 1, 1),
      TileCoord.ofXYZ(2, 2, 2),
      TileCoord.ofXYZ(3, 2, 2),
      TileCoord.ofXYZ(2, 3, 2),
      TileCoord.ofXYZ(3, 3, 2)
    ), bboxResult.tiles.keySet());
    assertEquals(Set.of(
      TileCoord.ofXYZ(0, 0, 0),
      TileCoord.ofXYZ(1, 1, 1),
      // TileCoord.ofXYZ(2, 2, 2),  - omit since this one is outside of triangle
      TileCoord.ofXYZ(3, 2, 2),
      TileCoord.ofXYZ(2, 3, 2),
      TileCoord.ofXYZ(3, 3, 2)
    ), polyResult.tiles.keySet());

    // but besides the omitted tile, the rest should be the same
    bboxResult.tiles.remove(TileCoord.ofXYZ(2, 2, 2));
    assertEquals(bboxResult.tiles, polyResult.tiles);
  }

  @ParameterizedTest
  @CsvSource({
    "RETAIN_IMPORTANT_POINTS",
    "RETAIN_EFFECTIVE_AREAS",
    "RETAIN_WEIGHTED_EFFECTIVE_AREAS",
  })
  void testSimplePolygon(SimplifyMethod strategy) throws Exception {
    List<Coordinate> points = z14PixelRectangle(0, 40);

    var results = runWithReaderFeatures(
      Map.of("threads", "1"),
      List.of(
        newReaderFeature(newPolygon(points), Map.of())
      ),
      (in, features) -> features.polygon("layer")
        .setZoomRange(0, 14)
        .setBufferPixels(0)
        .setPixelTolerance(1)
        .setSimplifyMethod(strategy)
        .setMinPixelSize(10) // should only show up z14 (40) z13 (20) and z12 (10)
    );

    assertEquals(Map.ofEntries(
      newTileEntry(Z12_TILES / 2, Z12_TILES / 2, 12, List.of(
        feature(newPolygon(rectangleCoordList(0, 10)), Map.of())
      )),
      newTileEntry(Z13_TILES / 2, Z13_TILES / 2, 13, List.of(
        feature(newPolygon(rectangleCoordList(0, 20)), Map.of())
      )),
      newTileEntry(Z14_TILES / 2, Z14_TILES / 2, 14, List.of(
        feature(newPolygon(rectangleCoordList(0, 40)), Map.of())
      ))
    ), results.tiles);
  }

  @Test
  void testCentroidWithPolygonMinSize() throws Exception {
    List<Coordinate> points = z14PixelRectangle(0, 40);

    var results = runWithReaderFeatures(
      Map.of("threads", "1"),
      List.of(
        newReaderFeature(newPolygon(points), Map.of())
      ),
      (in, features) -> features.centroid("layer")
        .setZoomRange(0, 14)
        .setBufferPixels(0)
        .setMinPixelSize(10) // should only show up z14 (40) z13 (20) and z12 (10)
    );

    assertEquals(Map.ofEntries(
      newTileEntry(Z12_TILES / 2, Z12_TILES / 2, 12, List.of(
        feature(newPoint(5, 5), Map.of())
      )),
      newTileEntry(Z13_TILES / 2, Z13_TILES / 2, 13, List.of(
        feature(newPoint(10, 10), Map.of())
      )),
      newTileEntry(Z14_TILES / 2, Z14_TILES / 2, 14, List.of(
        feature(newPoint(20, 20), Map.of())
      ))
    ), results.tiles);
  }

  @Test
  void testCentroidWithLineMinSize() throws Exception {
    List<Coordinate> points = z14CoordinatePixelList(0, 4, 40, 4);

    var results = runWithReaderFeatures(
      Map.of("threads", "1"),
      List.of(
        newReaderFeature(newLineString(points), Map.of())
      ),
      (in, features) -> features.centroid("layer")
        .setZoomRange(0, 14)
        .setBufferPixels(0)
        .setMinPixelSize(10) // should only show up z14 (40) z13 (20) and z12 (10)
    );

    assertEquals(Map.ofEntries(
      newTileEntry(Z12_TILES / 2, Z12_TILES / 2, 12, List.of(
        feature(newPoint(5, 1), Map.of())
      )),
      newTileEntry(Z13_TILES / 2, Z13_TILES / 2, 13, List.of(
        feature(newPoint(10, 2), Map.of())
      )),
      newTileEntry(Z14_TILES / 2, Z14_TILES / 2, 14, List.of(
        feature(newPoint(20, 4), Map.of())
      ))
    ), results.tiles);
  }

  @Test
  void testAttributeMinSizeLine() throws Exception {
    List<Coordinate> points = z14CoordinatePixelList(0, 4, 40, 4);

    var results = runWithReaderFeatures(
      Map.of("threads", "1"),
      List.of(
        newReaderFeature(newLineString(points), Map.of())
      ),
      (in, features) -> features.line("layer")
        .setZoomRange(11, 14)
        .setBufferPixels(0)
        .setAttrWithMinSize("a", "1", 10)
        .setAttrWithMinSize("b", "2", 20)
        .setAttrWithMinSize("c", "3", 40)
        .setAttrWithMinSize("d", "4", 40, 0, 13) // should show up at z13 and above
    );

    assertEquals(Map.ofEntries(
      newTileEntry(Z11_TILES / 2, Z11_TILES / 2, 11, List.of(
        feature(newLineString(0, 0.5, 5, 0.5), Map.of())
      )),
      newTileEntry(Z12_TILES / 2, Z12_TILES / 2, 12, List.of(
        feature(newLineString(0, 1, 10, 1), Map.of("a", "1"))
      )),
      newTileEntry(Z13_TILES / 2, Z13_TILES / 2, 13, List.of(
        feature(newLineString(0, 2, 20, 2), Map.of("a", "1", "b", "2", "d", "4"))
      )),
      newTileEntry(Z14_TILES / 2, Z14_TILES / 2, 14, List.of(
        feature(newLineString(0, 4, 40, 4), Map.of("a", "1", "b", "2", "c", "3", "d", "4"))
      ))
    ), results.tiles);
  }

  @Test
  void testAttributeMinSizePoint() throws Exception {
    List<Coordinate> points = z14CoordinatePixelList(0, 4, 40, 4);

    var results = runWithReaderFeatures(
      Map.of("threads", "1"),
      List.of(
        newReaderFeature(newLineString(points), Map.of())
      ),
      (in, features) -> features.centroid("layer")
        .setZoomRange(11, 14)
        .setBufferPixels(0)
        .setAttrWithMinSize("a", "1", 10)
        .setAttrWithMinSize("b", "2", 20)
        .setAttrWithMinSize("c", "3", 40)
        .setAttrWithMinSize("d", "4", 40, 0, 13) // should show up at z13 and above
    );

    assertEquals(Map.ofEntries(
      newTileEntry(Z11_TILES / 2, Z11_TILES / 2, 11, List.of(
        feature(newPoint(2.5, 0.5), Map.of())
      )),
      newTileEntry(Z12_TILES / 2, Z12_TILES / 2, 12, List.of(
        feature(newPoint(5, 1), Map.of("a", "1"))
      )),
      newTileEntry(Z13_TILES / 2, Z13_TILES / 2, 13, List.of(
        feature(newPoint(10, 2), Map.of("a", "1", "b", "2", "d", "4"))
      )),
      newTileEntry(Z14_TILES / 2, Z14_TILES / 2, 14, List.of(
        feature(newPoint(20, 4), Map.of("a", "1", "b", "2", "c", "3", "d", "4"))
      ))
    ), results.tiles);
  }

  @Test
  void testBoundFiltersFill() throws Exception {
    var polyResultz8 = runForBoundsTest(8, 8, "polygon", TestUtils.pathToResource("bottomrightearth.poly").toString());

    int z8tiles = 1 << 8;
    assertFalse(polyResultz8.tiles.containsKey(TileCoord.ofXYZ(z8tiles * 3 / 4, z8tiles * 5 / 8, 8)));
    assertTrue(polyResultz8.tiles.containsKey(TileCoord.ofXYZ(z8tiles * 3 / 4, z8tiles * 7 / 8, 8)));
  }

  @Test
  void testBoundsAndPolygonFilters() throws Exception {
    var result = runForBoundsTest(0, 2, Map.of(
      "bounds", "1,-85.05113,90,-1",
      "polygon", TestUtils.pathToResource("bottomrightearth.poly").toString()
    ));

    assertEquals(Set.of(
      TileCoord.ofXYZ(0, 0, 0),
      TileCoord.ofXYZ(1, 1, 1),
      // TileCoord.ofXYZ(2, 2, 2), - within bounds but outside of triangle
      TileCoord.ofXYZ(2, 3, 2)
    // TileCoord.ofXYZ(3, 2, 2), TileCoord.ofXYZ(3, 3, 2) - within triangle but outside of bounds
    ), result.tiles.keySet());
  }

  @Test
  void testDefaultLanguages() {
    var planetiler = Planetiler.create(Arguments.of("languages", "default,en"))
      .setDefaultLanguages(List.of("jbo", "tlh"));
    var translations = planetiler.translations();
    assertTrue(translations.careAboutLanguage("jbo"));
    assertTrue(translations.careAboutLanguage("tlh"));
    assertTrue(translations.careAboutLanguage("en"));
    assertFalse(translations.careAboutLanguage("fr"));
  }

  @Test
  void testReuseFeatureDb() throws Exception {
    Path mbtiles = tempDir.resolve("output.mbtiles");
    Path mbtiles2 = tempDir.resolve("output2.mbtiles");
    Path tmpData = tempDir.resolve("data");

    var profile = new Profile.NullProfile() {
      @Override
      public void processFeature(SourceFeature source, FeatureCollector features) {
        features.point("points")
          .setZoomRange(0, 14)
          .setAttr("source", source.getSource());
      }
    };

    // first run: build feature DB and tiles
    Planetiler.create(Arguments.fromArgs("--tmpdir=" + tmpData, "--reuse_featuredb=true"))
      .setProfile(profile)
      .addGeoJsonSource("geojson", TestUtils.pathToResource("featurecollection.geojson"), null)
      .setOutput(mbtiles)
      .run();

    // second run: reuse feature DB, write to a different output
    Path missingSource = tmpData.resolve("missing.geojson");
    Planetiler.create(Arguments.fromArgs("--tmpdir=" + tmpData, "--reuse_featuredb=true", "--force=true"))
      .setProfile(profile)
      .addGeoJsonSource("geojson", missingSource, null)
      .setOutput(mbtiles2)
      .run();

    // both outputs should contain the same tiles
    try (
      Mbtiles db1 = Mbtiles.newReadOnlyDatabase(mbtiles);
      Mbtiles db2 = Mbtiles.newReadOnlyDatabase(mbtiles2)
    ) {
      TestUtils.assertPassesArchiveCheck(db1);
      TestUtils.assertPassesArchiveCheck(db2);
      assertEquals(TestUtils.getTileMap(db1), TestUtils.getTileMap(db2));
    }
    assertArrayEquals(Files.readAllBytes(mbtiles), Files.readAllBytes(mbtiles2));
  }

  @ParameterizedTest
  @ValueSource(strings = {"full", "streaming"})
  void testReuseFeatureDbWithOsmAndOvertureSources(String mode) throws Exception {
    Path tmpData = tempDir.resolve("data");
    List<Envelope> lookups = new CopyOnWriteArrayList<>();
    Path osmPath = TestUtils.pathToResource("monaco-latest.osm.pbf");
    BiFunction<Path, String, Path> run = (osm, output) -> {
      Path path = tempDir.resolve(output);
      Planetiler.create(Arguments.fromArgs("--tmpdir=" + tmpData, "--reuse_featuredb=true", "--force=true",
        "--download=" + mode))
        .setOvertureStac(recordingOvertureStac(lookups))
        .setProfile((SourceFeature source, FeatureCollector features) -> {
          if (source.isPoint() && source.hasTag("name")) {
            features.point("points").setZoomRange(0, 14).setAttr("name", source.getTag("name"));
          }
        })
        .addOsmSource("osm", osm)
        .addOvertureSource("overture-buildings", "buildings", "building", tempDir.resolve("overture"))
        .setOutput(path)
        .run();
      return path;
    };

    Path first = run.apply(osmPath, "output.mbtiles");
    // the reuse run gets the bounds and OSM header metadata of the first run without the .osm.pbf
    Path second = run.apply(tmpData.resolve("missing.osm.pbf"), "output2.mbtiles");

    // only full downloads list files when reusing the feature DB, since the range mode stages don't run
    assertEquals(mode.equals("full") ? 2 : 1, lookups.size());
    var osmBounds = new OsmInputFile(osmPath).getLatLonBounds();
    assertTrue(lookups.stream().allMatch(osmBounds::equals), lookups::toString);
    try (Mbtiles db = Mbtiles.newReadOnlyDatabase(first)) {
      TestUtils.assertPassesArchiveCheck(db);
      assertFalse(TestUtils.getTileMap(db).isEmpty());
      assertNotNull(db.metadataTable().getAll().get("planetiler:osm:osmosisreplicationseq"));
    }
    assertArrayEquals(Files.readAllBytes(first), Files.readAllBytes(second));
  }

  @FunctionalInterface
  private interface ReadableTileArchiveFactory {
    ReadableTileArchive create(Path p) throws IOException;
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testParquetSourceOverriddenWithShapefile(boolean overrideUrl) throws IOException {
    Path zip = TestUtils.pathToResource("water-polygons-split-3857.zip");
    String override = overrideUrl ? "--water-url=http://host/water.zip" : "--water-path=" + zip;
    var planetiler =
      Planetiler.create(Arguments.fromArgs("--tmpdir=" + tempDir.resolve("data"), "--download", override))
        .setDownloader(
          new StubDownloader(PlanetilerConfig.defaults()).put("http://host/water.zip", Files.readAllBytes(zip)))
        .setProfile(new Profile.NullProfile())
        .addParquetSource("water", tempDir.resolve("water.parquet"), "http://host/water.parquet")
        .setOutput(tempDir.resolve("output.mbtiles"));

    var exception = assertThrows(Planetiler.ExpectedFailureException.class, planetiler::run);
    // the message says what to do, and the cause is what stopped the run
    assertEquals((overrideUrl ? "http://host/water.zip" : zip.toString()) +
      " is not a valid parquet file, download it from http://host/water.parquet", exception.getMessage());
    assertEquals("Error occurred during stage water", exception.getCause().getMessage());
  }

  private Planetiler shapefileUrlsSource(List<String> urls, Set<Long> featureIds, String... args)
    throws IOException {
    byte[] zip = Files.readAllBytes(TestUtils.pathToResource("shapefile.zip"));
    var downloader = new StubDownloader(PlanetilerConfig.defaults());
    for (String url : urls) {
      downloader.put(url, zip);
    }
    List<String> allArgs = new ArrayList<>(List.of("--tmpdir=" + tempDir.resolve("data")));
    allArgs.addAll(List.of(args));
    return Planetiler.create(Arguments.fromArgs(allArgs.toArray(String[]::new)))
      .setDownloader(downloader)
      .setProfile((SourceFeature source, FeatureCollector features) -> featureIds.add(source.id()))
      .addShapefileMultiUrlSource("shapes", tempDir.resolve("shapes"), urls,
        ShapefileOptions.DEFAULT.withLowercaseAttributeNames(true))
      .setOutput(tempDir.resolve("output.mbtiles"));
  }

  @Test
  void testShapefileSourceFromSeveralUrls() throws IOException {
    Set<Long> featureIds = ConcurrentHashMap.newKeySet();
    shapefileUrlsSource(List.of("http://host/a/one.zip", "http://host/b/two.zip"), featureIds, "--download").run();

    assertTrue(Files.exists(tempDir.resolve("shapes").resolve("one.zip")));
    assertTrue(Files.exists(tempDir.resolve("shapes").resolve("two.zip")));
    // each zip holds the same 86 stations, and the second file's ids start after the first file's
    assertEquals(2 * 86, featureIds.size());
  }

  @Test
  void testShapefileSourceWithUrlsOnlyFromArguments() throws IOException {
    Set<Long> featureIds = ConcurrentHashMap.newKeySet();
    var downloader = new StubDownloader(PlanetilerConfig.defaults());
    downloader.put("http://host/a/one.zip", Files.readAllBytes(TestUtils.pathToResource("shapefile.zip")));
    Planetiler.create(Arguments.fromArgs(
      "--tmpdir=" + tempDir.resolve("data"),
      "--download",
      "--shapes-urls=http://host/a/one.zip"))
      .setDownloader(downloader)
      .setProfile((SourceFeature source, FeatureCollector features) -> featureIds.add(source.id()))
      .addShapefileMultiUrlSource("shapes", tempDir.resolve("shapes"), List.of())
      .setOutput(tempDir.resolve("output.mbtiles"))
      .run();

    assertEquals(86, featureIds.size());
  }

  @Test
  void testShapefileSourceFromSeveralUrlsRejectsSingleUrlArgument() {
    List<String> urls = List.of("http://host/a/one.zip", "http://host/b/two.zip");
    var exception = assertThrows(IllegalArgumentException.class,
      () -> shapefileUrlsSource(urls, Set.of(), "--shapes-url=http://host/all.sqlite.zip"));
    assertEquals("--shapes-url is not supported since shapes reads 2 files, set --shapes-urls (comma separated) or " +
      "--shapes-path to a .zip file containing all the shapefiles instead", exception.getMessage());
  }

  @Test
  void testShapefileSourceFromSeveralUrlsReadsNamedShapefilesFromOneZip() throws IOException {
    // natural_earth_shapefiles.zip is laid out like Natural Earth's package, with all 22 tables OpenMapTiles reads in
    // subdirectories, and only the 2 named like the URLs get read: 1 ocean polygon and 8 urban areas
    Path zip = TestUtils.pathToResource("natural_earth_shapefiles.zip");
    Set<Long> featureIds = ConcurrentHashMap.newKeySet();
    shapefileUrlsSource(List.of(
      "https://naciscdn.org/naturalearth/10m/physical/ne_10m_ocean.zip",
      "https://naciscdn.org/naturalearth/50m/cultural/ne_50m_urban_areas.zip"
    ), featureIds, "--shapes-path=" + zip).run();

    assertEquals(1 + 8, featureIds.size());
  }

  @Test
  void testShapefileSourceFromSeveralUrlsFailsOnZipWithoutThoseShapefiles() {
    Path zip = TestUtils.pathToResource("natural_earth_shapefiles.zip");
    List<String> urls = List.of(
      "https://naciscdn.org/naturalearth/10m/physical/ne_10m_ocean.zip",
      "https://naciscdn.org/naturalearth/10m/physical/ne_10m_rivers_lake_centerlines.zip",
      "https://naciscdn.org/naturalearth/10m/cultural/ne_10m_roads.zip"
    );

    var exception = assertThrows(FileFormatException.class,
      () -> shapefileUrlsSource(urls, Set.of(), "--shapes-path=" + zip));
    assertEquals(zip + " is missing 2 of the 3 shapefiles needed (ne_10m_rivers_lake_centerlines.shp, " +
      "ne_10m_roads.shp), set --shapes-path to a directory to download them into, or a .zip file containing them",
      exception.getMessage());
  }

  @Test
  void testShapefileSourceFromSeveralUrlsIgnoresDuplicatesOfShapefilesItDoesNotRead() throws IOException {
    // Natural Earth's full package has copies of tables in its tools/ directory, see #1743
    Path zip = naturalEarthZipWithOceanCopiesInTools();
    Set<Long> featureIds = ConcurrentHashMap.newKeySet();
    shapefileUrlsSource(List.of(
      "https://naciscdn.org/naturalearth/50m/cultural/ne_50m_urban_areas.zip"
    ), featureIds, "--shapes-path=" + zip).run();

    assertEquals(8, featureIds.size());
  }

  @Test
  void testShapefileSourceFromSeveralUrlsFailsOnDuplicatesOfShapefilesItReads() throws IOException {
    Path zip = naturalEarthZipWithOceanCopiesInTools();
    List<String> urls = List.of("https://naciscdn.org/naturalearth/10m/physical/ne_10m_ocean.zip");

    var exception = assertThrows(FileFormatException.class,
      () -> shapefileUrlsSource(urls, Set.of(), "--shapes-path=" + zip));
    assertEquals(zip + " contains more than one ne_10m_ocean.shp", exception.getMessage());
  }

  private Path naturalEarthZipWithOceanCopiesInTools() throws IOException {
    Path zip = tempDir.resolve("natural_earth_vector.zip");
    Files.copy(TestUtils.pathToResource("natural_earth_shapefiles.zip"), zip);
    try (var zipFs = FileSystems.newFileSystem(zip)) {
      for (String copyDir : List.of("tools/a", "tools/b")) {
        Files.createDirectories(zipFs.getPath(copyDir));
        for (String extension : List.of("shp", "shx", "dbf", "prj", "cpg")) {
          Files.copy(zipFs.getPath("10m_physical/ne_10m_ocean." + extension),
            zipFs.getPath(copyDir, "ne_10m_ocean." + extension));
        }
      }
    }
    return zip;
  }

  // files that sourcesFromEveryReader reads, by path under tempDir/sources (also their URL under http://host/)
  private static final Map<String, String> SOURCE_FILES = Map.of(
    "shapefile.zip", "shapefile.zip",
    "featurecollection.geojson", "featurecollection.geojson",
    "monaco.osm.pbf", "monaco-latest.osm.pbf",
    "geopackage.gpkg.zip", "geopackage.gpkg.zip",
    "boston.parquet", "parquet/boston.parquet",
    "overture/theme=buildings/type=building/boston.parquet", "parquet/boston.parquet"
  );

  @ParameterizedTest
  @ValueSource(strings = {"full", "streaming"})
  void testSourcesReadTogetherWhileDownloadingGiveSameOutput(String mode) throws Exception {
    Path actual = runSourcesFromEveryReader("actual.mbtiles", true, "--download=" + mode);
    // the way each source used to get read, one at a time from local files
    FileUtils.delete(tempDir.resolve("sources"));
    copySourceFiles();
    Path expected = runSourcesFromEveryReader("expected.mbtiles", false);

    try (
      Mbtiles expectedDb = Mbtiles.newReadOnlyDatabase(expected);
      Mbtiles actualDb = Mbtiles.newReadOnlyDatabase(actual)
    ) {
      TestUtils.assertPassesArchiveCheck(expectedDb);
      TestUtils.assertPassesArchiveCheck(actualDb);
      var tiles = TestUtils.getTileMap(expectedDb);
      assertEquals(Set.of("shapefile", "geojson", "osm", "geopackage", "parquet", "overture"),
        tiles.values().stream().flatMap(List::stream).map(feature -> feature.attrs().get("source"))
          .collect(Collectors.toSet()));
      assertEquals(tiles, TestUtils.getTileMap(actualDb));
    }
  }

  private void copySourceFiles() throws IOException {
    for (var file : SOURCE_FILES.entrySet()) {
      Path dest = tempDir.resolve("sources").resolve(file.getKey());
      FileUtils.createParentDirectories(dest);
      Files.copy(TestUtils.pathToResource(file.getValue()), dest);
    }
  }

  /** Runs a source of each type, with OSM in between so there are two groups of sources read together. */
  private Path runSourcesFromEveryReader(String output, boolean together, String... args) throws IOException {
    Path sources = tempDir.resolve("sources");
    var downloader = new StubDownloader(PlanetilerConfig.defaults());
    for (var file : SOURCE_FILES.entrySet()) {
      downloader.put("http://host/" + file.getKey(), Files.readAllBytes(TestUtils.pathToResource(file.getValue())));
    }
    List<String> allArgs = new ArrayList<>(List.of(args));
    // the parquet files are around Boston, far from Monaco
    allArgs.addAll(List.of("--tmpdir=" + tempDir.resolve("data"), "--bounds=world"));
    Path path = tempDir.resolve(output);
    var planetiler = Planetiler.create(Arguments.fromArgs(allArgs.toArray(String[]::new)));
    if (together) {
      planetiler.readSourcesTogether();
    }
    planetiler
      .setDownloader(downloader)
      .setOvertureStac(new OvertureStac(downloader) {
        @Override
        public List<ParquetFile> listParquetFiles(String catalogUrl, String theme, String type) {
          return List.of(new ParquetFile("http://host/overture/theme=buildings/type=building/boston.parquet", null));
        }
      })
      .setProfile((SourceFeature source, FeatureCollector features) -> {
        if (!source.getSource().equals("osm") || source.hasTag("name")) {
          features.centroid("features").setZoomRange(14, 14).setAttr("source", source.getSource());
        }
      })
      .addShapefileSource("shapefile", sources.resolve("shapefile.zip"), "http://host/shapefile.zip")
      .addGeoJsonSource("geojson", sources.resolve("featurecollection.geojson"),
        "http://host/featurecollection.geojson")
      .addOsmSource("osm", sources.resolve("monaco.osm.pbf"), "http://host/monaco.osm.pbf")
      .addGeoPackageSource("geopackage", sources.resolve("geopackage.gpkg.zip"), "http://host/geopackage.gpkg.zip")
      .addParquetSource("parquet", sources.resolve("boston.parquet"), "http://host/boston.parquet")
      .addOvertureSource("overture", "buildings", "building", sources.resolve("overture"))
      .setOutput(path)
      .run();
    return path;
  }

  @ParameterizedTest
  @CsvSource({"false, false", "true, false", "true, true"})
  void testReadSourcesTogetherAndWaitForPreviousSources(boolean together, boolean wait) {
    List<String> events = new CopyOnWriteArrayList<>();
    Path geojson = TestUtils.pathToResource("featurecollection.geojson");
    var planetiler = Planetiler.create(Arguments.fromArgs("--tmpdir=" + tempDir.resolve("data")))
      .setProfile(new Profile.NullProfile() {
        @Override
        public void processFeature(SourceFeature source, FeatureCollector features) {
          events.add("process " + source.getSource());
        }

        @Override
        public void finish(String sourceName, FeatureCollector.Factory featureCollectors,
          Consumer<FeatureCollector.Feature> next) {
          events.add("finish " + sourceName);
        }
      })
      .addGeoJsonSource("a", geojson, null);
    if (together) {
      planetiler.readSourcesTogether();
    }
    if (wait) {
      planetiler.waitForPreviousSources();
    }
    planetiler.addGeoJsonSource("b", geojson, null).setOutput(tempDir.resolve("output.mbtiles")).run();

    assertTrue(events.contains("process a"), events::toString);
    if (together && !wait) {
      // read together with b, so a finishes after b has been processed
      assertTrue(events.indexOf("finish a") > events.lastIndexOf("process b"), events::toString);
    } else {
      assertTrue(events.indexOf("finish a") < events.indexOf("process b"), events::toString);
    }
  }

  @Test
  void testExplicitOsmPathDoesNotGetDefaultAreaDownloadedIntoIt() {
    var downloader = new StubDownloader(PlanetilerConfig.defaults());
    Path typo = tempDir.resolve("typo.osm.pbf");
    var planetiler = Planetiler.create(Arguments.fromArgs("--tmpdir=" + tempDir.resolve("data"), "--download",
      "--osm-path=" + typo))
      .setDownloader(downloader)
      .setProfile(new Profile.NullProfile());

    var sources = tempDir.resolve("sources");
    var exception = assertThrows(IllegalArgumentException.class,
      () -> planetiler.addOsmSourceForArea("osm", sources, "monaco"));
    assertTrue(exception.getMessage().contains(typo + " does not exist. Set --area or --osm-url"),
      exception.getMessage());
    assertEquals(List.of(), downloader.requests());
  }

  @ParameterizedTest
  @ValueSource(strings = {"--area=monaco", "--osm-url=http://host/monaco.osm.pbf"})
  void testExplicitOsmPathCanBeDownloadedIntoWithExplicitSource(String arg) {
    var planetiler = Planetiler.create(Arguments.fromArgs("--tmpdir=" + tempDir.resolve("data"), "--download",
      "--osm-path=" + tempDir.resolve("custom.osm.pbf"), arg))
      .setProfile(new Profile.NullProfile());

    assertDoesNotThrow(() -> planetiler.addOsmSourceForArea("osm", tempDir.resolve("sources"), "monaco"));
  }

  @Test
  void testOsmSourceForArea() throws IOException {
    var downloader = new StubDownloader(PlanetilerConfig.defaults())
      .put("http://host/monaco.osm.pbf", Files.readAllBytes(TestUtils.pathToResource("monaco-latest.osm.pbf")));

    Planetiler.create(Arguments.fromArgs("--tmpdir=" + tempDir.resolve("data"), "--download", "--area=rhode island",
      "--osm-url=http://host/monaco.osm.pbf"))
      .setDownloader(downloader)
      .setProfile(new Profile.NullProfile())
      .addOsmSourceForArea("osm", tempDir.resolve("sources"), "monaco")
      .setOutput(tempDir.resolve("output.mbtiles"))
      .run();

    assertTrue(Files.exists(tempDir.resolve("sources").resolve("rhode_island.osm.pbf")));
  }

  @Test
  void testHelp() {
    var planetiler = Planetiler.create(Arguments.of())
      .setProfile(runner -> {
        runner.arguments().getBoolean("water", "include water", true);
        return new Profile.NullProfile() {
          @Override
          public String name() {
            return "Test";
          }

          @Override
          public String description() {
            return "a test profile";
          }
        };
      })
      .addOsmSourceForArea("osm", Path.of("data", "sources"), "monaco")
      .addShapefileSource("water", Path.of("data", "sources", "water.zip"), "https://example.com/water.zip")
      .setOutput(tempDir.resolve("output.pmtiles"));

    String help = planetiler.help(false);
    assertTrue(help.startsWith(ArgumentHelp.title() + "\n\n" + """
      Test: a test profile

      Build a region:
        %s
        %s

      Usage: %s

      Test options:
        --water=<bool>  include water [default: true]

      Input:
      """.formatted(ArgumentHelp.planetilerCommand("--area=monaco --output=monaco.pmtiles"),
      ArgumentHelp.planetilerCommand("--osm-path=my-region.osm.pbf --output=my-region.pmtiles"),
      ArgumentHelp.planetilerCommand("[options]"))), help);
    assertTrue(help.contains("Input:\n  --area=<name> "), help);
    assertTrue(help.contains("  -o, --output=<file> "), help);
    assertTrue(help.contains("""

        Sources  default path                 downloaded from
          osm    %-29sgeofabrik:monaco
          water  %-29sexample.com
      """.formatted(Path.of("data", "sources", "monaco.osm.pbf"), Path.of("data", "sources", "water.zip"))), help);
    assertTrue(help.contains("\nOutput:\n"), help);
    assertTrue(help.contains("\nProcessing:\n"), help);
    assertFalse(help.contains("--water-path"), help);
    assertTrue(help.endsWith("\nShow all options with --help-all\n"), help);

    String helpAll = planetiler.help(true);
    assertTrue(helpAll.contains("\nSources:\n"), helpAll);
    assertTrue(helpAll.contains("  --water-path=<file> "), helpAll);
  }

  @Test
  void testTilePostProcessorRunsOnTilesWithSameContents() throws Exception {
    ForwardingProfile profile = new ForwardingProfile() {
      @Override
      public String name() {
        return "test";
      }
    };
    profile.registerFeatureHandler((in, features) -> features.polygon("water")
      .setZoomRange(0, 6)
      .setAttr("kind", "ocean"));
    // a tile post-processor whose output depends on the tile coordinate, not only on the features in the tile
    profile.registerHandler(
      (ForwardingProfile.TilePostProcessor) (tileCoord, layers) -> tileCoord.x() % 2 == 1 ? Map.of() : layers);

    var results = runWithReaderFeaturesProfile(
      Map.of("threads", "1", "maxzoom", "6"),
      List.of(newReaderFeature(rectangle(-40, -40, 40, 40), Map.of())),
      profile
    );

    assertFalse(results.tiles.isEmpty());
    assertEquals(List.of(), results.tiles.keySet().stream().filter(tile -> tile.x() % 2 == 1).toList());
  }

  @Test
  void testExistingOutputNeedsForce() throws IOException {
    Path output = tempDir.resolve("output.pmtiles");
    Files.write(output, new byte[WriteablePmtiles.INIT_SECTION + 1]);
    var planetiler = Planetiler.create(Arguments.fromArgs("--tmpdir=" + tempDir.resolve("data")))
      .setProfile(new Profile.NullProfile())
      .addOsmSource("osm", TestUtils.pathToResource("monaco-latest.osm.pbf"))
      .setOutput(output);

    var exception = assertThrows(IllegalArgumentException.class, planetiler::run);
    assertEquals(FileUtils.displayPath(output) + " already exists, add --force to overwrite it.",
      exception.getMessage());
  }

  @ParameterizedTest
  @CsvSource({"output.pmtiles, 16384", "output.mbtiles, 4096"})
  void testOutputWithoutTilesGetsReplaced(String name, int size) throws IOException {
    // what the writer leaves when a run stops before the first tile, e.g. after Ctrl-C
    Path output = tempDir.resolve(name);
    Files.write(output, new byte[size]);

    Planetiler.create(Arguments.fromArgs("--tmpdir=" + tempDir.resolve("data")))
      .setProfile(new Profile.NullProfile())
      .addOsmSource("osm", TestUtils.pathToResource("monaco-latest.osm.pbf"))
      .setOutput(output)
      .run();
    assertTrue(Files.size(output) > size);
  }

  @ParameterizedTest
  @CsvSource({
    "'', true",
    "--download, true",
    "--offline, false",
    "--download=false, false"
  })
  void testMissingSourcesGetDownloadedUnlessOffline(String arg, boolean downloads) throws IOException {
    byte[] zip = Files.readAllBytes(TestUtils.pathToResource("shapefile.zip"));
    var downloader = new StubDownloader(PlanetilerConfig.defaults())
      .put("http://host/features.geojson", Files.readAllBytes(TestUtils.pathToResource("featurecollection.geojson")))
      .put("http://host/a.zip", zip)
      .put("http://host/b.zip", zip);
    Path sources = tempDir.resolve("sources");
    List<String> args = new ArrayList<>(List.of("--tmpdir=" + tempDir.resolve("data")));
    if (!arg.isEmpty()) {
      args.add(arg);
    }
    var planetiler = Planetiler.create(Arguments.fromArgs(args.toArray(String[]::new)))
      .setDownloader(downloader)
      .setProfile(new Profile.NullProfile())
      .addGeoJsonSource("geojson", sources.resolve("features.geojson"), "http://host/features.geojson")
      .addShapefileMultiUrlSource("shapefiles", sources.resolve("shapefiles"),
        List.of("http://host/a.zip", "http://host/b.zip"), ShapefileOptions.DEFAULT)
      .setOutput(tempDir.resolve("output.mbtiles"));

    if (downloads) {
      planetiler.run();
      assertTrue(Files.exists(sources.resolve("features.geojson")));
      assertTrue(Files.exists(sources.resolve("shapefiles").resolve("b.zip")));
    } else {
      var exception = assertThrows(IllegalArgumentException.class, planetiler::run);
      assertEquals("""
        2 sources are missing:
          geojson: %s
          shapefiles: %s/ (2 files)
        Run without %s to download them.""".formatted(
        FileUtils.displayPath(sources.resolve("features.geojson")),
        FileUtils.displayPath(sources.resolve("shapefiles")),
        arg), exception.getMessage());
      assertEquals(List.of(), downloader.requests());
    }
  }

  @ParameterizedTest
  @CsvSource({
    "false, '', 1",
    "true, '', 0",
    "true, --download, 1",
    "true, --refresh-sources, 1"
  })
  void testOvertureReadsMirrorOnDiskUnlessAskedToDownload(boolean mirrorOnDisk, String arg, int expectedLookups)
    throws IOException {
    Path overture = tempDir.resolve("overture");
    if (mirrorOnDisk) {
      Path file = overture.resolve("theme=buildings").resolve("type=building").resolve("boston.parquet");
      FileUtils.createParentDirectories(file);
      Files.copy(TestUtils.pathToResource("parquet").resolve("boston.parquet"), file);
    }
    List<Envelope> lookups = new CopyOnWriteArrayList<>();
    List<String> args = new ArrayList<>(List.of("--tmpdir=" + tempDir.resolve("data")));
    if (!arg.isEmpty()) {
      args.add(arg);
    }

    Planetiler.create(Arguments.fromArgs(args.toArray(String[]::new)))
      .setOvertureStac(recordingOvertureStac(lookups))
      .setProfile(new Profile.NullProfile())
      .addOsmSource("osm", TestUtils.pathToResource("monaco-latest.osm.pbf"))
      .addOvertureSource("overture-buildings", "buildings", "building", overture)
      .setOutput(tempDir.resolve("output.mbtiles"))
      .run();

    assertEquals(expectedLookups, lookups.size());
  }

  @Test
  void testUnknownOptionFailsBeforeTheRunStarts() {
    Path output = tempDir.resolve("output.mbtiles");
    var planetiler = Planetiler.create(Arguments.fromArgs("--tmpdir=" + tempDir.resolve("data"), "--maxzom=3"))
      .setProfile(new Profile.NullProfile())
      .addOsmSource("osm", TestUtils.pathToResource("monaco-latest.osm.pbf"))
      .setOutput(output);

    var exception = assertThrows(IllegalArgumentException.class, planetiler::run);
    assertTrue(exception.getMessage().startsWith("unknown option --maxzom (did you mean --maxzoom?)"),
      exception.getMessage());
    assertFalse(Files.exists(output));
  }
}
