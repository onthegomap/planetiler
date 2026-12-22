package com.onthegomap.planetiler.custommap;

import static com.onthegomap.planetiler.TestUtils.newLineString;
import static com.onthegomap.planetiler.TestUtils.newPoint;
import static com.onthegomap.planetiler.TestUtils.newPolygon;
import static com.onthegomap.planetiler.TestUtils.rectangle;
import static java.util.Collections.emptyList;
import static org.junit.jupiter.api.Assertions.*;

import com.carrotsearch.hppc.LongArrayList;
import com.onthegomap.planetiler.FeatureCollector;
import com.onthegomap.planetiler.FeatureCollector.Feature;
import com.onthegomap.planetiler.Profile;
import com.onthegomap.planetiler.VectorTile;
import com.onthegomap.planetiler.config.Arguments;
import com.onthegomap.planetiler.config.PlanetilerConfig;
import com.onthegomap.planetiler.custommap.configschema.DataSourceType;
import com.onthegomap.planetiler.custommap.configschema.MergeLineStrings;
import com.onthegomap.planetiler.custommap.configschema.MergePolygons;
import com.onthegomap.planetiler.custommap.configschema.PostProcess;
import com.onthegomap.planetiler.custommap.configschema.SchemaConfig;
import com.onthegomap.planetiler.custommap.expression.ParseException;
import com.onthegomap.planetiler.custommap.util.TestConfigurableUtils;
import com.onthegomap.planetiler.geo.GeoUtils;
import com.onthegomap.planetiler.geo.GeometryException;
import com.onthegomap.planetiler.reader.SimpleFeature;
import com.onthegomap.planetiler.reader.SourceFeature;
import com.onthegomap.planetiler.reader.osm.OsmElement;
import com.onthegomap.planetiler.reader.osm.OsmReader;
import com.onthegomap.planetiler.reader.osm.OsmRelationInfo;
import com.onthegomap.planetiler.reader.osm.OsmSourceFeature;
import com.onthegomap.planetiler.stats.Stats;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.Lineal;
import org.locationtech.jts.geom.Polygonal;
import org.locationtech.jts.geom.Puntal;

class ConfiguredFeatureTest {
  private PlanetilerConfig planetilerConfig = PlanetilerConfig.defaults();

  private static final Function<String, Path> TEST_RESOURCE = TestConfigurableUtils::pathToTestResource;
  private static final Function<String, Path> SAMPLE_RESOURCE = TestConfigurableUtils::pathToSample;
  private static final Function<String, Path> TEST_INVALID_RESOURCE = TestConfigurableUtils::pathToTestInvalidResource;
  private static final OsmElement.Info OSM_INFO = new OsmElement.Info(2, 3, 4, 5, "user");

  private static final Map<String, Object> waterTags = Map.of(
    "natural", "water",
    "water", "pond",
    "name", "Little Pond",
    "test_zoom_tag", "test_zoom_value"
  );

  private static final Map<String, Object> motorwayTags = Map.of(
    "highway", "motorway",
    "layer", "1",
    "bridge", "yes",
    "tunnel", "yes"
  );

  private static final Map<String, Object> trunkTags = Map.of(
    "highway", "trunk",
    "toll", "yes"
  );

  private static final Map<String, Object> primaryTags = Map.of(
    "highway", "primary",
    "lanes", "2"

  );

  private static final Map<String, Object> highwayAreaTags = Map.of(
    "area:highway", "motorway",
    "layer", "1",
    "bridge", "yes",
    "surface", "asphalt"
  );

  private static final Map<String, Object> inputMappingTags = Map.of(
    "s_type", "string_val",
    "l_type", "1",
    "i_type", "1",
    "double_type", "1.5",
    "b_type", "yes",
    "d_type", "yes",
    "intermittent", "yes",
    "bridge", "yes"
  );

  private Profile loadConfig(Function<String, Path> pathFunction, String filename) {
    var staticAttributeConfig = pathFunction.apply(filename);
    var schema = SchemaConfig.load(staticAttributeConfig);
    var root = Contexts.buildRootContext(planetilerConfig.arguments(), schema.args());
    planetilerConfig = root.config();
    return new ConfiguredProfile(schema, root);
  }

  private ConfiguredProfile loadConfig(String config) {
    var schema = SchemaConfig.load(config);
    var root = Contexts.buildRootContext(planetilerConfig.arguments(), schema.args());
    planetilerConfig = root.config();
    return new ConfiguredProfile(schema, root);
  }

  private void testFeature(Function<String, Path> pathFunction, String schemaFilename, SourceFeature sf,
    Consumer<Feature> test, int expectedMatchCount) {
    var profile = loadConfig(pathFunction, schemaFilename);
    testFeature(sf, test, expectedMatchCount, profile);
  }

  private void testFeature(String config, SourceFeature sf, Consumer<Feature> test, int expectedMatchCount) {
    var profile = loadConfig(config);
    testFeature(sf, test, expectedMatchCount, profile);
  }


  private void testFeature(SourceFeature sf, Consumer<Feature> test, int expectedMatchCount, Profile profile) {
    var factory = new FeatureCollector.Factory(planetilerConfig, Stats.inMemory());
    var fc = factory.get(sf);

    profile.processFeature(sf, fc);

    var length = new AtomicInteger(0);

    fc.forEach(f -> {
      test.accept(f);
      length.incrementAndGet();
    });

    assertEquals(expectedMatchCount, length.get(), "Wrong number of features generated");
  }

  private void testPolygon(String config, Map<String, Object> tags,
    Consumer<Feature> test, int expectedMatchCount) {
    var sf =
      SimpleFeature.createFakeOsmFeature(newPolygon(0, 0, 1, 0, 1, 1, 0, 0), tags, "osm", null, 1, emptyList(),
        OSM_INFO);
    testFeature(config, sf, test, expectedMatchCount);
  }

  private void testPoint(String config, Map<String, Object> tags,
    Consumer<Feature> test, int expectedMatchCount) {
    var sf =
      SimpleFeature.createFakeOsmFeature(newPoint(0, 0), tags, "osm", null, 1, emptyList(), OSM_INFO);
    testFeature(config, sf, test, expectedMatchCount);
  }


  private void testLinestring(String config,
    Map<String, Object> tags, Consumer<Feature> test, int expectedMatchCount) {
    var sf =
      SimpleFeature.createFakeOsmFeature(newLineString(0, 0, 1, 0, 1, 1), tags, "osm", null, 1, emptyList(), OSM_INFO);
    testFeature(config, sf, test, expectedMatchCount);
  }

  private void testPolygon(Function<String, Path> pathFunction, String schemaFilename, Map<String, Object> tags,
    Consumer<Feature> test, int expectedMatchCount) {
    var sf =
      SimpleFeature.createFakeOsmFeature(newPolygon(0, 0, 1, 0, 1, 1, 0, 0), tags, "osm", null, 1, emptyList(),
        OSM_INFO);
    testFeature(pathFunction, schemaFilename, sf, test, expectedMatchCount);
  }

  private void testLinestring(Function<String, Path> pathFunction, String schemaFilename,
    Map<String, Object> tags, Consumer<Feature> test, int expectedMatchCount) {
    var sf =
      SimpleFeature.createFakeOsmFeature(newLineString(0, 0, 1, 0, 1, 1), tags, "osm", null, 1, emptyList(), OSM_INFO);
    testFeature(pathFunction, schemaFilename, sf, test, expectedMatchCount);
  }

  @Test
  void testFeaturePostProcessorNoop() throws GeometryException {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: point
      """;
    var profile = loadConfig(config);

    VectorTile.Feature feature = new VectorTile.Feature(
      "testLayer",
      1,
      VectorTile.encodeGeometry(GeoUtils.point(0, 0)),
      Map.of()
    );
    assertEquals(List.of(feature), profile.postProcessLayerFeatures("testLayer", 0, List.of(feature)));
  }

  @Test
  void testFeaturePostProcessorMergeLineStrings() throws GeometryException {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: point
        tile_post_process:
          merge_line_strings:
            min_length: 1
            tolerance: 5
            buffer: 10
      """;
    var profile = loadConfig(config);

    VectorTile.Feature feature = new VectorTile.Feature(
      "testLayer",
      1,
      VectorTile.encodeGeometry(GeoUtils.point(0, 0)),
      Map.of()
    );
    assertEquals(List.of(feature), profile.postProcessLayerFeatures("testLayer", 0, List.of(feature)));
  }

  @Test
  void testMergeLineStringMinLengthSetsBufferPixels() {
    testLinestring("""
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: line
        tile_post_process:
          merge_line_strings:
            min_length: 10
            min_length_at_max_zoom: 2
            tolerance: 5
            buffer: 6
      """, Map.of(), f -> {
      assertEquals(10, f.getBufferPixelsAtZoom(12));
      assertEquals(6, f.getBufferPixelsAtZoom(14));
    }, 1);
  }

  @Test
  void testFeaturePostProcessorMergePolygons() throws GeometryException {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: point
        tile_post_process:
          merge_polygons:
            min_area: 3
      """;
    var profile = loadConfig(config);

    VectorTile.Feature feature = new VectorTile.Feature(
      "testLayer",
      1,
      VectorTile.encodeGeometry(GeoUtils.point(0, 0)),
      Map.of()
    );
    assertEquals(List.of(feature), profile.postProcessLayerFeatures("testLayer", 0, List.of(feature)));
  }

  @Test
  void testStaticAttributeTest() {
    testPolygon(TEST_RESOURCE, "static_attribute.yml", waterTags, f -> {
      var attr = f.getAttrsAtZoom(14);
      assertEquals("aTestConstantValue", attr.get("natural"));
    }, 1);
  }

  @Test
  void testTagValueAttributeTest() {
    testPolygon(TEST_RESOURCE, "tag_attribute.yml", waterTags, f -> {
      var attr = f.getAttrsAtZoom(14);
      assertEquals("water", attr.get("natural"));
    }, 1);
  }

  @Test
  void testTagNullValueAttributeTest() {
    testPolygon(TEST_RESOURCE, "tag_attribute_null.yml", waterTags, f -> {
      var attr = f.getAttrsAtZoom(14);
      assertNull(attr.get("non_existent"));
      assertNull(attr.get("non_existent_typed"));
    }, 1);
  }

  @Test
  void testTagIncludeAttributeTest() {
    testPolygon(TEST_RESOURCE, "tag_include.yml", waterTags, f -> {
      var attr = f.getAttrsAtZoom(14);
      assertEquals("ok", attr.get("test_include"));
      assertFalse(attr.containsKey("test_exclude"));
    }, 1);
  }

  @Test
  void testZoomAttributeTest() {
    testPolygon(TEST_RESOURCE, "tag_include.yml", waterTags, f -> {
      var attr = f.getAttrsAtZoom(14);
      assertEquals("test_zoom_value", attr.get("test_zoom_tag"));

      attr = f.getAttrsAtZoom(11);
      assertNotEquals("test_zoom_value", attr.get("test_zoom_tag"));

      attr = f.getAttrsAtZoom(9);
      assertNotEquals("test_zoom_value", attr.get("test_zoom_tag"));
    }, 1);
  }

  @Test
  void testTagHighwayLinestringTest() {
    testLinestring(TEST_RESOURCE, "road_motorway.yml", motorwayTags, f -> {
      var attr = f.getAttrsAtZoom(14);
      assertEquals("motorway", attr.get("highway"));
    }, 1);
  }

  @Test
  void testTagTypeConversionTest() {
    testLinestring(TEST_RESOURCE, "road_motorway.yml", motorwayTags, f -> {
      var attr = f.getAttrsAtZoom(14);

      assertTrue(attr.containsKey("layer"), "Produce attribute layer");
      assertTrue(attr.containsKey("bridge"), "Produce attribute bridge");
      assertTrue(attr.containsKey("tunnel"), "Produce attribute tunnel");

      assertEquals(1L, attr.get("layer"), "Extract layer as LONG");
      assertEquals(true, attr.get("bridge"), "Extract bridge as tagValue BOOLEAN");
      assertEquals(true, attr.get("tunnel"), "Extract tunnel as constantValue BOOLEAN");
    }, 1);
  }

  @Test
  void testZoomFilterAttributeTest() {
    testLinestring(TEST_RESOURCE, "road_motorway.yml", motorwayTags, f -> {
      var attr = f.getAttrsAtZoom(14);
      assertTrue(attr.containsKey("bridge"), "Produce attribute bridge at z14");

      attr = f.getAttrsAtZoom(10);
      assertFalse(attr.containsKey("bridge"), "Don't produce attribute bridge at z10");
    }, 1);
  }

  @Test
  void testZoomFilterConditionalTest() {
    testLinestring(TEST_RESOURCE, "zoom_filter.yml", motorwayTags, f -> {
      var attr = f.getAttrsAtZoom(4);
      assertEquals("motorway", attr.get("highway"), "Produce attribute highway at z4");
    }, 1);

    testLinestring(TEST_RESOURCE, "zoom_filter.yml", trunkTags, f -> {
      assertEquals(5, f.getMinZoom());
      var attr = f.getAttrsAtZoom(5);
      assertEquals("trunk", attr.get("highway"), "Produce highway=trunk at z5");
      assertNull(attr.get("toll"), "Skip toll at z5");

      attr = f.getAttrsAtZoom(6);
      assertEquals("trunk", attr.get("highway"), "Produce highway=trunk at z6");

      attr = f.getAttrsAtZoom(8);
      assertEquals("yes", attr.get("toll"), "render toll at z8");
    }, 1);

    testLinestring(TEST_RESOURCE, "zoom_filter.yml", primaryTags, f -> {
      var attr = f.getAttrsAtZoom(6);
      assertNull(attr.get("highway"), "Skip highway=primary at z6");
      assertNull(attr.get("lanes"));

      attr = f.getAttrsAtZoom(7);
      assertEquals("primary", attr.get("highway"), "Produce highway=primary at z7");
      assertNull(attr.get("lanes"));

      attr = f.getAttrsAtZoom(12);
      assertEquals("primary", attr.get("highway"), "Produce highway=primary at z12");
      assertEquals(2L, attr.get("lanes"));
    }, 1);
  }

  @Test
  void testAllValuesInKey() {
    //Show that a key in includeWhen with no values matches all values
    testPolygon(SAMPLE_RESOURCE, "highway_areas.yml", highwayAreaTags, f -> {
      var attr = f.getAttrsAtZoom(14);
      assertEquals(true, attr.get("bridge"), "Produce bridge attribute");
      assertEquals("motorway", attr.get("highway"), "Produce highway area attribute");
      assertEquals("asphalt", attr.get("surface"), "Produce surface attribute");
      assertEquals(1L, attr.get("layer"), "Produce layer attribute");
    }, 1);
  }

  @Test
  void testInputMapping() {
    //Show that a key in includeWhen with no values matches all values
    testLinestring(TEST_RESOURCE, "data_type_attributes.yml", inputMappingTags, f -> {
      var attr = f.getAttrsAtZoom(14);
      assertEquals(true, attr.get("b_type"), "Produce boolean");
      assertEquals("string_val", attr.get("s_type"), "Produce string");
      assertEquals(1, attr.get("d_type"), "Produce direction");
      assertEquals(1L, attr.get("l_type"), "Produce long");
      assertEquals(1, attr.get("i_type"), "Produce integer");
      assertEquals(1.5, attr.get("double_type"), "Produce double");

      assertEquals("yes", attr.get("intermittent"), "Produce raw attribute");
      assertEquals(true, attr.get("is_intermittent"), "Produce and rename boolean");
      assertEquals(true, attr.get("bridge"), "Produce boolean from full structure");
    }, 1);
  }

  @ParameterizedTest
  @ValueSource(strings = {"natural:", "natural: [__any__]", "natural: __any__"})
  void testMatchAny(String filter) {
    testPolygon("""
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: polygon
          include_when:
            %s
      """.formatted(filter), Map.of(
      "natural", "water"
    ), feature -> {
    }, 1);
  }

  @Test
  void testExcludeValue() {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: polygon
          include_when:
            natural: water
          exclude_when:
            name: excluded
      """;
    testPolygon(config, Map.of(
      "natural", "water",
      "name", "name"
    ), feature -> {
    }, 1);
    testPolygon(config, Map.of(
      "natural", "water",
      "name", "excluded"
    ), feature -> {
    }, 0);
  }

  @ParameterizedTest
  @ValueSource(strings = {"''", "['']", "[null]"})
  void testRequireValue(String matchString) {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: polygon
          include_when:
            natural: water
          exclude_when:
            name: %s
      """.formatted(matchString);
    testPolygon(config, Map.of(
      "natural", "water",
      "name", "name"
    ), feature -> {
    }, 1);
    testPolygon(config, Map.of(
      "natural", "water"
    ), feature -> {
    }, 0);
    testPolygon(config, Map.of(
      "natural", "water",
      "name", ""
    ), feature -> {
    }, 0);
  }

  @Test
  void testMappingKeyValue() {
    testPolygon("""
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: polygon
          include_when:
            natural: water
          attributes:
          - key: key
            type: match_key
          - key: value
            type: match_value
      """, Map.of(
      "natural", "water"
    ), feature -> {
      assertEquals(Map.of(
        "key", "natural",
        "value", "water"
      ), feature.getAttrsAtZoom(14));
    }, 1);
  }

  @Test
  void testCoerceAttributeValue() {
    testPolygon("""
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: polygon
          attributes:
          - key: int
            type: integer
          - key: long
            type: long
          - key: double
            type: double
      """, Map.of(
      "int", "1",
      "long", "-1",
      "double", "1.5"
    ), feature -> {
      assertEquals(Map.of(
        "int", 1,
        "long", -1L,
        "double", 1.5
      ), feature.getAttrsAtZoom(14));
    }, 1);
  }

  @ParameterizedTest
  @CsvSource(value = {
    "1| 1",
    "1+1| 1+1",
    "${1+1}| 2",
    "${match_key + '=' + match_value}| natural=water",
    "${match_value.replace('ter', 'wa')}| wawa",
    "${feature.tags.natural}| water",
    "${feature.id}|1",
    "\\${feature.id}|${feature.id}",
    "\\\\${feature.id}|\\${feature.id}",
    "${feature.source}|osm",
    "${feature.source_layer}|null",
    "${feature.osm_changeset}|2",
    "${feature.osm_timestamp}|3",
    "${feature.osm_user_id}|4",
    "${feature.osm_version}|5",
    "${feature.osm_user_name}|user",
    "${feature.osm_type}|node",
    "${feature.osm_type.charAt(0)}|n",
    "${coalesce(feature.source_layer, 'missing')}|missing",
    "{match: {test: {natural: water}}}|test",
    "{match: {test: {natural: not_water}}}|null",
  }, delimiter = '|')
  void testExpressionValue(String expression, Object value) {
    testPoint("""
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: point
          include_when:
            natural: water
          attributes:
          - key: key
            value: %s
      """.formatted(expression), Map.of(
      "natural", "water"
    ), feature -> {
      var result = feature.getAttrsAtZoom(14).get("key");
      String resultString = result == null ? "null" : result.toString();
      assertEquals(value, resultString);
    }, 1);
  }

  @Test
  void testGetTag() {
    testPoint("""
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: point
          include_when:
            natural: water
          attributes:
          - key: key
            value:
              tag_value: natural
          - key: key2
            value:
              tag_value: intval
              type: integer
      """, Map.of(
      "natural", "water",
      "intval", "1"
    ), feature -> {
      assertEquals("water", feature.getAttrsAtZoom(14).get("key"));
      assertEquals(1, feature.getAttrsAtZoom(14).get("key2"));
    }, 1);
  }

  @ParameterizedTest
  @ValueSource(strings = {
    "",
    "tag_value: depth",
    "value: '${feature.tags[\"depth\"]}'",
    "value: '${feature.tags.get(\"depth\")}'"
  })
  void testGetInExpressionUsesTagMapping(String getter) {
    testPoint("""
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      tag_mappings:
        depth: long
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: point
          attributes:
          - key: depth
            %s
      """.formatted(getter), Map.of(
      "depth", "35"
    ), feature -> {
      assertEquals(35L, feature.getAttrsAtZoom(14).get("depth"));
    }, 1);
  }

  @ParameterizedTest
  @CsvSource(value = {
    "12|12",
    "${5+5}|10",
    "${match_key.size()}|7",
    "${value.size()}|5",
    "{default_value: 4, overrides: {3: {natural: water}}}|3",
    "{default_value: 4, overrides: {3: {natural: not_water}}}|4",
  }, delimiter = '|')
  void testAttributeMinZoomExpression(String expression, int minZoom) {
    testPoint("""
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: point
          include_when:
            natural: water
          attributes:
          - key: key
            value: value
            min_zoom: %s
      """.formatted(expression), Map.of(
      "natural", "water"
    ), feature -> {
      assertNull(feature.getAttrsAtZoom(minZoom - 1).get("key"));
      assertEquals("value", feature.getAttrsAtZoom(minZoom).get("key"));
    }, 1);
  }

  @Test
  void testMinZoomExpression() {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: point
          min_zoom:
            default_value: 4
            overrides:
            - if: '${feature.tags.has("a", "b")}'
              value: 5
          include_when:
            natural: water
      """;
    testPoint(config, Map.of(
      "natural", "water"
    ), feature -> {
      assertEquals(4, feature.getMinZoom());
    }, 1);
    testPoint(config, Map.of(
      "natural", "water",
      "a", "b"
    ), feature -> {
      assertEquals(5, feature.getMinZoom());
    }, 1);
  }

  @Test
  void testFallbackValue() {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: polygon
          include_when:
            natural: water
          attributes:
          - key: key
            value: 1
            include_when:
              otherkey: value
            else: 0
      """;
    testPolygon(config, Map.of(
      "natural", "water"
    ), feature -> {
      assertEquals(Map.of("key", 0), feature.getAttrsAtZoom(14));
    }, 1);
    testPolygon(config, Map.of(
      "natural", "water",
      "otherkey", "othervalue"
    ), feature -> {
      assertEquals(Map.of("key", 0), feature.getAttrsAtZoom(14));
    }, 1);
    testPolygon(config, Map.of(
      "natural", "water",
      "otherkey", "value"
    ), feature -> {
      assertEquals(Map.of("key", 1), feature.getAttrsAtZoom(14));
    }, 1);
  }

  @ParameterizedTest
  @CsvSource(value = {
    "\"${feature.tags.has('natural', 'water')}\"",
    "{__all__: [\"${feature.tags.has('natural', 'water')}\"]}",
  }, delimiter = '|')
  void testExpressionInMatch(String filter) {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: polygon
          include_when: %s
      """.formatted(filter);

    testPolygon(config, Map.of(
      "natural", "water"
    ), feature -> {
    }, 1);

    testPolygon(config, Map.of(
      "natural", "other"
    ), feature -> {
    }, 0);

    testPolygon(config, Map.of(
    ), feature -> {
    }, 0);
  }

  @Test
  void testExpressionAttrFilter() {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: polygon
          include_when:
            natural: water
            highway: motorway
          attributes:
          - key: key
            value: true
            include_when: ${ match_value.startsWith("wa") }
            else: false
      """;

    testPolygon(config, Map.of(
      "natural", "water"
    ), feature -> {
      assertEquals(true, feature.getAttrsAtZoom(14).get("key"));
    }, 1);

    testPolygon(config, Map.of(
      "highway", "motorway"
    ), feature -> {
      assertEquals(false, feature.getAttrsAtZoom(14).get("key"));
    }, 1);
  }

  @Test
  void testExpressionAttrFilterNoMatchingKey() {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: polygon
          include_when: ${ feature.tags.has("natural", "water") }
          attributes:
          - key: key
            value: true
            include_when: ${ coalesce(match_value, '').startsWith("wa") }
            else: false
      """;

    testPolygon(config, Map.of(
      "natural", "water"
    ), feature -> {
      assertEquals(false, feature.getAttrsAtZoom(14).get("key"));
    }, 1);
  }

  @Test
  void testGeometryTypeMismatch() {
    //Validate that a schema that filters on lines does not match on a polygon feature
    var sf =
      SimpleFeature.createFakeOsmFeature(newPolygon(0, 0, 1, 0, 1, 1, 0, 0), motorwayTags, "osm", null, 1,
        emptyList());

    testFeature(TEST_RESOURCE, "road_motorway.yml", sf, f -> {
    }, 0);
  }

  @Test
  void testSourceTypeMismatch() {
    //Validate that a schema only matches on the specified data source
    var sf =
      SimpleFeature.createFakeOsmFeature(newLineString(0, 0, 1, 0, 1, 1, 0, 0), highwayAreaTags, "not_osm", null, 1,
        emptyList());

    testFeature(SAMPLE_RESOURCE, "highway_areas.yml", sf, f -> {
    }, 0);
  }

  @Test
  void testInvalidSchemas() {
    testInvalidSchema("bad_geometry_type.yml", "Profile defined with invalid geometry type");
    testInvalidSchema("no_layers.yml", "Profile defined with no layers");
    testInvalidSchema("invalid_post_process.yml", "Profile defined with invalid post process element");
  }

  private void testInvalidSchema(String filename, String message) {
    assertThrows(RuntimeException.class, () -> loadConfig(TEST_INVALID_RESOURCE, filename), message);
  }

  @ParameterizedTest
  @ValueSource(strings = {
    "arg_value: argument",
    "value: '${ args.argument }'",
    "value: '${ args[\"argument\"] }'",
  })
  void testUseArgumentNotDefined(String string) {
    this.planetilerConfig = PlanetilerConfig.from(Arguments.of(Map.of(
      "argument", "value"
    )));
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: point
          include_when:
            natural: water
          attributes:
          - key: key
            %s
      """.formatted(string);

    testPoint(config, Map.of(
      "natural", "water"
    ), feature -> {
      assertEquals("value", feature.getAttrsAtZoom(14).get("key"));
    }, 1);
  }

  @ParameterizedTest
  @ValueSource(strings = {
    "arg_value: threads",
    "value: '${ args.threads }'",
    "value: '${ args[\"threads\"] }'",
  })
  void testOverrideArgument(String string) {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      args:
        threads: 2
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: point
          include_when:
            natural: water
          attributes:
          - key: key
            type: integer
            %s
      """.formatted(string);

    testPoint(config, Map.of(
      "natural", "water"
    ), feature -> {
      assertEquals(2, feature.getAttrsAtZoom(14).get("key"));
    }, 1);
  }

  @ParameterizedTest
  @CsvSource(value = {
    "include_when: '${ args.with_water }'|1",
    "include_when: '${ !args.with_water }'|0",
    "exclude_when: '${ args.with_water }'|0",
    "include_when: '${ args.with_water && feature.tags.natural == \"water\" }'|1",
  }, delimiter = '|')
  void testArgumentInFeatureFilter(String filter, int expectedFeatures) {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      args:
        with_water: true
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: point
          %s
      """.formatted(filter);

    testPoint(config, Map.of(
      "natural", "water"
    ), feature -> {
    }, expectedFeatures);
  }

  @Test
  void testDefineArgument() {
    this.planetilerConfig = PlanetilerConfig.from(Arguments.of(Map.of(
      "custom_overridden_arg", "test2",
      "custom_simple_overridden_int_arg", "3"
    )));
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      args:
        custom_int_arg:
          type: integer
          description: test arg out
          default: 12
        custom_boolean_arg:
          type: boolean
          description: test boolean arg out
          default: true
        custom_overridden_arg:
          default: test
        custom_simple_string_arg: value
        custom_simple_int_arg: 1
        custom_simple_double_arg: 1.5
        custom_simple_bool_arg: true
        custom_simple_overridden_int_arg: 2
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: point
          include_when:
            natural: water
          attributes:
          - key: int
            value: '${ args.custom_int_arg }'
          - key: bool
            value: '${ args["custom_boolean_arg"] }'
          - key: overridden
            arg_value: custom_overridden_arg
          - key: custom_simple_string_arg
            arg_value: custom_simple_string_arg
          - key: custom_simple_int_arg
            arg_value: custom_simple_int_arg
          - key: custom_simple_bool_arg
            arg_value: custom_simple_bool_arg
          - key: custom_simple_overridden_int_arg
            arg_value: custom_simple_overridden_int_arg
          - key: custom_simple_double_arg
            arg_value: custom_simple_double_arg
          - key: custom_simple_int_arg_as_string
            arg_value: custom_simple_int_arg
            type: string
      """;

    testPoint(config, Map.of(
      "natural", "water"
    ), feature -> {
      assertEquals(12L, feature.getAttrsAtZoom(14).get("int"));
      assertEquals(true, feature.getAttrsAtZoom(14).get("bool"));
      assertEquals("test2", feature.getAttrsAtZoom(14).get("overridden"));

      assertEquals("value", feature.getAttrsAtZoom(14).get("custom_simple_string_arg"));
      assertEquals(1, feature.getAttrsAtZoom(14).get("custom_simple_int_arg"));
      assertEquals("1", feature.getAttrsAtZoom(14).get("custom_simple_int_arg_as_string"));
      assertEquals(1.5, feature.getAttrsAtZoom(14).get("custom_simple_double_arg"));
      assertEquals(true, feature.getAttrsAtZoom(14).get("custom_simple_bool_arg"));
      assertEquals(3, feature.getAttrsAtZoom(14).get("custom_simple_overridden_int_arg"));
    }, 1);
  }

  @Test
  void testDefineArgumentsUsingExpressions() {
    this.planetilerConfig = PlanetilerConfig.from(Arguments.of(Map.of(
      "custom_overridden_arg", "test2",
      "custom_simple_overridden_int_arg", "3"
    )));
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      args:
        arg1:
          type: long
          description: test arg out
          default: '${ 2 - 1 }'
        arg2: '${ 2 - 1 }'
        arg3:
          default: '${ 2 - 1 }'
        arg4: ${ args.arg3 + 1 }
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: point
          attributes:
          - key: arg1
            arg_value: arg1
          - key: arg2
            arg_value: arg2
          - key: arg3
            arg_value: arg3
          - key: arg4
            arg_value: arg4
      """;

    testPoint(config, Map.of(), feature -> {
      assertEquals(1L, feature.getAttrsAtZoom(14).get("arg1"));
      assertEquals(1L, feature.getAttrsAtZoom(14).get("arg2"));
      assertEquals(1L, feature.getAttrsAtZoom(14).get("arg3"));
      assertEquals(2L, feature.getAttrsAtZoom(14).get("arg4"));
    }, 1);
  }

  @Test
  void testUseArgumentInSourceUrlPath() {
    var config = """
      args:
        area: rhode-island
        url: '${ "geofabrik:" + args.area }'
      sources:
        osm:
          type: osm
          url: '${ args.url }'
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: point
      """;
    this.planetilerConfig = PlanetilerConfig.from(Arguments.of(Map.of(
      "area", "boston"
    )));
    assertEquals(List.of(new Source(
      "osm",
      DataSourceType.OSM,
      "geofabrik:boston",
      null,
      null
    )), loadConfig(config).sources());

    this.planetilerConfig = PlanetilerConfig.from(Arguments.of(Map.of()));
    assertEquals(List.of(new Source(
      "osm",
      DataSourceType.OSM,
      "geofabrik:rhode-island",
      null,
      null
    )), loadConfig(config).sources());

    this.planetilerConfig = PlanetilerConfig.from(Arguments.of(Map.of()));
    assertEquals("geofabrik_rhode_island.osm.pbf", loadConfig(config).sources().get(0).defaultFileUrl());

    this.planetilerConfig = PlanetilerConfig.from(Arguments.of(Map.of(
      "url", "https://example.com/file.osm.pbf"
    )));
    assertEquals("example.com_file.osm.pbf", loadConfig(config).sources().get(0).defaultFileUrl());
  }

  @ParameterizedTest
  @CsvSource({
    "EPSG:3875, EPSG:3875",
    "${'EPSG:' + '3875'}, EPSG:3875",
  })
  void testSetProjection(String in, String out) {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          projection: %s
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: point
      """.formatted(in);

    this.planetilerConfig = PlanetilerConfig.from(Arguments.of(Map.of()));
    assertEquals(List.of(new Source(
      "osm",
      DataSourceType.OSM,
      "geofabrik:rhode-island",
      null,
      out
    )), loadConfig(config).sources());
  }

  @ParameterizedTest
  @CsvSource("""
    10,10
    ${10+1},11
    ${feature.tags.key},9
    """)
  void setMinSize(String input, double output) {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          min_size: %s
          geometry: line
      """.formatted(input);
    testLinestring(config, Map.of("key", 9), feature -> {
      assertEquals(output, feature.getMinPixelSizeAtZoom(11));
    }, 1);
  }

  @Test
  void testSchemaEmptyPostProcess() {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: point
      """;
    this.planetilerConfig = PlanetilerConfig.from(Arguments.of(Map.of()));
    assertNull(loadConfig(config).findFeatureLayer("testLayer").postProcess());
  }

  @Test
  void testSchemaPostProcessWithMergeLineStrings() {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: point
        tile_post_process:
          merge_line_strings:
            min_length: 1
            min_length_at_max_zoom: 0.125
            tolerance: 5
            tolerance_at_max_zoom: 0.0625
            buffer: 10
      """;
    this.planetilerConfig = PlanetilerConfig.from(Arguments.of(Map.of()));
    assertEquals(new PostProcess(
      new MergeLineStrings(
        1.0,
        0.125,
        5.0,
        0.0625,
        10.0
      ),
      null
    ), loadConfig(config).findFeatureLayer("testLayer").postProcess());
  }

  @Test
  void testSchemaPostProcessWithMergeLineStringsDefaults() {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: point
        tile_post_process:
          merge_line_strings:
            buffer: 10
      """;
    this.planetilerConfig = PlanetilerConfig.from(Arguments.of(Map.of()));
    assertEquals(new PostProcess(
      new MergeLineStrings(
        null,
        null,
        null,
        null,
        10.0
      ),
      null
    ), loadConfig(config).findFeatureLayer("testLayer").postProcess());
  }

  @Test
  void testSchemaPostProcessMergePolygonsTolerance() {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: point
        tile_post_process:
          merge_polygons:
            tolerance: 1.23
            tolerance_at_max_zoom: 0.123
      """;
    this.planetilerConfig = PlanetilerConfig.from(Arguments.of(Map.of()));
    assertEquals(new PostProcess(
      null,
      new MergePolygons(
        null,
        null,
        1.23,
        0.123
      )
    ), loadConfig(config).findFeatureLayer("testLayer").postProcess());
  }

  @Test
  void testSchemaPostProcessWithMergePolygons() {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: point
        tile_post_process:
          merge_polygons:
            min_area: 3
            min_area_at_max_zoom: 1
      """;
    this.planetilerConfig = PlanetilerConfig.from(Arguments.of(Map.of()));
    assertEquals(new PostProcess(
      null,
      new MergePolygons(
        3.0,
        1.0,
        null,
        null
      )
    ), loadConfig(config).findFeatureLayer("testLayer").postProcess());
  }

  @Test
  void testCentroid() {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: centroid
      """;
    this.planetilerConfig = PlanetilerConfig.from(Arguments.of(Map.of()));
    testPolygon(config, Map.of(
      "natural", "water"
    ), feature -> {
      assertInstanceOf(Puntal.class, feature.getGeometry());
    }, 1);
    testLinestring(config, Map.of(
      "natural", "water"
    ), feature -> {
      assertInstanceOf(Puntal.class, feature.getGeometry());
    }, 1);
    testPoint(config, Map.of(
      "natural", "water"
    ), feature -> {
      assertInstanceOf(Puntal.class, feature.getGeometry());
    }, 1);
  }

  @ParameterizedTest
  @ValueSource(strings = {"line_centroid", "point_on_line"})
  void testLineCentroid(String type) {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: %s
      """.formatted(type);
    this.planetilerConfig = PlanetilerConfig.from(Arguments.of(Map.of()));
    testLinestring(config, Map.of(
      "natural", "water"
    ), feature -> {
      assertInstanceOf(Puntal.class, feature.getGeometry());
    }, 1);
  }

  @ParameterizedTest
  @ValueSource(strings = {"geometry: any", ""})
  void testAnyGeometry(String expression) {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          %s
      """.formatted(expression).strip();
    this.planetilerConfig = PlanetilerConfig.from(Arguments.of(Map.of()));
    testLinestring(config, Map.of(
    ), feature -> {
      assertInstanceOf(Lineal.class, feature.getGeometry());
    }, 1);
    testPoint(config, Map.of(
    ), feature -> {
      assertInstanceOf(Puntal.class, feature.getGeometry());
    }, 1);
    testPolygon(config, Map.of(
    ), feature -> {
      assertInstanceOf(Polygonal.class, feature.getGeometry());
    }, 1);
  }

  @ParameterizedTest
  @ValueSource(strings = {"source: []", ""})
  void testAnySource(String expression) {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - geometry: point
          %s
      """.formatted(expression).strip();
    this.planetilerConfig = PlanetilerConfig.from(Arguments.of(Map.of()));
    testFeature(config, SimpleFeature.createFakeOsmFeature(newPoint(0, 0), Map.of(
    ), "osm", null, 1, emptyList(), OSM_INFO), feature -> {
      assertInstanceOf(Puntal.class, feature.getGeometry());
    }, 1);
    testFeature(config, SimpleFeature.createFakeOsmFeature(newPoint(0, 0), Map.of(
    ), "other", null, 1, emptyList(), OSM_INFO), feature -> {
      assertInstanceOf(Puntal.class, feature.getGeometry());
    }, 1);
  }

  @Test
  void testWikidataParse() {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: point
          attributes:
          - key: wikidata
            value: "${feature.tags.wikidata != null ? int(feature.tags.wikidata.replace('Q', '')) : 0}"
      """;
    this.planetilerConfig = PlanetilerConfig.from(Arguments.of(Map.of()));
    testPoint(config, Map.of(
      "wikidata", "Q235"
    ), feature -> {
      assertEquals(Map.of("wikidata", 235L), feature.getAttrsAtZoom(14));
    }, 1);
    testPoint(config, Map.of(
      "wikidata", "235"
    ), feature -> {
      assertEquals(Map.of("wikidata", 235L), feature.getAttrsAtZoom(14));
    }, 1);
    testPoint(config, Map.of(
    ), feature -> {
      assertEquals(Map.of("wikidata", 0L), feature.getAttrsAtZoom(14));
    }, 1);
  }

  @ParameterizedTest
  @CsvSource(value = {
    "${feature.id}: 1",
    "${feature.id + 1}: 2",
    "${feature.id}: [1, 3]",
    "${feature.source_layer}: layer",
    "${  feature .  source_layer  }: [layer, layer2]",
    "${feature.osm_changeset}: 2",
    "${feature.osm_version}: 5",
    "${feature.osm_timestamp}: 3",
    "${feature.osm_user_id}: 4",
    "${feature.osm_user_name}: user",
    "${feature.osm_type}: way",
  }, delimiter = '\t')
  void testLeftHandSideExpression(String matchString) {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          include_when:
            %s
      """.formatted(matchString);
    var sfMatch =
      SimpleFeature.createFakeOsmFeature(rectangle(0, 1), Map.of(), "osm", "layer", 1, emptyList(),
        new OsmElement.Info(2, 3, 4, 5, "user"));
    var sfNoMatch =
      SimpleFeature.createFakeOsmFeature(newPoint(0, 0), Map.of(), "osm", "other layer", 2, emptyList(),
        new OsmElement.Info(6, 7, 8, 9, "other user"));
    testFeature(config, sfMatch, any -> {
    }, 1);
    testFeature(config, sfNoMatch, any -> {
    }, 0);
  }


  @ParameterizedTest
  @CsvSource(value = {
    "${feature.osm_user_name}: __any__",
    "${feature.osm_user_name}: null",
    "${feature.source_layer}: __any__",
    "${feature.source_layer}: null",
  }, delimiter = '\t')
  void testLeftHandSideExpressionMatchAny(String matchString) {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          include_when:
            %s
      """.formatted(matchString);
    var sfMatch =
      SimpleFeature.createFakeOsmFeature(rectangle(0, 1), Map.of(), "osm", "layer", 1, emptyList(),
        new OsmElement.Info(2, 3, 4, 5, "user"));
    var sfNoMatch =
      SimpleFeature.createFakeOsmFeature(newPoint(0, 0), Map.of(), "osm", null, 2, emptyList(),
        new OsmElement.Info(6, 7, 8, 9, ""));
    testFeature(config, sfMatch, any -> {
    }, 1);
    testFeature(config, sfNoMatch, any -> {
    }, 0);
  }

  @ParameterizedTest
  @CsvSource(value = {
    "${feature.osm_user_name}: ''",
    "${feature.osm_user_name}: ['']",
    "${feature.source_layer}: ''",
    "${feature.source_layer}: ['']",
  }, delimiter = '\t')
  void testLeftHandSideExpressionMatchNone(String matchString) {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          include_when:
            %s
      """.formatted(matchString);
    var sfMatch =
      SimpleFeature.createFakeOsmFeature(rectangle(0, 1), Map.of(), "osm", "layer", 1, emptyList(),
        new OsmElement.Info(2, 3, 4, 5, "user"));
    var sfNoMatch =
      SimpleFeature.createFakeOsmFeature(newPoint(0, 0), Map.of(), "osm", null, 2, emptyList(),
        new OsmElement.Info(6, 7, 8, 9, ""));
    testFeature(config, sfMatch, any -> {
    }, 0);
    testFeature(config, sfNoMatch, any -> {
    }, 1);
  }

  @ParameterizedTest
  @CsvSource(value = {
    "feature.length('z0 px'); 3.0712E-5",
    "feature.length('z0 tiles'); 0.007862",
    "feature.length('m'); 314283",
    "feature.length('km'); 314.28",
    "feature.length('nm'); 169.7",
    "feature.length('ft'); 1031114",
    "feature.length('yd'); 343704",
    "feature.length('mi'); 195.287",
    "feature.bbox.area('mi2'); 19068",
    "feature.centroid.lat; 3",
    "feature.centroid.lon; 2",
    "feature.innermost_point.lat; 3",
    "feature.innermost_point(0.01).lat; 3",
    "feature.line_midpoint.lat; 3",
    "feature.point_along_line(0).lat; 2",
    "feature.point_along_line(1.0).lat; 4",
    "feature.partial_line(0.0, 0.1).centroid.lat; 2.1",
  }, delimiter = ';')
  void testGeometryAttributesLine(String expression, double expected) {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          attributes:
          - key: attr
            value: ${%s}
      """.formatted(expression);
    var sfMatch =
      SimpleFeature.createFakeOsmFeature(newLineString(1, 2, 3, 4), Map.of(), "osm", "layer", 1, emptyList(),
        new OsmElement.Info(2, 3, 4, 5, "user"));
    testFeature(config, sfMatch,
      any -> assertEquals(expected, (Double) any.getAttrsAtZoom(14).get("attr"), expected / 1e3), 1);
  }

  @ParameterizedTest
  @CsvSource(value = {
    "feature.point_along_line(0) == feature.point_along_line(0); true",
    "feature.point_along_line(0) == feature.point_along_line(0); true",
    "feature.point_along_line(0) == feature.point_along_line(1); true",
    "feature.point_along_line(0) == feature.point_along_line(0.5); false",
  }, delimiter = ';')
  void testGeometryAttributesLineBoolean(String expression, boolean expected) {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          attributes:
          - key: attr
            value: ${%s}
      """.formatted(expression);
    var sfMatch =
      SimpleFeature.createFakeOsmFeature(newLineString(1, 2, 3, 4, 1, 2), Map.of(), "osm", "layer", 1, emptyList(),
        new OsmElement.Info(2, 3, 4, 5, "user"));
    testFeature(config, sfMatch,
      any -> assertEquals(expected, any.getAttrsAtZoom(14).get("attr")), 1);
  }

  @ParameterizedTest
  @CsvSource(value = {
    "feature.area('z0 px2'); 1.17743E-10",
    "feature.area('z0 tiles'); 7.7164E-6",
    "feature.area('sm'); 1.2364E10",
    "feature.area('km2'); 12363",
    "feature.area('m2'); 12363000000",
    "feature.area('ft2'); 1.3308E11",
    "feature.area('a'); 1.23637E8",
    "feature.area('ac'); 3055141",
    "feature.area('acres'); 3055141",
    "feature.area('ha'); 1236371",
    "feature.area('mi2'); 4773.7",
    "feature.bbox.area('mi2'); 4773.7",
    "feature.centroid.lat; 0.5",
    "feature.centroid.lon; 0.5",
    "feature.centroid_if_convex.lon; 0.5",
    "feature.point_on_surface.lat; 0.5",
    "feature.innermost_point.lat; 0.5",
    "feature.validated_polygon.area('mi2'); 4773.7",
  }, delimiter = ';')
  void testGeometryAttributesArea(String expression, double expected) {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          attributes:
          - key: attr
            value: ${%s}
      """.formatted(expression);
    var sfMatch =
      SimpleFeature.createFakeOsmFeature(rectangle(0, 1), Map.of(), "osm", "layer", 1, emptyList(),
        new OsmElement.Info(2, 3, 4, 5, "user"));
    testFeature(config, sfMatch,
      any -> assertEquals(expected, (Double) any.getAttrsAtZoom(14).get("attr"), expected / 1e3), 1);
  }


  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testMatchOrdering(boolean withFallback) {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          attributes:
            - key: attr
              value:
              - if: {natural: tree}
                value: green
              - if: {historic: memorial}
                value: black
              - if: {tourism: viewpoint}
                value: green
              - if: ${%s}
                value: fallback

      """.formatted(withFallback ? "true" : "false");
    testFeature(config, SimpleFeature.createFakeOsmFeature(newPoint(0, 0), Map.of(
      "historic", "memorial",
      "tourism", "viewpoint"
    ), "osm", null, 1, emptyList(), OSM_INFO), feature -> assertEquals("black", feature.getAttrsAtZoom(14).get("attr")),
      1);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testSplitWays(boolean split) {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: %s
          include_when:
            highway:
            - motorway
            - footway
          exclude_when:
            footway:
            - sidewalk
          attributes:
            - key: from
              value: ${feature.osm_from_node_id}
            - key: to
              value: ${feature.osm_to_node_id}
      """.formatted(split ? "split_line" : "line");
    var profile = loadConfig(config);
    var way = new OsmElement.Way(1, Map.of(), LongArrayList.from(1, 2));
    assertFalse(profile.splitOsmWayAtIntersections(way));
    assertFalse(profile.splitOsmWayAtIntersections(way.withTags(Map.of(
      "waterway", "river"
    ))));


    assertEquals(split, profile.splitOsmWayAtIntersections(way.withTags(Map.of(
      "highway", "motorway"
    ))));
    assertEquals(split, profile.splitOsmWayAtIntersections(way.withTags(Map.of(
      "highway", "footway"
    ))));
    assertFalse(profile.splitOsmWayAtIntersections(way.withTags(Map.of(
      "highway", "footway",
      "footway", "sidewalk"
    ))));
  }


  @Test
  void testFromToNodeId() {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: line
          include_when:
            highway:
            - motorway
          attributes:
            - key: from
              value: ${feature.osm_from_node_id}
            - key: to
              value: ${feature.osm_to_node_id}
      """;

    class FakeWay extends SourceFeature implements OsmSourceFeature<OsmElement.Way> {

      private final OsmElement.Way way;

      protected FakeWay(OsmElement.Way way) {
        super(way.tags(), "osm", null, List.of(), way.id());
        this.way = way;
      }

      @Override
      public Geometry worldGeometry() {
        return GeoUtils.EMPTY_LINE;
      }

      @Override
      public Geometry latLonGeometry() {
        return GeoUtils.EMPTY_LINE;
      }

      @Override
      public boolean isPoint() {
        return false;
      }

      @Override
      public boolean canBePolygon() {
        return false;
      }

      @Override
      public boolean canBeLine() {
        return true;
      }

      @Override
      public OsmElement.Way originalElement() {
        return way;
      }
    }

    var way = new OsmElement.Way(1, Map.of("highway", "motorway"), LongArrayList.from(1, 2));
    testFeature(config, new FakeWay(way), feature -> {
      assertEquals(1L, feature.getAttrsAtZoom(14).get("from"));
      assertEquals(2L, feature.getAttrsAtZoom(14).get("to"));
    }, 1);
  }


  @ParameterizedTest
  @CsvSource(value = {
    "${feature.osm_user_name == 'user'}",
    "${feature.tags.key == 'value'}",
    "{ '${feature.osm_user_name}': 'user' }",
    "{ '${feature.tags.key}': 'value' }",
  }, delimiter = '\t')
  void testSplitWithExpression(String filter) {
    var config = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: split_line
          include_when: %s
      """.formatted(filter);
    var profile = loadConfig(config);
    assertFalse(profile.splitOsmWayAtIntersections(
      new OsmElement.Way(1, Map.of(), LongArrayList.from(1, 2),
        new OsmElement.Info(1L, 2L, 3, 4, "other_user"))));
    assertTrue(profile.splitOsmWayAtIntersections(new OsmElement.Way(1, Map.of(
      "key", "value"
    ), LongArrayList.from(1, 2), new OsmElement.Info(1L, 2L, 3, 4, "user"))));
  }

  @Test
  void testBuffer() {
    testPolygon("""
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        buffer: 5
        features:
        - source: osm
          geometry: polygon
      """, Map.of(
      "int", "1",
      "long", "-1",
      "double", "1.5"
    ), feature -> {
      assertEquals(5, feature.getBufferPixelsAtZoom(14));
    }, 1);
  }

  @ParameterizedTest
  @CsvSource({
    "100, 100",
    "${ feature.id }, 1",
  })
  void testId(String input, Long output) {
    String schema = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: polygon
          id: %s
      """.formatted(input);
    testPolygon(schema, Map.of(), feature -> {
      assertEquals(output, feature.getId());
    }, 1);
  }

  @Test
  void testPointLabelGrid() {
    String schema = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        buffer: 64
        features:
        - source: osm
          geometry: point
          point_label_grid:
            pixel_size:
              maxzoom: 8
              value: 32
            limit:
              maxzoom: 8
              value: 64
      """;
    testPoint(schema, Map.of(), feature -> {
      assertEquals(32, feature.getPointLabelGridPixelSizeAtZoom(8));
      assertEquals(0, feature.getPointLabelGridPixelSizeAtZoom(9));
      assertEquals(64, feature.getPointLabelGridLimitAtZoom(8));
      assertEquals(0, feature.getPointLabelGridLimitAtZoom(9));
    }, 1);
  }

  @ParameterizedTest
  @CsvSource({
    "sort_key: 100, 100",
    "sort_key: ${ feature.id }, 1",
    "sort_key_descending: 100, -101",
    "sort_key_descending: ${ feature.id }, -2",
  })
  void testSortKey(String input, Long output) {
    String schema = """
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: polygon
          %s
      """.formatted(input);
    testPolygon(schema, Map.of(), feature -> {
      assertEquals(output, feature.getSortKey());
    }, 1);
  }

  @ParameterizedTest
  @CsvSource(value = {
    "'', false",
    "'process_untagged_osm_nodes: false', false",
    "'process_untagged_osm_nodes: true', true",
  })
  void testIncludeUntaggedOsmNodes(String option, boolean expected) {
    var config = """
      %s
      sources:
        osm:
          type: osm
          url: geofabrik:rhode-island
          local_path: data/rhode-island.osm.pbf
      layers:
      - id: testLayer
        features:
        - source: osm
          geometry: point
      """.formatted(option);
    assertEquals(expected, loadConfig(config).processUntaggedOsmNodes());
  }

  private static final String OSM_SOURCES = """
    sources:
      osm:
        type: osm
        url: geofabrik:rhode-island
        local_path: data/rhode-island.osm.pbf
    """;

  private record Membership(long id, String role, Map<String, Object> tags) {}

  private static Membership rel(long id, String role, Map<String, Object> tags) {
    return new Membership(id, role, tags);
  }

  private List<Feature> processWithRelations(String layers, Geometry geometry, Map<String, Object> tags,
    Membership... memberships) {
    var profile = loadConfig(OSM_SOURCES + layers);
    // Runs each relation through pass 1 like OsmReader does, so only the relations the profile keeps are visible.
    List<OsmReader.RelationMember<OsmRelationInfo>> relations = new ArrayList<>();
    for (var membership : memberships) {
      var infos = profile.preprocessOsmRelation(
        new OsmElement.Relation(membership.id(), new HashMap<>(membership.tags()), List.of()));
      if (infos != null) {
        infos.forEach(info -> relations.add(new OsmReader.RelationMember<>(membership.role(), info)));
      }
    }
    var sourceFeature = SimpleFeature.createFakeOsmFeature(geometry, tags, "osm", null, 1, relations, OSM_INFO);
    var features = new FeatureCollector.Factory(planetilerConfig, Stats.inMemory()).get(sourceFeature);
    profile.processFeature(sourceFeature, features);
    List<Feature> result = new ArrayList<>();
    features.forEach(result::add);
    return result;
  }

  private Map<String, Map<String, Object>> attrsByLayer(String layers, Geometry geometry, Map<String, Object> tags,
    Membership... memberships) {
    Map<String, Map<String, Object>> result = new TreeMap<>();
    for (var feature : processWithRelations(layers, geometry, tags, memberships)) {
      result.put(feature.getLayer(), feature.getAttrsAtZoom(14));
    }
    return result;
  }

  @Test
  void testInRelationRouteSegments() {
    var layers = """
      layers:
      - id: rail
        features:
        - source: osm
          geometry: line
          include_when:
            __all__:
              railway: rail
              __in_relation__:
                route: [train, railway]
          attributes:
          - key: routes
            value: '${ feature.relations.map(r, has(r.tags.name), r.tags.name).join(";") }'
      """;
    var line = newLineString(0, 0, 1, 1);

    assertEquals(Map.of("rail", Map.of("routes", "RE1;RB23")), attrsByLayer(layers, line, Map.of("railway", "rail"),
      rel(1, "", Map.of("route", "train", "name", "RE1")),
      rel(2, "", Map.of("route", "railway", "name", "RB23")),
      rel(3, "", Map.of("route", "bus", "name", "Bus 1")),
      rel(4, "", Map.of("route", "train"))));
    assertEquals(Map.of("rail", Map.of()), attrsByLayer(layers, line, Map.of("railway", "rail"),
      rel(4, "", Map.of("route", "train"))));
    assertEquals(Map.of(), attrsByLayer(layers, line, Map.of("railway", "rail")));
    assertEquals(Map.of(), attrsByLayer(layers, line, Map.of("highway", "primary"),
      rel(1, "", Map.of("route", "train", "name", "RE1"))));
  }

  @Test
  void testInRelationStopsByRole() {
    var layers = """
      layers:
      - id: stops
        features:
        - source: osm
          geometry: point
          include_when:
            __in_relation__:
              route: bus
              role: [stop, stop_entry_only]
          attributes:
          - key: stops
            value: '${ feature.relations.map(r, has(r.tags.ref), r.tags.ref + ":" + r.role).join(";") }'
      """;
    var point = newPoint(0, 0);

    assertEquals(Map.of("stops", Map.of("stops", "1:stop;5:stop_entry_only")), attrsByLayer(layers, point, Map.of(),
      rel(1, "stop", Map.of("route", "bus", "ref", "1")),
      rel(2, "platform", Map.of("route", "bus", "ref", "2")),
      rel(4, "stop", Map.of("route", "bus")),
      rel(5, "stop_entry_only", Map.of("route", "bus", "ref", "5"))));
    assertEquals(Map.of(), attrsByLayer(layers, point, Map.of(),
      rel(1, "platform", Map.of("route", "bus", "ref", "1")),
      rel(3, "stop", Map.of("route", "train", "ref", "RE1"))));
  }

  @Test
  void testInRelationScripts() {
    var layers = """
      layers:
      - id: in_both
        features:
        - source: osm
          geometry: line
          include_when:
            __all__:
            - __in_relation__: '${ relation.id == 1 }'
            - __in_relation__: '${ relation.id == 2 }'
          attributes:
          - key: ids
            value: '${ feature.relations.map(r, string(r.id)).join(";") }'
      - id: national
        features:
        - source: osm
          geometry: line
          include_when:
            __in_relation__: '${ relation.tags.network in ["icn", "ncn"] }'
      - id: stops
        features:
        - source: osm
          geometry: line
          include_when:
            __in_relation__:
              route: bus
              __all__: [ '${ relation.role == "stop" }' ]
      """;
    var line = newLineString(0, 0, 1, 1);

    assertEquals(Map.of("in_both", Map.of("ids", "1;2")), attrsByLayer(layers, line, Map.of(),
      rel(1, "", Map.of()),
      rel(2, "", Map.of()),
      rel(3, "", Map.of())));
    assertEquals(Map.of(), attrsByLayer(layers, line, Map.of(), rel(2, "", Map.of()), rel(3, "", Map.of())));
    assertEquals(Map.of("national", Map.of()), attrsByLayer(layers, line, Map.of(),
      rel(1, "", Map.of("network", "ncn"))));
    assertEquals(Map.of("stops", Map.of()), attrsByLayer(layers, line, Map.of(),
      rel(4, "stop", Map.of("route", "bus"))));
    assertEquals(Map.of(), attrsByLayer(layers, line, Map.of(), rel(4, "platform", Map.of("route", "bus"))));
  }

  @Test
  void testInRelationWithAnyAndNot() {
    var layers = """
      layers:
      - id: rail
        features:
        - source: osm
          geometry: line
          include_when:
            __any__:
              railway: rail
              __in_relation__:
                route: train
          exclude_when:
            __in_relation__:
              route: train
              state: disused
          attributes:
          - key: in_route
            value: '${ size(feature.relations) > 0 }'
      - id: transit_stops
        features:
        - source: osm
          geometry: line
          include_when:
            __in_relation__:
              __any__:
              - { route: bus, role: stop }
              - { route: train, role: platform }
      """;
    var line = newLineString(0, 0, 1, 1);

    assertEquals(Map.of("rail", Map.of("in_route", false)), attrsByLayer(layers, line, Map.of("railway", "rail")));
    assertEquals(Map.of("rail", Map.of("in_route", true)), attrsByLayer(layers, line, Map.of(),
      rel(1, "", Map.of("route", "train"))));
    assertEquals(Map.of(), attrsByLayer(layers, line, Map.of("railway", "rail"),
      rel(1, "", Map.of("route", "train", "state", "disused"))));
    // the role and the route have to come from the same relation
    assertEquals(Map.of("rail", Map.of("in_route", true)), attrsByLayer(layers, line, Map.of(),
      rel(1, "stop", Map.of("route", "train")),
      rel(2, "platform", Map.of("route", "bus"))));
    assertEquals(Map.of("transit_stops", Map.of()), attrsByLayer(layers, line, Map.of(),
      rel(2, "stop", Map.of("route", "bus"))));
  }

  @Test
  void testInRelationInAttributesAndMinZoom() {
    var layers = """
      layers:
      - id: boundaries
        features:
        - source: osm
          geometry: line
          min_zoom:
            default_value: 8
            overrides:
              2:
                __in_relation__:
                  admin_level: 2
          include_when:
            boundary: administrative
          attributes:
          - key: disputed
            value: true
            include_when:
              __in_relation__:
                boundary: disputed
            else: false
      """;
    var line = newLineString(0, 0, 1, 1);
    var tags = Map.<String, Object>of("boundary", "administrative");

    var features = processWithRelations(layers, line, tags,
      rel(1, "", Map.of("boundary", "administrative", "admin_level", "2")),
      rel(2, "", Map.of("boundary", "disputed")));
    assertEquals(1, features.size());
    assertEquals(2, features.getFirst().getMinZoom());
    assertEquals(Map.of("disputed", true), features.getFirst().getAttrsAtZoom(14));

    features = processWithRelations(layers, line, tags);
    assertEquals(8, features.getFirst().getMinZoom());
    assertEquals(Map.of("disputed", false), features.getFirst().getAttrsAtZoom(14));
  }

  @Test
  void testInRelationPass1() {
    var profile = loadConfig(OSM_SOURCES + """
      layers:
      - id: stops
        features:
        - source: osm
          geometry: split_line
          include_when:
            __in_relation__:
              route: bus
              role: stop
      """);
    var bus = new OsmElement.Relation(1, new HashMap<>(Map.of("route", "bus")), List.of());

    // pass 1 keeps relations before member roles are known
    var infos = profile.preprocessOsmRelation(bus);
    assertEquals(1, infos.size());
    assertEquals(1, ((MatchedRelation) infos.getFirst()).filters().size());
    assertEquals(List.of(), profile.preprocessOsmRelation(new OsmElement.Relation(2,
      new HashMap<>(Map.of("route", "train")), List.of())));
    assertEquals(List.of(), loadConfig(OSM_SOURCES + """
      layers:
      - id: stops
        features:
        - source: osm
          geometry: line
          include_when:
            route: bus
      """).preprocessOsmRelation(bus));
    // ways get split in pass 1, before relation memberships are known
    var way = new OsmElement.Way(3);
    way.nodes().add(1, 2);
    assertTrue(profile.splitOsmWayAtIntersections(way));
  }

  @Test
  void testFeatureRelationsNeedsInRelation() {
    var config = OSM_SOURCES + """
      layers:
      - id: boundaries
        features:
        - source: osm
          geometry: line
          include_when:
            boundary: administrative
          attributes:
          - key: admin_level
            value: '${ min(feature.relations.map(r, int(r.tags.admin_level))) }'
      """;
    var exception = assertThrows(ParseException.class, () -> loadConfig(config));
    assertTrue(exception.getMessage().startsWith("feature.relations needs an __in_relation__"), exception.getMessage());
  }

  @Test
  void testInRelationPass1KeepsTagsThatAreRead() {
    var layers = """
      layers:
      - id: routes
        features:
        - source: osm
          geometry: line
          include_when:
            __in_relation__:
              route: bus
              __any__:
              - '${ relation.tags.network == "local" }'
              - role: main
          attributes:
          - key: refs
            value: '${ feature.relations.map(r, has(r.tags.ref), r.tags.ref).join(";") }'
          - %s
      """;
    var tags = Map.<String, Object>of("route", "bus", "network", "local", "ref", "1", "name", "Bus 1", "operator", "x");
    var bus = new OsmElement.Relation(1, new HashMap<>(tags), List.of());

    // the feature's own name tag doesn't need the relation's
    var kept = ((MatchedRelation) loadConfig(OSM_SOURCES + layers.formatted("key: name"))
      .preprocessOsmRelation(bus).getFirst()).tags();
    for (String key : List.of("route", "network", "ref")) {
      assertEquals(tags.get(key), kept.get(key), key);
    }
    assertFalse(kept.containsKey("operator"), kept.toString());

    // a dynamic key or a whole relation as a value needs every tag
    for (String value : List.of("feature.relations.map(r, r.tags[feature.tags.key])", "feature.relations")) {
      var keptForValue = ((MatchedRelation) loadConfig(OSM_SOURCES + layers.formatted(
        "{ key: tag, value: '${ " + value + " }' }"))
        .preprocessOsmRelation(bus).getFirst()).tags();
      assertEquals(tags, keptForValue, value);
    }
  }
}
