package com.onthegomap.planetiler.custommap;

import com.onthegomap.planetiler.TestUtils;
import com.onthegomap.planetiler.custommap.util.TestConfigurableUtils;
import com.onthegomap.planetiler.mbtiles.Mbtiles;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ConfiguredMapRelationTest {

  @TempDir
  static Path tmpDir;
  private static Mbtiles mbtiles;

  @BeforeAll
  public static void runPlanetiler() throws Exception {
    Path dbPath = tmpDir.resolve("output.mbtiles");
    ConfiguredMapMain.main(
      "--schema=" + TestConfigurableUtils.pathToTestResource("in_relation.yml"),
      "--osm_path=" + TestUtils.pathToResource("monaco-latest.osm.pbf"),
      "--tmp=" + tmpDir,
      "--output=" + dbPath
    );
    mbtiles = Mbtiles.newReadOnlyDatabase(dbPath);
  }

  @AfterAll
  public static void close() throws IOException {
    mbtiles.close();
  }

  @Test
  void testWayInSeveralRoutes() {
    // way 503434403 is in bus routes 1, 2 and N, ordered by relation ID
    TestUtils.assertFeatureNear(mbtiles, "bus_routes", Map.of("refs", "1;2;N"), 7.425452, 43.731573, 14, 14);
  }

  @Test
  void testStopNode() {
    // node 2185515252 is a stop of 6 routes
    TestUtils.assertFeatureNear(mbtiles, "bus_stops", Map.of(
      "name", "Place d'Armes (Port)",
      "refs", "1;2;4;6;3;N"
    ), 7.4203828, 43.7322344, 14, 14);
  }
}
