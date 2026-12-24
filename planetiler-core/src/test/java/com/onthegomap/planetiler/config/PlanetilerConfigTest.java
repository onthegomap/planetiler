package com.onthegomap.planetiler.config;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class PlanetilerConfigTest {

  @ParameterizedTest
  @ValueSource(strings = {
    "--tile-format=mvt",
    "--tile-format=mvt --mlt-fsst=false",
    "--tile-format=mlt",
    "--tile-format=mlt --mlt-advanced",
    "--tile-format=mlt --mlt-tessellate-polygons",
    "--tile-format=mlt --mlt-fastpfor --mlt-fsst --mlt-reorder-features --mlt-shared-dict --exclude-ids --mlt-tessellate-polygons --mlt-polygon-outline",
  })
  void acceptsOptions(String args) {
    assertDoesNotThrow(() -> PlanetilerConfig.from(
      Arguments.fromArgs(args.split("\\s"))
    ));
  }

  @ParameterizedTest
  @ValueSource(strings = {
    "--mlt-fsst",
    "--mlt-fastpfor",
    "--mlt-tessellate-polygons",
    "--mlt-polygon-outline",
    "--mlt-reorder-features",
    "--mlt-shared-dict",
    "--mlt-advanced",
  })
  void rejectsMltOptionWithMvt(String mltOption) {
    var arguments = Arguments.fromArgs("--tile-format=mvt", mltOption);

    var error = assertThrows(IllegalArgumentException.class, () -> PlanetilerConfig.from(arguments));

    assertEquals("mlt_* options require tile_format=mlt, was mvt", error.getMessage());
  }

  @ParameterizedTest
  @CsvSource({
    "--tile-format=mlt --mlt-fsst, true, false",
    "--tile-format=mlt --mlt-fastpfor, false, true",
    "--tile-format=mlt --mlt-advanced, true, true",
  })
  void mltAdvancedEncodings(String args, boolean fsst, boolean fastPfor) {
    var config = PlanetilerConfig.from(
      Arguments.fromArgs(args.split("\\s"))
    );

    assertEquals(fsst, config.mltFsst());
    assertEquals(fastPfor, config.mltFastPfor());
  }

  @Test
  void skipZoomsParsing() {
    var empty = PlanetilerConfig.from(Arguments.fromArgs("--skip-zooms="));
    assertEquals(Set.of(), empty.skipZooms());
    assertFalse(empty.skipZoom(13));

    var parsed = PlanetilerConfig.from(Arguments.fromArgs("--skip-zooms= 11 , 13 , 13 "));
    assertEquals(Set.of(11, 13), parsed.skipZooms());
    assertTrue(parsed.skipZoom(11));
    assertTrue(parsed.skipZoom(13));
    assertFalse(parsed.skipZoom(12));
    assertTrue(parsed.toString().contains("skipZooms="), parsed.toString());
  }

  @Test
  void rejectsSkipZoomAtMinzoom() {
    var arguments = Arguments.fromArgs("--skip-zooms=0");

    var error = assertThrows(IllegalArgumentException.class, () -> PlanetilerConfig.from(arguments));

    assertTrue(error.getMessage().contains("--minzoom"), error.getMessage());
  }

  @Test
  void rejectsSkipZoomAtMaxzoom() {
    var arguments = Arguments.fromArgs("--skip-zooms=14");

    var error = assertThrows(IllegalArgumentException.class, () -> PlanetilerConfig.from(arguments));

    assertTrue(error.getMessage().contains("--maxzoom"), error.getMessage());
  }

  @ParameterizedTest
  @ValueSource(strings = {
    "--minzoom=5 --maxzoom=10 --skip-zooms=5",
    "--minzoom=5 --maxzoom=10 --skip-zooms=10",
    "--skip-zooms=abc",
  })
  void rejectsInvalidSkipZooms(String args) {
    var arguments = Arguments.fromArgs(args.split("\\s"));

    assertThrows(IllegalArgumentException.class, () -> PlanetilerConfig.from(arguments));
  }
}
