package com.onthegomap.planetiler.geo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.onthegomap.planetiler.TestUtils;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.io.ParseException;
import org.locationtech.jts.io.WKTReader;

class MidpointSmootherTest {

  @ParameterizedTest
  @ValueSource(ints = {1, 2})
  void testMidpointsCollapseToOneCoordinate(int iterations) throws ParseException {
    double u = Math.nextUp(1.0);
    var triangle = new WKTReader().read("POLYGON((1 1, %s 1, 1 %s, 1 1))".formatted(u, u));
    assertTrue(new MidpointSmoother(0.5).setIters(iterations).apply(triangle).isEmpty());
  }

  @ParameterizedTest
  @CsvSource(value = {
    "POINT(1 1); POINT(1 1)",
    "LINESTRING(0 0, 10 10); LINESTRING(0 0, 10 10)",
    "LINESTRING(0 0, 10 0, 10 10); LINESTRING(0 0, 5 0, 10 5, 10 10)",
    "LINESTRING(0 0, 10 0, 10 10, 0 10); LINESTRING(0 0, 5 0, 10 5, 5 10, 0 10)",
    "POLYGON((0 0, 10 0, 10 10, 0 0)); POLYGON((5 0, 10 5, 5 5, 5 0))",
    "POLYGON((0 0, 10 0, 10 10, 0 10, 0 0)); POLYGON((5 0, 10 5, 5 10, 0 5, 5 0))",
  }, delimiter = ';')
  void testMidpointSmooth(String inWKT, String outWKT) throws ParseException {
    var reader = new WKTReader();
    Geometry in = reader.read(inWKT);
    Geometry out = reader.read(outWKT);
    assertEquals(
      TestUtils.round(out),
      TestUtils.round(new MidpointSmoother().setIters(1).apply(in))
    );
  }

  @ParameterizedTest
  @CsvSource(value = {
    "POINT(1 1); POINT(1 1)",
    "LINESTRING(0 0, 10 10); LINESTRING(0 0, 10 10)",
    "LINESTRING(0 0, 10 0, 10 10); LINESTRING(0 0, 2.5 0, 7.5 2.5, 10 7.5, 10 10)",
    "POLYGON((0 0, 10 0, 10 10, 0 0)); POLYGON ((7.5 2.5, 7.5 5, 5 2.5, 7.5 2.5))",
    "POLYGON((0 0, 10 0, 10 10, 0 10, 0 0)); POLYGON ((7.5 2.5, 7.5 7.5, 2.5 7.5, 2.5 2.5, 7.5 2.5))",
  }, delimiter = ';')
  void testMidpointSmoothTwice(String inWKT, String outWKT) throws ParseException {
    var reader = new WKTReader();
    Geometry in = reader.read(inWKT);
    Geometry out = reader.read(outWKT);
    assertEquals(
      TestUtils.round(out),
      TestUtils.round(new MidpointSmoother().setIters(2).apply(in))
    );
  }
}
