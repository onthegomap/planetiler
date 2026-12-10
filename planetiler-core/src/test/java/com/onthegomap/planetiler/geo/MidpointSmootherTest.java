package com.onthegomap.planetiler.geo;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.onthegomap.planetiler.TestUtils;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.io.ParseException;
import org.locationtech.jts.io.WKTReader;

class MidpointSmootherTest {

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

  // "u" is the next double after 1, so midpoints of edges between 1 and u round onto the same coordinate.
  @ParameterizedTest
  @CsvSource(value = {
    "1; POLYGON((1 1, u 1, 1 u, 1 1)); POLYGON EMPTY",
    "2; POLYGON((1 1, u 1, 1 u, 1 1)); POLYGON EMPTY",
    "1; POLYGON((1 1, u 1, 1 3, 1 1)); POLYGON EMPTY",
    "1; POLYGON((0 0, 4 0, 4 4, 0 4, 0 0), (1 1, 1 3, u 1, 1 1)); POLYGON((2 0, 4 2, 2 4, 0 2, 2 0))",
    "1; POLYGON((1 1, u 1, 1 3, 1 1), (1 1, 1 2, u 1, 1 1)); POLYGON EMPTY",
    "1; MULTIPOLYGON(((2 2, 6 2, 6 6, 2 6, 2 2)), ((1 1, u 1, 1 u, 1 1))); POLYGON((4 2, 6 4, 4 6, 2 4, 4 2))",
    "1; MULTIPOLYGON(((1 1, u 1, 1 u, 1 1))); MULTIPOLYGON EMPTY",
    "1; LINESTRING(1 1, u 1, 1 1); LINESTRING EMPTY",
    "1; MULTILINESTRING((0 0, 10 0, 10 10), (1 1, u 1, 1 1)); LINESTRING(0 0, 5 0, 10 5, 10 10)",
  }, delimiter = ';')
  void testCollapsedRingsAndLines(int iters, String inWKT, String outWKT) throws ParseException {
    var reader = new WKTReader();
    Geometry in = reader.read(inWKT.replace("u", Double.toString(Math.nextUp(1.0))));
    Geometry out = reader.read(outWKT);
    assertEquals(out, new MidpointSmoother().setIters(iters).apply(in));
  }
}
