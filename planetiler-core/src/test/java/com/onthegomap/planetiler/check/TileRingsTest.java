package com.onthegomap.planetiler.check;

import static com.onthegomap.planetiler.TestUtils.newPolygon;
import static com.onthegomap.planetiler.TestUtils.rectangleCoordList;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.junit.jupiter.api.Test;

class TileRingsTest {

  @Test
  void testGroupIntoPolygonsLikeMapLibre() {
    var noArea = newPolygon(0, 0, 1, 1, 2, 2, 0, 0).getExteriorRing();
    var exterior = newPolygon(rectangleCoordList(0, 10)).getExteriorRing();
    var hole = newPolygon(rectangleCoordList(2, 4).reversed()).getExteriorRing();
    assertEquals(List.of(100d, -4d, 0d),
      List.of(TileRings.signedArea(exterior), TileRings.signedArea(hole), Math.abs(TileRings.signedArea(noArea))));

    var polygons = TileRings.groupIntoPolygons(List.of(noArea, exterior, hole, noArea, exterior));
    assertEquals(List.of(exterior, hole, exterior), polygons.stream().flatMap(p -> TileRings.of(p).stream()).toList());
    assertEquals(2, polygons.size());

    // the first ring decides which winding is exterior
    assertEquals(2, TileRings.groupIntoPolygons(List.of(hole, exterior, hole)).size());
  }
}
