package com.onthegomap.planetiler.check;

import com.onthegomap.planetiler.geo.GeoUtils;
import java.util.ArrayList;
import java.util.List;
import org.locationtech.jts.algorithm.Area;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.LinearRing;
import org.locationtech.jts.geom.Polygon;

/** Utilities for looking at the rings of a vector tile polygon the way a renderer does. */
class TileRings {
  private TileRings() {}

  /** Returns the rings of a polygon or multipolygon in the order they are stored in the tile. */
  static List<LinearRing> of(Geometry polygons) {
    List<LinearRing> result = new ArrayList<>();
    for (int i = 0; i < polygons.getNumGeometries(); i++) {
      var polygon = (Polygon) polygons.getGeometryN(i);
      result.add(polygon.getExteriorRing());
      for (int j = 0; j < polygon.getNumInteriorRing(); j++) {
        result.add(polygon.getInteriorRingN(j));
      }
    }
    return result;
  }

  /** Returns the area of {@code ring}: positive for exterior rings and negative for holes in the vector tile spec. */
  static double signedArea(LinearRing ring) {
    // JTS assumes that y goes up, but in tiles it goes down.
    return -Area.ofRingSigned(ring.getCoordinateSequence());
  }

  /**
   * Groups {@code rings} into polygons the way MapLibre does: the first ring with a non-zero area decides which winding
   * order is exterior, and rings with zero area are dropped.
   */
  static List<Polygon> groupIntoPolygons(List<LinearRing> rings) {
    List<List<LinearRing>> polygons = new ArrayList<>();
    double exteriorSign = 0;
    for (var ring : rings) {
      double sign = Math.signum(signedArea(ring));
      if (exteriorSign == 0) {
        exteriorSign = sign;
      }
      if (sign != 0) {
        if (sign == exteriorSign) {
          polygons.add(new ArrayList<>());
        }
        polygons.getLast().add(ring);
      }
    }
    return polygons.stream().map(polygon -> GeoUtils.JTS_FACTORY.createPolygon(polygon.getFirst(),
      polygon.stream().skip(1).toArray(LinearRing[]::new))).toList();
  }
}
