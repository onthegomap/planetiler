package com.onthegomap.planetiler.check;

import com.carrotsearch.hppc.IntArrayList;
import com.onthegomap.planetiler.geo.GeoUtils;
import com.onthegomap.planetiler.geo.GeometryType;
import com.onthegomap.planetiler.util.ZigZag;
import java.util.ArrayList;
import java.util.List;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.LinearRing;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.geom.Polygonal;
import org.locationtech.jts.geom.impl.PackedCoordinateSequence;
import vector_tile.VectorTileProto;

/**
 * A line or polygon ring of an encoded vector tile feature in integer tile coordinates, without the closing point.
 * <p>
 * Checks read these instead of the JTS geometries from {@code VectorTile} so that they see the rings the way a renderer
 * does, before anything normalizes or drops them.
 */
@SuppressWarnings("java:S6218") // never compared or hashed
record TileRing(int[] xs, int[] ys) {

  private static final int MOVE_TO = 1;
  private static final int LINE_TO = 2;
  private static final int CLOSE_PATH = 7;

  /**
   * Returns the lines or rings of {@code feature}, or an empty list for points.
   *
   * @throws IllegalArgumentException if its geometry commands aren't what the vector tile spec allows for its type
   */
  static List<TileRing> decode(VectorTileProto.Tile.Feature feature) {
    return new Decoder(feature).decode();
  }

  /** Returns the rings of {@code polygons} in the order they are stored in the tile. */
  static List<TileRing> fromJts(Polygonal polygons) {
    List<TileRing> result = new ArrayList<>();
    var geometry = (Geometry) polygons;
    for (int i = 0; i < geometry.getNumGeometries(); i++) {
      var polygon = (Polygon) geometry.getGeometryN(i);
      result.add(fromJts(polygon.getExteriorRing()));
      for (int j = 0; j < polygon.getNumInteriorRing(); j++) {
        result.add(fromJts(polygon.getInteriorRingN(j)));
      }
    }
    return result;
  }

  private static TileRing fromJts(LinearRing ring) {
    var coords = ring.getCoordinateSequence();
    int size = coords.size() - 1; // without the closing point
    int[] xs = new int[size];
    int[] ys = new int[size];
    for (int i = 0; i < size; i++) {
      xs[i] = (int) coords.getX(i);
      ys[i] = (int) coords.getY(i);
    }
    return new TileRing(xs, ys);
  }

  /**
   * Groups {@code rings} into polygons (an exterior ring followed by its holes) the way MapLibre does: the first ring
   * with a non-zero area decides which winding order is exterior, and rings with zero area are dropped.
   */
  static List<List<TileRing>> groupIntoPolygons(List<TileRing> rings) {
    List<List<TileRing>> polygons = new ArrayList<>();
    int exteriorSign = 0;
    for (TileRing ring : rings) {
      int sign = Long.signum(ring.twiceArea());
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
    return polygons;
  }

  /** Returns a JTS polygon for an exterior ring followed by its holes. */
  static Polygon toJts(List<TileRing> polygon) {
    LinearRing[] holes = polygon.stream().skip(1).map(TileRing::toJts).toArray(LinearRing[]::new);
    return GeoUtils.JTS_FACTORY.createPolygon(polygon.getFirst().toJts(), holes);
  }

  private LinearRing toJts() {
    double[] coords = new double[(size() + 1) * 2];
    for (int i = 0; i <= size(); i++) {
      coords[i * 2] = xs[i % size()];
      coords[i * 2 + 1] = ys[i % size()];
    }
    return GeoUtils.JTS_FACTORY.createLinearRing(new PackedCoordinateSequence.Double(coords, 2, 0));
  }

  int size() {
    return xs.length;
  }

  /**
   * Returns twice the signed area: positive for exterior rings and negative for holes according to the vector tile
   * spec.
   */
  long twiceArea() {
    long result = 0;
    for (int i = 0, prev = size() - 1; i < size(); prev = i++) {
      result += (long) xs[prev] * ys[i] - (long) xs[i] * ys[prev];
    }
    return result;
  }

  private static class Decoder {
    private final VectorTileProto.Tile.Feature feature;
    private final IntArrayList xs = new IntArrayList();
    private final IntArrayList ys = new IntArrayList();
    private int position = 0;
    private int x = 0;
    private int y = 0;

    Decoder(VectorTileProto.Tile.Feature feature) {
      this.feature = feature;
    }

    List<TileRing> decode() {
      var type = GeometryType.valueOf(feature.getType());
      List<TileRing> result = new ArrayList<>();
      if (type == GeometryType.POINT) {
        readPoints(readCommand(MOVE_TO));
        require(position == feature.getGeometryCount(), "more commands after the points");
      } else {
        require(type == GeometryType.LINE || type == GeometryType.POLYGON, "unknown geometry type");
        do {
          result.add(readLineOrRing(type == GeometryType.POLYGON));
        } while (position < feature.getGeometryCount());
      }
      return result;
    }

    private TileRing readLineOrRing(boolean isRing) {
      xs.clear();
      ys.clear();
      int numStarts = readCommand(MOVE_TO);
      require(numStarts == 1, "more than one MoveTo in a row");
      readPoints(numStarts);
      readPoints(readCommand(LINE_TO));
      if (isRing) {
        require(xs.size() >= 3, "ring with less than 3 points");
        require(readCommand(CLOSE_PATH) == 1, "more than one ClosePath in a row");
      }
      return new TileRing(xs.toArray(), ys.toArray());
    }

    private int readCommand(int expected) {
      require(position < feature.getGeometryCount(), "ends too early");
      int commandAndCount = feature.getGeometry(position++);
      int command = commandAndCount & 0x7;
      int count = commandAndCount >>> 3;
      require(command == expected && count > 0, "expected command " + expected + " but got " + command + " x" + count);
      return count;
    }

    private void readPoints(int count) {
      require(count <= (feature.getGeometryCount() - position) / 2, "ends too early");
      for (int i = 0; i < count; i++) {
        x += ZigZag.decode(feature.getGeometry(position++));
        y += ZigZag.decode(feature.getGeometry(position++));
        xs.add(x);
        ys.add(y);
      }
    }

    private static void require(boolean condition, String problem) {
      if (!condition) {
        throw new IllegalArgumentException(problem);
      }
    }
  }
}
