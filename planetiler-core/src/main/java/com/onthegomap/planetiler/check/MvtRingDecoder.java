package com.onthegomap.planetiler.check;

import com.carrotsearch.hppc.DoubleArrayList;
import com.onthegomap.planetiler.geo.GeoUtils;
import com.onthegomap.planetiler.util.ZigZag;
import java.util.ArrayList;
import java.util.List;
import org.locationtech.jts.geom.LinearRing;
import org.locationtech.jts.geom.impl.PackedCoordinateSequence;
import vector_tile.VectorTileProto;

/**
 * Decodes the geometry of a vector tile feature, and fails on anything that the
 * <a href="https://github.com/mapbox/vector-tile-spec/tree/master/2.1#43-geometry-encoding">vector tile spec</a> does
 * not allow.
 */
class MvtRingDecoder {
  // VectorTile also decodes geometries, but it tolerates many malformed ones that this needs to report.

  private static final int MOVE_TO = 1;
  private static final int LINE_TO = 2;
  private static final int CLOSE_PATH = 7;

  private final VectorTileProto.Tile.Feature feature;
  private int position = 0;
  private int x = 0;
  private int y = 0;

  private MvtRingDecoder(VectorTileProto.Tile.Feature feature) {
    this.feature = feature;
  }

  /**
   * Returns the rings of {@code feature} in the order they are stored, or an empty list if it is not a polygon.
   *
   * @throws IllegalArgumentException if its geometry is malformed
   */
  static List<LinearRing> decode(VectorTileProto.Tile.Feature feature) {
    return new MvtRingDecoder(feature).decode();
  }

  private List<LinearRing> decode() {
    List<LinearRing> rings = new ArrayList<>();
    switch (feature.getType()) {
      case POINT -> {
        readPoints(readCommand(MOVE_TO));
        require(!hasNext(), "more commands after the points");
      }
      case LINESTRING -> {
        do {
          readLine();
        } while (hasNext());
      }
      case POLYGON -> {
        do {
          rings.add(readRing());
        } while (hasNext());
      }
      default -> throw new IllegalArgumentException("unknown geometry type");
    }
    return rings;
  }

  private LinearRing readRing() {
    var coords = readLine();
    require(coords.size() >= 6, "ring with less than 3 points");
    require(readCommand(CLOSE_PATH) == 1, "more than one ClosePath in a row");
    coords.add(coords.get(0), coords.get(1));
    return GeoUtils.JTS_FACTORY.createLinearRing(new PackedCoordinateSequence.Double(coords.toArray(), 2, 0));
  }

  private DoubleArrayList readLine() {
    require(readCommand(MOVE_TO) == 1, "more than one MoveTo in a row");
    var coords = readPoints(1);
    coords.addAll(readPoints(readCommand(LINE_TO)));
    return coords;
  }

  private DoubleArrayList readPoints(int count) {
    require(count <= (feature.getGeometryCount() - position) / 2, "ends too early");
    var coords = new DoubleArrayList(count * 2);
    for (int i = 0; i < count; i++) {
      x += ZigZag.decode(feature.getGeometry(position++));
      y += ZigZag.decode(feature.getGeometry(position++));
      coords.add(x, y);
    }
    return coords;
  }

  private int readCommand(int expected) {
    require(hasNext(), "ends too early");
    int commandAndCount = feature.getGeometry(position++);
    int command = commandAndCount & 0x7;
    int count = commandAndCount >>> 3;
    require(command == expected && count > 0, "expected command " + expected + " but got " + command + " x" + count);
    return count;
  }

  private boolean hasNext() {
    return position < feature.getGeometryCount();
  }

  private static void require(boolean condition, String problem) {
    if (!condition) {
      throw new IllegalArgumentException(problem);
    }
  }
}
