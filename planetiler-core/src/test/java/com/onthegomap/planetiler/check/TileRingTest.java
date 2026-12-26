package com.onthegomap.planetiler.check;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.common.primitives.Ints;
import com.onthegomap.planetiler.geo.GeometryType;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import vector_tile.VectorTileProto;

class TileRingTest {
  // examples from https://github.com/mapbox/vector-tile-spec/tree/master/2.1#435-example-geometry-encodings
  private static final int[] SPEC_MULTIPOLYGON =
    {9, 0, 0, 26, 20, 0, 0, 20, 19, 0, 15, 9, 22, 2, 26, 18, 0, 0, 18, 17, 0, 15, 9, 4, 13, 26, 0, 8, 8, 0, 0, 7, 15};

  private static VectorTileProto.Tile.Feature feature(GeometryType type, int... commands) {
    return VectorTileProto.Tile.Feature.newBuilder()
      .setType(type.asProtobufType())
      .addAllGeometry(Ints.asList(commands))
      .build();
  }

  private static List<TileRing> decode(GeometryType type, int... commands) {
    return TileRing.decode(feature(type, commands));
  }

  @Test
  void testDecodePolygon() {
    var rings = decode(GeometryType.POLYGON, SPEC_MULTIPOLYGON);
    assertEquals(3, rings.size());
    assertArrayEquals(new int[]{11, 20, 20, 11}, rings.get(1).xs());
    assertArrayEquals(new int[]{11, 11, 20, 20}, rings.get(1).ys());
    assertEquals(List.of(200L, 162L, -32L), rings.stream().map(TileRing::twiceArea).toList());
    assertEquals(List.of(List.of(rings.get(0)), List.of(rings.get(1), rings.get(2))),
      TileRing.groupIntoPolygons(rings));
  }

  @Test
  void testDecodeLinesAndPoints() {
    var lines = decode(GeometryType.LINE, 9, 4, 4, 18, 0, 16, 16, 0, 9, 17, 17, 10, 4, 8);
    assertEquals(2, lines.size());
    assertArrayEquals(new int[]{1, 3}, lines.get(1).xs());
    assertArrayEquals(new int[]{1, 5}, lines.get(1).ys());
    assertEquals(List.of(), decode(GeometryType.POINT, 17, 10, 14, 3, 9));
  }

  @ParameterizedTest
  @CsvSource({
    "POINT, ''",
    "POINT, 9 1",
    "POINT, 9 1 1 9 1 1",
    "LINE, 9 4 4",
    "LINE, 17 4 4 4 4 10 0 16",
    "LINE, 9 4 4 18 0 16",
    "LINE, 9 4 4 2",
    "LINE, 9 4 4 10 0 16 15",
    "POLYGON, 9 0 0 18 20 0 0 20",
    "POLYGON, 9 0 0 10 20 0 15",
    "POLYGON, 9 0 0 18 20 0 0 20 23",
    "POLYGON, 12 0 0",
    "UNKNOWN, 9 1 1",
  })
  void testMalformed(GeometryType type, String commandString) {
    int[] commands = Arrays.stream(commandString.split(" ")).filter(s -> !s.isEmpty()).mapToInt(Integer::parseInt)
      .toArray();
    var feature = feature(type, commands);
    assertThrows(IllegalArgumentException.class, () -> TileRing.decode(feature));
  }

  @Test
  void testGroupIntoPolygonsLikeMapLibre() {
    var noArea = new TileRing(new int[]{0, 1, 2}, new int[]{0, 1, 2});
    var clockwise = new TileRing(new int[]{0, 10, 10}, new int[]{0, 0, 10});
    var counterClockwise = new TileRing(new int[]{0, 10, 10}, new int[]{0, 10, 0});
    assertEquals(List.of(List.of(counterClockwise, clockwise), List.of(counterClockwise)),
      TileRing.groupIntoPolygons(List.of(noArea, counterClockwise, clockwise, noArea, counterClockwise)));
  }
}
