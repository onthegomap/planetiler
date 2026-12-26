package com.onthegomap.planetiler.check;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.onthegomap.planetiler.geo.TileCoord;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class TileFindingsTest {
  private static TileFindings.Finding finding(String layer, int z, int x) {
    return new TileFindings.Finding("problem", layer, TileCoord.ofXYZ(x, 0, z), 0, 0, "detail");
  }

  @Test
  void testKeepsLowestZoomExamplesInAnyOrder() {
    var input = List.of(finding("a", 5, 0), finding("a", 3, 1), finding("b", 9, 0), finding("a", 4, 0),
      finding("a", 3, 0));
    var expected = List.of(finding("a", 3, 0), finding("a", 3, 1), finding("b", 9, 0));
    for (var order : List.of(input, input.reversed())) {
      var findings = new TileFindings(2);
      order.forEach(findings::add);
      assertEquals(5, findings.total());
      assertEquals(expected, findings.examples());
      assertEquals(Map.of(
        new TileFindings.Category("problem", "a", 3), 2L,
        new TileFindings.Category("problem", "a", 4), 1L,
        new TileFindings.Category("problem", "a", 5), 1L,
        new TileFindings.Category("problem", "b", 9), 1L
      ), findings.counts());
    }
  }

  @Test
  void testFormat() {
    assertEquals("problem in a 1/1/1 at -66.513260,90.000000: detail",
      new TileFindings.Finding("problem", "a", TileCoord.ofXYZ(1, 1, 1), 2048, 2048, "detail").toString());
    assertEquals("problem in a z3", new TileFindings.Category("problem", "a", 3).toString());
    assertEquals("problem z3", new TileFindings.Category("problem", "", 3).toString());
  }

  @Test
  void testManyThreads() {
    var findings = new TileFindings(3);
    IntStream.range(0, 10_000).parallel().forEach(i -> findings.add(finding("a", 14, 9_999 - i)));
    assertEquals(10_000, findings.total());
    assertEquals(IntStream.range(0, 10_000).mapToObj(x -> finding("a", 14, x)).sorted().limit(3).toList(),
      findings.examples());
  }

  @Test
  void testNoExamples() {
    var findings = new TileFindings(0);
    findings.add(finding("a", 1, 0));
    assertEquals(1, findings.total());
    assertEquals(List.of(), findings.examples());
  }
}
