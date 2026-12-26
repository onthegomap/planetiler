package com.onthegomap.planetiler.check;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.onthegomap.planetiler.pmtiles.Pmtiles;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** Tests problems that {@code WriteablePmtiles} can't write, see {@link CheckArchiveTest} for the rest. */
class PmtilesChecksTest {

  private static void assertFinds(String problem, Pmtiles.Entry first, Pmtiles.Entry second) {
    var checks = new PmtilesChecks();
    checks.accept(first);
    checks.accept(second);
    var header = new Pmtiles.Header((byte) 3, 0, 0, 0, 0, 0, 0, 0, 20, 2, 2, 2, true, Pmtiles.Compression.GZIP,
      Pmtiles.Compression.GZIP, Pmtiles.TileType.MVT, (byte) 0, (byte) 14, 0, 0, 0, 0, (byte) 0, 0, 0);
    var problems = checks.finish(header);
    problems.removeIf(found -> !problem.startsWith("header") && found.startsWith("header"));
    assertEquals(Set.of(problem), problems);
  }

  @Test
  void testBadEntries() {
    var first = new Pmtiles.Entry(0, 0, 10, 1);
    assertFinds("header says there are 2 tiles but found 3", first, new Pmtiles.Entry(1, 10, 10, 2));
    assertFinds("directory entries are out of order or overlap", first, new Pmtiles.Entry(0, 10, 10, 1));
    assertFinds("consecutive identical tiles have separate directory entries", first, new Pmtiles.Entry(1, 0, 10, 1));
    assertFinds("tile contents have gaps or are not stored in tile order", first, new Pmtiles.Entry(1, 11, 10, 1));
    assertFinds("tile contents overlap", first, new Pmtiles.Entry(1, 5, 10, 1));
  }
}
