package com.onthegomap.planetiler.check;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.onthegomap.planetiler.pmtiles.Pmtiles;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class PmtilesChecksTest {

  private static Pmtiles.Header header(int tiles, int entries, int contents, int bytes, boolean clustered) {
    return new Pmtiles.Header((byte) 3, 0, 0, 0, 0, 0, 0, 0, bytes, tiles, entries, contents, clustered,
      Pmtiles.Compression.GZIP, Pmtiles.Compression.GZIP, Pmtiles.TileType.MVT, (byte) 0, (byte) 14, 0, 0, 0, 0,
      (byte) 0, 0, 0);
  }

  private static Set<String> check(Pmtiles.Header header, Pmtiles.Entry... entries) {
    var checks = new PmtilesChecks();
    List.of(entries).forEach(checks::accept);
    return checks.finish(header);
  }

  private static Pmtiles.Entry entry(long tileId, long offset, int length, int runLength) {
    return new Pmtiles.Entry(tileId, offset, length, runLength);
  }

  @Test
  void testClustered() {
    assertEquals(Set.of(),
      check(header(6, 4, 2, 15, true), entry(0, 0, 10, 1), entry(1, 10, 5, 2), entry(3, 0, 10, 1), entry(5, 10, 5, 2)));
  }

  @Test
  void testEmpty() {
    assertEquals(Set.of(), check(header(0, 0, 0, 0, true)));
  }

  @Test
  void testHeaderMismatch() {
    assertEquals(Set.of(
      "header says the archive is not clustered",
      "header says there are 2 tiles but found 1",
      "header says there are 3 directory entries but found 1",
      "header says there are 4 tile contents but found 1",
      "header says there are 5 bytes of tile contents but found 10"
    ), check(header(2, 3, 4, 5, false), entry(0, 0, 10, 1)));
  }

  @Test
  void testGapInContents() {
    assertEquals(Set.of("tile contents have gaps or are not stored in tile order"),
      check(header(2, 2, 2, 20, true), entry(0, 0, 5, 1), entry(1, 10, 10, 1)));
  }

  @Test
  void testOverlappingContents() {
    assertEquals(Set.of("tile contents overlap"),
      check(header(2, 2, 1, 10, true), entry(0, 0, 10, 1), entry(1, 5, 10, 1)));
  }

  @Test
  void testOverlappingRuns() {
    assertEquals(Set.of("directory entries are out of order or overlap"),
      check(header(3, 2, 2, 20, true), entry(0, 0, 10, 2), entry(1, 10, 10, 1)));
  }

  @Test
  void testRunSplitInTwo() {
    assertEquals(Set.of("consecutive identical tiles have separate directory entries"),
      check(header(2, 2, 1, 10, true), entry(0, 0, 10, 1), entry(1, 0, 10, 1)));
  }
}
