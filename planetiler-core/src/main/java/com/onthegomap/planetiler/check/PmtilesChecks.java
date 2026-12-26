package com.onthegomap.planetiler.check;

import com.onthegomap.planetiler.pmtiles.Pmtiles;
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * Checks that a pmtiles archive is clustered and minimal: tile contents are stored in the order that tiles first use
 * them with no gaps, consecutive identical tiles share a directory entry, and the header matches what is in the
 * archive.
 */
class PmtilesChecks {
  private final Set<String> problems = new LinkedHashSet<>();
  private long numTiles = 0;
  private long numEntries = 0;
  private long numContents = 0;
  private long endOfContents = 0;
  private Pmtiles.Entry last = null;

  /** Checks the next directory entry in the archive. */
  void accept(Pmtiles.Entry entry) {
    numTiles += entry.runLength();
    numEntries++;
    if (last != null) {
      long endOfLastRun = last.tileId() + last.runLength();
      if (entry.tileId() < endOfLastRun) {
        problems.add("directory entries are out of order or overlap");
      } else if (entry.tileId() == endOfLastRun && entry.offset() == last.offset()) {
        problems.add("consecutive identical tiles have separate directory entries");
      }
    }
    last = entry;

    long end = entry.offset() + entry.length();
    if (entry.offset() >= endOfContents) {
      if (entry.offset() > endOfContents) {
        problems.add("tile contents have gaps or are not stored in tile order");
      }
      numContents++;
      endOfContents = end;
    } else if (end > endOfContents) {
      problems.add("tile contents overlap");
    }
  }

  /** Returns a description of each kind of problem found, after all entries were accepted. */
  Set<String> finish(Pmtiles.Header header) {
    if (!header.clustered()) {
      problems.add("header says the archive is not clustered");
    }
    checkHeader("tiles", header.numAddressedTiles(), numTiles);
    checkHeader("directory entries", header.numTileEntries(), numEntries);
    checkHeader("tile contents", header.numTileContents(), numContents);
    checkHeader("bytes of tile contents", header.tileDataLength(), endOfContents);
    return problems;
  }

  private void checkHeader(String name, long expected, long actual) {
    if (expected != actual) {
      problems.add("header says there are " + expected + " " + name + " but found " + actual);
    }
  }
}
