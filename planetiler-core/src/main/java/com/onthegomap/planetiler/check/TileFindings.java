package com.onthegomap.planetiler.check;

import com.onthegomap.planetiler.VectorTile;
import com.onthegomap.planetiler.geo.GeoUtils;
import com.onthegomap.planetiler.geo.TileCoord;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.TreeSet;
import net.jcip.annotations.ThreadSafe;

/**
 * Problems that {@link CheckArchive} found in tiles: how many of each {@link Category}, and a few examples to look at.
 * <p>
 * The examples kept are the ones at the lowest zooms, no matter which order threads add them in.
 */
@ThreadSafe
public class TileFindings {

  private final int maxExamples;
  private final SortedMap<Category, Long> counts = new TreeMap<>();
  private final SortedMap<String, TreeSet<Finding>> examples = new TreeMap<>();
  private long total = 0;

  /** Creates an empty collection that keeps up to {@code maxExamples} of each problem in each layer. */
  TileFindings(int maxExamples) {
    this.maxExamples = maxExamples;
  }

  private static String describe(String problem, String layer) {
    return layer.isEmpty() ? problem : problem + " in " + layer;
  }

  // Checking a polygon takes much longer than adding a finding, so threads rarely wait for each other here.
  synchronized void add(Finding finding) {
    total++;
    counts.merge(new Category(finding.problem, finding.layer, finding.tile.z()), 1L, Long::sum);
    var kept = examples.computeIfAbsent(finding.problem + '\t' + finding.layer, _ -> new TreeSet<>());
    kept.add(finding);
    if (kept.size() > maxExamples) {
      kept.pollLast();
    }
  }

  /** Returns the total number of findings. */
  public synchronized long total() {
    return total;
  }

  /** Returns the number of findings of each category. */
  public synchronized SortedMap<Category, Long> counts() {
    return new TreeMap<>(counts);
  }

  /** Returns the examples that were kept, grouped by problem and layer. */
  public synchronized List<Finding> examples() {
    return examples.values().stream().flatMap(TreeSet::stream).toList();
  }

  /** What is wrong, in which layer (empty if it is the whole tile) and at which zoom. */
  public record Category(String problem, String layer, int zoom) implements Comparable<Category> {

    private static final Comparator<Category> ORDER =
      Comparator.comparing(Category::problem).thenComparing(Category::layer).thenComparingInt(Category::zoom);

    @Override
    public int compareTo(Category o) {
      return ORDER.compare(this, o);
    }

    @Override
    public String toString() {
      return describe(problem, layer) + " z" + zoom;
    }
  }

  /** A problem at {@code x, y} in tile coordinates of {@code tile}. */
  public record Finding(String problem, String layer, TileCoord tile, double x, double y, String detail)
    implements Comparable<Finding> {

    private static final Comparator<Finding> ORDER = Comparator.comparing(Finding::tile)
      .thenComparing(Finding::problem)
      .thenComparing(Finding::layer)
      .thenComparingDouble(Finding::x)
      .thenComparingDouble(Finding::y)
      .thenComparing(Finding::detail);

    @Override
    public int compareTo(Finding o) {
      return ORDER.compare(this, o);
    }

    @Override
    public String toString() {
      double tilesAcrossWorld = 1 << tile.z();
      return String.format(Locale.ROOT, "%s %d/%d/%d at %.6f,%.6f: %s", describe(problem, layer), tile.z(), tile.x(),
        tile.y(),
        GeoUtils.getWorldLat((tile.y() + y / VectorTile.EXTENT) / tilesAcrossWorld),
        GeoUtils.getWorldLon((tile.x() + x / VectorTile.EXTENT) / tilesAcrossWorld),
        detail);
    }
  }
}
