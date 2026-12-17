package com.onthegomap.planetiler.collection;

import static com.onthegomap.planetiler.util.MutableCollections.makeMutable;

import com.carrotsearch.hppc.LongLongHashMap;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.CodedInputStream;
import com.google.protobuf.CodedOutputStream;
import com.onthegomap.planetiler.Profile;
import com.onthegomap.planetiler.VectorTile;
import com.onthegomap.planetiler.config.PlanetilerConfig;
import com.onthegomap.planetiler.geo.GeometryException;
import com.onthegomap.planetiler.geo.GeometryType;
import com.onthegomap.planetiler.geo.TileCoord;
import com.onthegomap.planetiler.geo.TileOrder;
import com.onthegomap.planetiler.render.RenderedFeature;
import com.onthegomap.planetiler.stats.Stats;
import com.onthegomap.planetiler.util.CloseableConsumer;
import com.onthegomap.planetiler.util.CommonStringEncoder;
import com.onthegomap.planetiler.util.DiskBacked;
import com.onthegomap.planetiler.util.FileUtils;
import com.onthegomap.planetiler.util.LayerAttrStats;
import com.onthegomap.planetiler.util.MemoryEstimator;
import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A utility that accepts rendered map features in any order and groups them by tile for readers to iterate through.
 * <p>
 * Each thread writes through its own {@link #writerForThread()}. Once every writer is closed, {@link #prepare()} makes
 * the features readable, and several threads can then read separate tile ranges at the same time.
 * <p>
 * Limitation: layer name and attribute key strings get compressed into a single byte, so only 250 unique values are
 * supported (see {@link CommonStringEncoder})
 */
public final class FeatureGroup
  implements Iterable<FeatureGroup.TileFeatures>, DiskBacked, MemoryEstimator.HasEstimate, Closeable {

  public static final int SORT_KEY_BITS = 22;
  public static final int SORT_KEY_MAX = (1 << (SORT_KEY_BITS - 1)) - 1;
  public static final int SORT_KEY_MIN = -(1 << (SORT_KEY_BITS - 1));
  private static final int SORT_KEY_MASK = (1 << SORT_KEY_BITS) - 1;
  private static final int TILE_ID_BITS = 33;
  private static final Logger LOGGER = LoggerFactory.getLogger(FeatureGroup.class);

  // attribute value types, written as one byte before the value
  private static final byte STRING_VALUE = 0;
  private static final byte LONG_VALUE = 1;
  private static final byte DOUBLE_VALUE = 2;
  private static final byte FALSE_VALUE = 3;
  private static final byte TRUE_VALUE = 4;

  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper().findAndRegisterModules();
  private final SortedRuns runs;
  private final Profile profile;
  private final CommonStringEncoder.AsByte commonLayerStrings = new CommonStringEncoder.AsByte();
  private final CommonStringEncoder commonValueStrings = new CommonStringEncoder(100_000);
  private final Stats stats;
  private final PlanetilerConfig config;
  private volatile boolean prepared = false;
  private final TileOrder tileOrder;
  private static ThreadLocal<TileCoord> CURRENT_TILE;

  FeatureGroup(SortedRuns runs, TileOrder tileOrder, Profile profile, PlanetilerConfig config, Stats stats) {
    this.runs = runs;
    this.tileOrder = tileOrder;
    this.profile = profile;
    this.config = config;
    this.stats = stats;
    if (config.logJtsExceptions() && CURRENT_TILE == null) {
      CURRENT_TILE = ThreadLocal.withInitial(() -> null);
    }
  }

  record StringEncoders(List<String> layerStrings, List<String> valueStrings) {}

  /** Returns a feature grouper that holds all features in memory, no matter how many there are. */
  public static FeatureGroup newInMemoryFeatureGroup(TileOrder tileOrder, Profile profile, PlanetilerConfig config,
    Stats stats) {
    return new FeatureGroup(SortedRuns.create(null, false, false, config.threads(), 1), tileOrder, profile, config,
      stats);
  }

  /**
   * Returns a feature grouper that stores features in temp files in {@code tempDir}, or holds them all in memory with
   * {@code --features-in-memory}. Suitable for making maps up to planet-scale.
   */
  public static FeatureGroup newDiskBackedFeatureGroup(TileOrder tileOrder, Path tempDir, Profile profile,
    PlanetilerConfig config, Stats stats) {
    return newDiskBackedFeatureGroup(tileOrder, tempDir, profile, config, stats, false);
  }

  /**
   * Returns a feature grouper backed by disk storage. When {@code reuseExisting} is true, skips clearing the temp
   * directory so that a previously written feature DB can be restored via {@link #initFromManifest(Path)}.
   */
  public static FeatureGroup newDiskBackedFeatureGroup(TileOrder tileOrder, Path tempDir, Profile profile,
    PlanetilerConfig config, Stats stats, boolean reuseExisting) {
    if (!reuseExisting) {
      FileUtils.deleteDirectory(tempDir);
    }
    // With --parallel-tmp-io unset, limit how many threads write temp files at once, since not every disk handles
    // many concurrent writers well.
    int maxFileWriters = config.parallelTempIO() ? Integer.MAX_VALUE : config.sortMaxWriters();
    if (config.featuresInMemory() && config.reuseFeatureDb()) {
      throw new IllegalArgumentException("--features-in-memory can't be combined with --reuse-featuredb");
    }
    Path runsDir = config.featuresInMemory() ? null : tempDir;
    var runs = SortedRuns.create(runsDir, config.compressTempStorage(), config.reuseFeatureDb(), config.threads(),
      maxFileWriters);
    return new FeatureGroup(runs, tileOrder, profile, config, stats);
  }

  /**
   * Saves the string encoder tables to {@code path} so they can be restored via {@link #loadStringEncoders(Path)}.
   */
  public void saveStringEncoders(Path path) {
    var payload = new StringEncoders(commonLayerStrings.getStringsInOrder(), commonValueStrings.getStringsInOrder());
    try {
      OBJECT_MAPPER.writeValue(path.toFile(), payload);
    } catch (IOException e) {
      throw new UncheckedIOException("Unable to save string encoders to " + path, e);
    }
  }

  /**
   * Restores string encoder tables from a file written by {@link #saveStringEncoders(Path)}.
   */
  public void loadStringEncoders(Path path) {
    StringEncoders payload;
    try {
      payload = OBJECT_MAPPER.readValue(path.toFile(), StringEncoders.class);
    } catch (IOException e) {
      throw new UncheckedIOException("Unable to load string encoders from " + path, e);
    }
    for (var layerString : payload.layerStrings()) {
      commonLayerStrings.encode(layerString);
    }
    for (var valueString : payload.valueStrings()) {
      commonValueStrings.encode(valueString);
    }
  }

  /** Saves the list of temp feature files to {@code path} so a later run can restore them. */
  public void saveChunkManifest(Path path) {
    runs.saveManifest(path);
  }

  /** Restores the temp feature files from a manifest written by {@link #saveChunkManifest(Path)}. */
  public void initFromManifest(Path path) {
    runs.restore(path);
  }

  /**
   * Encode key by {@code tile} asc, {@code layer} asc, {@code sortKey} asc with an extra bit to indicate whether the
   * value contains grouping information.
   *
   * <p>
   * Bit layout (64 bits total):
   *
   * <pre>
   * [tile: 33 bits (63-31)][layer: 8 bits (30-23)][sortKey: 22 bits (22-1)][hasGroup: 1 bit (0)]
   * </pre>
   */
  static long encodeKey(long tile, byte layer, int sortKey, boolean hasGroup) {
    return (tile << (64 - TILE_ID_BITS)) | ((long) (layer & 0xff) << SORT_KEY_BITS << 1) |
      (((long) (sortKey - SORT_KEY_MIN) & SORT_KEY_MASK) << 1L) |
      (hasGroup ? 1 : 0);
  }

  static boolean extractHasGroupFromKey(long key) {
    return (key & 1) == 1;
  }

  static long extractTileFromKey(long key) {
    return key >>> (64 - TILE_ID_BITS);
  }

  static byte extractLayerIdFromKey(long key) {
    return (byte) (key >>> (SORT_KEY_BITS + 1));
  }

  static int extractSortKeyFromKey(long key) {
    return ((int) ((key >> 1) & SORT_KEY_MASK)) + SORT_KEY_MIN;
  }

  private static RenderedFeature.Group peekAtGroupInfo(byte[] encoded) {
    var in = CodedInputStream.newInstance(encoded);
    try {
      long group = readSortableLong(in);
      int limit = in.readInt32();
      return new RenderedFeature.Group(group, limit);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  static GeometryType decodeGeomType(byte geomTypeAndScale) {
    return GeometryType.valueOf((byte) (geomTypeAndScale & 0b111));
  }

  static int decodeScale(byte geomTypeAndScale) {
    return (geomTypeAndScale & 0xff) >>> 3;
  }

  static byte encodeGeomTypeAndScale(VectorTile.VectorGeometry geometry) {
    assert geometry.geomType().asByte() >= 0 && geometry.geomType().asByte() <= 8;
    assert geometry.scale() >= 0 && geometry.scale() < (1 << 5);
    return (byte) ((geometry.geomType().asByte() & 0xff) | (geometry.scale() << 3));
  }

  public long numFeaturesWritten() {
    return runs.numFeaturesWritten();
  }

  /** Returns a function for a single thread to use to serialize rendered features. */
  public RenderedFeatureEncoder newRenderedFeatureEncoder() {
    return new RenderedFeatureEncoder() {
      // This method gets called billions of times when generating the planet, so these optimizations make a big difference:
      // 1) Re-use the same buffer to avoid allocating and resizing new byte arrays for every feature.
      private byte[] buffer = new byte[1024];
      // 2) Avoid re-encoding values for identical filled geometries (i.e. ocean) by memoizing the encoded values
      // FeatureRenderer ensures that a separate VectorTileEncoder.Feature is used for each zoom level
      private VectorTile.Feature lastFeature = null;
      private byte[] lastEncodedValue = null;

      @Override
      public SortableFeature apply(RenderedFeature feature) {
        var group = feature.group().orElse(null);
        var thisFeature = feature.vectorTileFeature();
        byte[] encodedValue;
        if (group != null) { // don't bother memoizing if group is present
          encodedValue = encodeValue(thisFeature, group);
        } else if (lastFeature == thisFeature) {
          encodedValue = lastEncodedValue;
        } else { // feature changed, memoize new value
          lastFeature = thisFeature;
          lastEncodedValue = encodedValue = encodeValue(thisFeature, null);
        }
        return new SortableFeature(encodeKey(feature), encodedValue);
      }

      private byte[] encodeValue(VectorTile.Feature vectorTileFeature, RenderedFeature.Group group) {
        // The buffer doubles each attempt from 1 KB, so any value that fits in a byte[] fits within 32 attempts.
        for (int attempt = 0; attempt < 32; attempt++) {
          var out = CodedOutputStream.newInstance(buffer);
          try {
            writeValue(vectorTileFeature, group, out);
            return Arrays.copyOf(buffer, out.getTotalBytesWritten());
          } catch (CodedOutputStream.OutOfSpaceException _) {
            // Stay below the largest byte[] the JVM allows.
            buffer = new byte[Math.clamp(2L * buffer.length, 1024, Integer.MAX_VALUE - 8)];
          } catch (IOException e) {
            throw new UncheckedIOException(e);
          }
        }
        throw new IllegalArgumentException("Feature value too large to encode: " + vectorTileFeature);
      }

      @Override
      public void close() {
        // nothing to release
      }
    };
  }

  private long encodeKey(RenderedFeature feature) {
    var vectorTileFeature = feature.vectorTileFeature();
    byte encodedLayer = commonLayerStrings.encode(vectorTileFeature.layer());

    return encodeKey(
      this.tileOrder.encode(feature.tile()),
      encodedLayer,
      feature.sortKey(),
      feature.group().isPresent()
    );
  }

  private void writeValue(VectorTile.Feature vectorTileFeature, RenderedFeature.Group group, CodedOutputStream out)
    throws IOException {
    // hasGroup bit in key will tell consumers whether they need to decode group info from value
    if (group != null) {
      writeSortableLong(out, group.group());
      out.writeInt32NoTag(group.limit());
    }
    // everything written before the attributes must be compared in sameEncodingBeforeAttributes
    writeSortableLong(out, vectorTileFeature.id());
    out.writeRawByte(encodeGeomTypeAndScale(vectorTileFeature.geometry()));
    var attrs = vectorTileFeature.tags();
    int nonNullAttrs = 0;
    for (Object value : attrs.values()) {
      if (value != null) {
        nonNullAttrs++;
      }
    }
    out.writeUInt32NoTag(nonNullAttrs);
    for (Map.Entry<String, Object> entry : attrs.entrySet()) {
      Object value = entry.getValue();
      if (value != null) {
        out.writeUInt32NoTag(commonValueStrings.encode(entry.getKey()));
        switch (value) {
          case String string -> writeString(out, string);
          case Integer integer -> writeLong(out, integer);
          case Long longValue -> writeLong(out, longValue);
          case Float floatValue -> writeDouble(out, floatValue);
          case Double doubleValue -> writeDouble(out, doubleValue);
          case Boolean booleanValue -> out.writeRawByte(Boolean.TRUE.equals(booleanValue) ? TRUE_VALUE : FALSE_VALUE);
          case Object other -> writeString(out, other.toString());
        }
      }
    }
    // Use the same binary format for encoding geometries in output vector tiles. Benchmarking showed
    // it was faster and smaller for encoding/decoding intermediate geometries than alternatives like WKB.
    int[] commands = vectorTileFeature.geometry().commands();
    out.writeUInt32NoTag(commands.length);
    for (int command : commands) {
      out.writeUInt32NoTag(command);
    }
  }

  /**
   * Returns true if {@link #writeValue} writes the same bytes for both features up to their attributes, so their
   * relative order depends on attribute key IDs.
   */
  private static boolean sameEncodingBeforeAttributes(VectorTile.Feature a, VectorTile.Feature b) {
    // Keep in sync with writeValue
    return a.group() == b.group() &&
      a.id() == b.id() &&
      a.geometry().geomType() == b.geometry().geomType() &&
      a.geometry().scale() == b.geometry().scale() &&
      a.tags().size() == b.tags().size();
  }

  // Encode a long such that Arrays.compareUnsigned sorts it in unsigned order (negative values after all positive ones)
  // by putting the number of bytes first.
  private static void writeSortableLong(CodedOutputStream out, long value) throws IOException {
    int bytes = (Long.SIZE - Long.numberOfLeadingZeros(value) + 7) / Byte.SIZE;
    out.writeRawByte(bytes);
    for (int shift = (bytes - 1) * Byte.SIZE; shift >= 0; shift -= Byte.SIZE) {
      out.writeRawByte((byte) (value >>> shift));
    }
  }

  private static long readSortableLong(CodedInputStream in) throws IOException {
    int bytes = in.readRawByte();
    long value = 0;
    for (int i = 0; i < bytes; i++) {
      value = (value << Byte.SIZE) | (in.readRawByte() & 0xff);
    }
    return value;
  }

  private static void writeString(CodedOutputStream out, String value) throws IOException {
    out.writeRawByte(STRING_VALUE);
    out.writeStringNoTag(value);
  }

  private static void writeLong(CodedOutputStream out, long value) throws IOException {
    out.writeRawByte(LONG_VALUE);
    out.writeSInt64NoTag(value);
  }

  private static void writeDouble(CodedOutputStream out, double value) throws IOException {
    out.writeRawByte(DOUBLE_VALUE);
    out.writeDoubleNoTag(value);
  }

  /** Returns a new feature writer for a single thread to use. Close it once the thread is done writing. */
  public CloseableConsumer<SortableFeature> writerForThread() {
    return runs.writerForThread();
  }

  @Override
  public Iterator<TileFeatures> iterator() {
    return tilesInRange(0, SortedRuns.END_TILE).iterator();
  }

  /**
   * Returns the tiles with tile IDs (from the {@link TileOrder}) in {@code [startTile, endTile)} in order. Several
   * threads can read separate ranges at the same time.
   */
  public Iterable<TileFeatures> tilesInRange(long startTile, long endTile) {
    prepare();
    return () -> groupIntoTiles(runs.iterator(startTile, endTile));
  }

  /**
   * Splits all tiles into consecutive ranges of whole tiles holding about {@code targetBytes} of features each, in tile
   * order, for {@link #tilesInRange(long, long)} to read.
   */
  public void forEachTileRange(long targetBytes, Consumer<TileRange> consumer) {
    prepare();
    runs.forEachTileRange(targetBytes, consumer);
  }

  /** Returns the total size of all features in bytes, as {@link #forEachTileRange} counts them. */
  public long totalBytes() {
    return runs.totalBytes();
  }

  /** Returns average number of bytes that reading a tile range reads beyond what it returns. */
  public long tileRangeReadOverheadBytes() {
    return (long) runs.numRuns() * SortedRuns.SPAN_BYTES;
  }

  /** Returns the number of sorted runs that readers will consume and merge. */
  public int numRuns() {
    return runs.numRuns();
  }

  /**
   * A range of tiles from {@code startTile} (inclusive) to {@code endTile} (exclusive) containing {@code bytes} of
   * features.
   */
  public record TileRange(long startTile, long endTile, long bytes) {}

  private Iterator<TileFeatures> groupIntoTiles(Iterator<SortableFeature> entries) {
    // entries are sorted by tile ID, so group consecutive entries in same tile into tiles
    if (!entries.hasNext()) {
      return Collections.emptyIterator();
    }

    /*
     * Features from sorter are ordered by tile, so iterate through features as long as
     * they are in the same tile and return that group.
     */
    SortableFeature firstFeature = entries.next();
    return new Iterator<>() {
      private SortableFeature lastFeature = firstFeature;
      private long lastTileId = extractTileFromKey(firstFeature.key());

      @Override
      public boolean hasNext() {
        return lastFeature != null;
      }

      @Override
      public TileFeatures next() {
        TileFeatures result = new TileFeatures(lastTileId);
        result.add(lastFeature);
        long lastTile = lastTileId;

        while (entries.hasNext()) {
          SortableFeature next = entries.next();
          lastFeature = next;
          lastTileId = extractTileFromKey(lastFeature.key());
          if (lastTile != lastTileId) {
            return result;
          }
          result.add(next);
        }
        lastFeature = null;
        return result;
      }
    };
  }

  @Override
  public long diskUsageBytes() {
    return runs.diskUsageBytes();
  }

  @Override
  public long estimateMemoryUsageBytes() {
    return runs.estimateMemoryUsageBytes();
  }

  /** Makes the features readable. Call after every writer is closed. */
  public void prepare() {
    if (!prepared) {
      synchronized (this) {
        if (!prepared) {
          runs.openForReading();
          prepared = true;
        }
      }
    }
  }

  /** Frees the features held in memory and unmaps the temp files, so they can be deleted. */
  @Override
  public void close() {
    runs.close();
  }

  // Allocating an array inside the comparator is fine because tied features that differ only by attributes are very
  // rare, only a handful of instances on the planet and 0 on smaller extracts
  private static final Comparator<VectorTile.Feature> BY_ATTRIBUTE_KEYS =
    (a, b) -> Arrays.compare(sortedKeys(a), sortedKeys(b));

  private static String[] sortedKeys(VectorTile.Feature feature) {
    return feature.tags().keySet().stream().sorted().toArray(String[]::new);
  }

  public static TileCoord getCurrentTileForDebugging() {
    return CURRENT_TILE != null ? CURRENT_TILE.get() : null;
  }

  public interface RenderedFeatureEncoder extends Function<RenderedFeature, SortableFeature>, Closeable {}

  /** Features contained in a single tile. */
  public class TileFeatures {

    private final TileCoord tileCoord;
    private final List<SortableFeature> entries = new ArrayList<>();
    private final AtomicLong numFeaturesProcessed = new AtomicLong(0);
    private LongLongHashMap counts = null;
    private byte lastLayer = Byte.MAX_VALUE;

    private TileFeatures(long lastTileId) {
      this.tileCoord = tileOrder.decode(lastTileId);
    }

    private static void unscaleAndRemovePointsOutsideBuffer(List<VectorTile.Feature> features, double maxPointBuffer) {
      boolean checkPoints = maxPointBuffer <= 256 && maxPointBuffer >= -128;
      for (int i = 0; i < features.size(); i++) {
        var feature = features.get(i);
        if (feature != null) {
          VectorTile.VectorGeometry geometry = feature.geometry();
          var orig = geometry;
          if (geometry.scale() != 0) {
            geometry = geometry.unscale();
          }
          if (checkPoints && geometry.geomType() == GeometryType.POINT && !geometry.isEmpty()) {
            geometry = geometry.filterPointsOutsideBuffer(maxPointBuffer);
          }
          if (geometry.isEmpty()) {
            features.set(i, null);
          } else if (geometry != orig) {
            features.set(i, feature.copyWithNewGeometry(geometry));
          }
        }
      }
    }

    /** Returns the number of features read including features discarded from being over the limit in a group. */
    public long getNumFeaturesProcessed() {
      return numFeaturesProcessed.get();
    }

    /** Returns the number of features to output, excluding features discarded from being over the limit in a group. */
    public long getNumFeaturesToEmit() {
      return entries.size();
    }

    public TileCoord tileCoord() {
      return tileCoord;
    }

    /**
     * Returns true if this tile is guaranteed to produce the same output tile as {@code other}: both are on the same
     * zoom level, have the same contents (see {@link #hasSameContents(TileFeatures)}), and the profile's tile
     * post-processing does not depend on the tile coordinate (see {@link Profile#postProcessEveryTile()}).
     * <p>
     * Used as an optimization to avoid re-encoding the same ocean tiles over and over again.
     */
    public boolean producesSameOutputAs(TileFeatures other) {
      // Layer post-processing gets the zoom level, so tiles with the same contents on different zooms may differ.
      return other != null &&
        other.tileCoord.z() == tileCoord.z() &&
        !profile.postProcessEveryTile() &&
        hasSameContents(other);
    }

    /**
     * Returns true if {@code other} contains features with identical layer, geometry, and attributes, as this tile -
     * even if the tiles have separate coordinates.
     */
    public boolean hasSameContents(TileFeatures other) {
      if (other == null || other.entries.size() != entries.size()) {
        return false;
      }
      for (int i = 0; i < entries.size(); i++) {
        SortableFeature a = entries.get(i);
        SortableFeature b = other.entries.get(i);
        long layerA = extractLayerIdFromKey(a.key());
        long layerB = extractLayerIdFromKey(b.key());
        if (layerA != layerB || !Arrays.equals(a.value(), b.value())) {
          return false;
        }
      }
      return true;
    }


    private VectorTile.Feature decodeVectorTileFeature(SortableFeature entry) {
      var in = CodedInputStream.newInstance(entry.value());
      try {
        long group;
        if (extractHasGroupFromKey(entry.key())) {
          group = readSortableLong(in);
          in.readInt32(); // groupLimit - features over the limit were already discarded
        } else {
          group = VectorTile.Feature.NO_GROUP;
        }
        long id = readSortableLong(in);
        byte geomTypeAndScale = in.readRawByte();
        GeometryType geomType = decodeGeomType(geomTypeAndScale);
        int scale = decodeScale(geomTypeAndScale);
        int mapSize = in.readUInt32();
        Map<String, Object> attrs = HashMap.newHashMap(mapSize);
        for (int i = 0; i < mapSize; i++) {
          String key = commonValueStrings.decode(in.readUInt32());
          byte type = in.readRawByte();
          attrs.put(key, switch (type) {
            case STRING_VALUE -> in.readString();
            case LONG_VALUE -> in.readSInt64();
            case DOUBLE_VALUE -> in.readDouble();
            case FALSE_VALUE -> false;
            case TRUE_VALUE -> true;
            default -> throw new IllegalStateException("Unknown attribute value type " + type);
          });
        }
        int commandSize = in.readUInt32();
        int[] commands = new int[commandSize];
        for (int i = 0; i < commandSize; i++) {
          commands[i] = in.readUInt32();
        }
        String layer = commonLayerStrings.decode(extractLayerIdFromKey(entry.key()));
        return new VectorTile.Feature(
          layer,
          id,
          new VectorTile.VectorGeometry(commands, geomType, scale),
          attrs,
          group
        );
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }

    /**
     * Features are sorted by their encoded bytes, so features that tie on everything before their attributes get
     * ordered by attribute key IDs, which writer threads assign first come, first served. Reorder runs of those by
     * attribute key names so the output does not depend on thread timing.
     */
    private void orderTiesByAttributeKeys(List<VectorTile.Feature> features) {
      int start = 0;
      boolean keysDiffer = false;
      for (int i = 1; i <= features.size(); i++) {
        // the entry key holds the layer and sort key, which decoded features don't have
        if (i < features.size() && entries.get(start).key() == entries.get(i).key() &&
          sameEncodingBeforeAttributes(features.get(start), features.get(i))) {
          keysDiffer |= !features.get(start).tags().keySet().equals(features.get(i).tags().keySet());
        } else {
          if (keysDiffer) {
            // stable, and only for runs that need it, so order is unchanged for everything already deterministic
            features.subList(start, i).sort(BY_ATTRIBUTE_KEYS);
          }
          start = i;
          keysDiffer = false;
        }
      }
    }

    public VectorTile getVectorTile() {
      return getVectorTile(null);
    }

    public VectorTile getVectorTile(LayerAttrStats.Updater layerStats) {
      try {
        if (CURRENT_TILE != null) {
          CURRENT_TILE.set(tileCoord);
        }
        VectorTile tile = new VectorTile();
        if (layerStats != null) {
          tile.trackLayerStats(layerStats.forZoom(tileCoord.z()));
        }
        List<VectorTile.Feature> items = new ArrayList<>();
        String currentLayer = null;
        Map<String, List<VectorTile.Feature>> layerFeatures = new TreeMap<>();
        List<VectorTile.Feature> decoded = new ArrayList<>(entries.size());
        for (SortableFeature entry : entries) {
          decoded.add(decodeVectorTileFeature(entry));
        }
        orderTiesByAttributeKeys(decoded);
        for (var feature : decoded) {
          String layer = feature.layer();

          if (currentLayer == null) {
            currentLayer = layer;
            layerFeatures.put(currentLayer, items);
          } else if (!currentLayer.equals(layer)) {
            currentLayer = layer;
            items = new ArrayList<>();
            layerFeatures.put(layer, items);
          }

          items.add(feature);
        }
        // first post-process entire tile by invoking postProcessTileFeatures to allow for post-processing that combines
        // features across different layers, infers new layers, or removes layers
        try {
          var initialFeatures = layerFeatures;
          layerFeatures = profile.postProcessTileFeatures(tileCoord, layerFeatures);
          if (layerFeatures == null) {
            layerFeatures = initialFeatures;
          }
        } catch (Throwable e) { // NOSONAR - OK to catch Throwable since we re-throw Errors
          handlePostProcessFailure(e, "entire tile");
        }
        // then let profiles post-process each layer in isolation with postProcessLayerFeatures
        for (var entry : layerFeatures.entrySet()) {
          postProcessAndAddLayerFeatures(tile, entry.getKey(), entry.getValue());
        }
        return tile;
      } finally {
        if (CURRENT_TILE != null) {
          CURRENT_TILE.remove();
        }
      }
    }

    private void postProcessAndAddLayerFeatures(VectorTile encoder, String layer,
      List<VectorTile.Feature> features) {
      if (features == null || features.isEmpty()) {
        return;
      }
      try {
        List<VectorTile.Feature> postProcessed = makeMutable(profile
          .postProcessLayerFeatures(layer, tileCoord.z(), makeMutable(features)));
        features = postProcessed == null ? features : postProcessed;
        // lines are stored using a higher precision so that rounding does not
        // introduce artificial intersections between endpoints to confuse line merging,
        // so we have to reduce the precision here, now that line merging is done.
        unscaleAndRemovePointsOutsideBuffer(features, config.maxPointBuffer());
        // also remove points more than --max-point-buffer pixels outside the tile if the
        // user has requested a narrower buffer than the profile provides by default
      } catch (Throwable e) { // NOSONAR - OK to catch Throwable since we re-throw Errors
        handlePostProcessFailure(e, layer);
      }
      encoder.addLayerFeatures(layer, features);
    }

    private void handlePostProcessFailure(Throwable e, String entity) {
      // failures in tile post-processing happen very late so err on the side of caution and
      // log failures, only throwing when it's a fatal error
      if (e instanceof GeometryException geoe) {
        geoe.log(stats, "postprocess_layer",
          "Caught error postprocessing features for " + entity + " on " + tileCoord, config.logJtsExceptions());
      } else if (e instanceof Error err) {
        LOGGER.atDebug().setMessage("Fatal error postprocessing features {} {}: {}")
          .addArgument(entity)
          .addArgument(tileCoord)
          .addArgument(err::toString)
          .log();
        throw err;
      } else {
        LOGGER.error("Caught error postprocessing features {} {}", entity, tileCoord, e);
      }
    }

    void add(SortableFeature entry) {
      numFeaturesProcessed.incrementAndGet();
      long key = entry.key();
      if (extractHasGroupFromKey(key)) {
        byte thisLayer = extractLayerIdFromKey(key);
        if (counts == null) {
          counts = Hppc.newLongLongHashMap();
          lastLayer = thisLayer;
        } else if (thisLayer != lastLayer) {
          lastLayer = thisLayer;
          counts.clear();
        }
        var groupInfo = peekAtGroupInfo(entry.value());
        long old = counts.getOrDefault(groupInfo.group(), 0);
        if (groupInfo.limit() > 0 && old >= groupInfo.limit()) {
          // discard if there are to many features in this group already
          return;
        }
        counts.put(groupInfo.group(), old + 1);
      }
      entries.add(entry);
    }

    @Override
    public String toString() {
      return "TileFeatures{" +
        "tile=" + tileCoord +
        ", num entries=" + entries.size() +
        '}';
    }
  }
}
