package com.onthegomap.planetiler.collection;

import com.carrotsearch.hppc.LongArrayList;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.onthegomap.planetiler.stats.Counter;
import com.onthegomap.planetiler.stats.ProcessInfo;
import com.onthegomap.planetiler.util.CloseableConsumer;
import com.onthegomap.planetiler.util.DiskBacked;
import com.onthegomap.planetiler.util.FileUtils;
import com.onthegomap.planetiler.util.Format;
import com.onthegomap.planetiler.util.MemoryEstimator;
import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.LongSummaryStatistics;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;
import net.jcip.annotations.NotThreadSafe;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.xerial.snappy.Snappy;

/**
 * Features sorted by {@link SortableFeature} order in runs: each writer thread stages the features it gets, sorts them
 * and stores them as a run, and readers merge the runs back together one tile range at a time.
 * <p>
 * Usage, end to end:
 * {@snippet :
 * SortedRuns runs = SortedRuns.create(tempDir, compress, false, writerThreads, maxFileWriters);
 * // on each writer thread:
 * try (var writer = runs.writerForThread()) {
 *   writer.accept(new SortableFeature(key, value));
 * }
 * // once every writer is done:
 * runs.openForReading();
 * // on dispatch thread:
 * runs.forEachTileRange(targetRangeBytes, range -> {
 *   // on any reader thread:
 *   var features = runs.iterator(range.startTile(), range.endTile());
 *   while (features.hasNext()) {
 *     SortableFeature feature = features.next();
 *   }
 * });
 * runs.close();
 * }
 */
final class SortedRuns implements DiskBacked, MemoryEstimator.HasEstimate {

  // Runs go to temp files on disk, or all stay in heap memory when there is no directory for them. A run is a sequence of spans of [long key][int length][length bytes] records. Each span starts at the first
  // feature of a tile and holds at least SPAN_BYTES unless it is the last one, so the run's index of span start tiles
  // splits it into slices of whole tiles. On disk each span may be compressed on its own, so readers can still start
  // at any span.

  private static final Logger LOGGER = LoggerFactory.getLogger(SortedRuns.class);
  // One past the largest tile ID a feature key can hold.
  static final long END_TILE = 1L << 33;
  static final int RECORD_HEADER_BYTES = Long.BYTES + Integer.BYTES;
  // Bigger spans make the index smaller but make readers decode more than they need at the edges of a tile range.
  static final int SPAN_BYTES = 16 * 1024;
  // Big-endian like DataOutputStream, which writes the index and footer.
  private static final VarHandle LONG_BE = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);
  private static final VarHandle INT_BE = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.BIG_ENDIAN);
  private static final ValueLayout.OfLong SEGMENT_LONG =
    ValueLayout.JAVA_LONG_UNALIGNED.withOrder(ByteOrder.BIG_ENDIAN);
  private static final ValueLayout.OfInt SEGMENT_INT_BE =
    ValueLayout.JAVA_INT_UNALIGNED.withOrder(ByteOrder.BIG_ENDIAN);
  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper().findAndRegisterModules();

  private final Path dir;
  private final boolean compress;
  private final boolean keepOnDisk;
  private final long maxRunBytes;
  private final Semaphore fileWriters;
  private final List<Run> runs = new CopyOnWriteArrayList<>();
  private final Set<Writer> openWriters = ConcurrentHashMap.newKeySet();
  private final Counter.MultiThreadCounter featuresWritten = Counter.newMultiThreadCounter();
  private final AtomicLong heapBytesUsed = new AtomicLong();
  private final LongAdder diskBytesWritten = new LongAdder();
  private final AtomicInteger runNumber = new AtomicInteger();
  private long featuresRestored = 0;
  private Arena arena;

  /**
   * @param dir            directory for run files, or {@code null} to keep every run in memory
   * @param compress       compress each span of the run files
   * @param keepOnDisk     keep the run files after the JVM exits so a later run can reuse them
   * @param maxRunBytes    the most a writer holds before it stores a run
   * @param maxFileWriters how many writers may write a run file at the same time
   */
  SortedRuns(Path dir, boolean compress, boolean keepOnDisk, long maxRunBytes, int maxFileWriters) {
    this.dir = dir;
    this.compress = compress;
    this.keepOnDisk = keepOnDisk;
    this.maxRunBytes = maxRunBytes;
    this.fileWriters = new Semaphore(Math.max(1, maxFileWriters));
    if (dir != null) {
      FileUtils.createDirectory(dir);
    }
  }

  /**
   * Returns sorted runs sized for the heap, for {@code writers} threads that usually write at the same time.
   *
   * @see #SortedRuns(Path, boolean, boolean, long, int)
   */
  static SortedRuns create(Path dir, boolean compress, boolean keepOnDisk, int writers, int maxFileWriters) {
    // Writers keep their staging memory for the next run, so keep it small: all of them together hold about 1/16 of the
    // heap. Memory the JVM holds comes out of the page cache that memory-mapped node locations rely on, and a bigger
    // heap makes G1 keep more of it committed.
    // review: robustness: run count scales as 16 x writers x total / heap and every FileRun is its own mapping; Linux's default vm.max_map_count is 65530, so e.g. planet (270 GB) with 128 threads at -Xmx8g (~69k runs) fails in openForReading with "Map failed". Consider a floor on run size relative to the expected total, or a run-count check.
    long maxRunBytes =
      Math.clamp(ProcessInfo.getMaxMemoryBytes() / 16 / Math.max(1, writers), 1_000_000, 1_000_000_000);
    return new SortedRuns(dir, compress, keepOnDisk, maxRunBytes, maxFileWriters);
  }

  long numFeaturesWritten() {
    return featuresWritten.get() + featuresRestored;
  }

  int numRuns() {
    return runs.size();
  }

  /** Returns the total size of all runs' features, uncompressed. */
  long totalBytes() {
    return runs.stream().mapToLong(Run::bytes).sum();
  }

  @Override
  public long diskUsageBytes() {
    return diskBytesWritten.sum();
  }

  @Override
  public long estimateMemoryUsageBytes() {
    return heapBytesUsed.get();
  }

  /** Returns a writer for one thread to add features with. */
  CloseableConsumer<SortableFeature> writerForThread() {
    var writer = new Writer();
    openWriters.add(writer);
    return writer;
  }

  /** Writes a manifest of the run files to {@code path} so a later run can {@link #restore(Path)} them. */
  void saveManifest(Path path) {
    List<String> fileNames = new ArrayList<>();
    for (Run run : runs) {
      if (!(run instanceof FileRun fileRun)) {
        throw new IllegalStateException("Features held in memory can't be reused");
      }
      fileNames.add(fileRun.path().getFileName().toString());
    }
    var manifest = new Manifest(fileNames, numFeaturesWritten());
    try {
      OBJECT_MAPPER.writeValue(path.toFile(), manifest);
    } catch (IOException e) {
      throw new UncheckedIOException("Unable to save run manifest to " + path, e);
    }
  }

  /** Adds the runs listed in a manifest from {@link #saveManifest(Path)}. */
  void restore(Path path) {
    Manifest manifest;
    try {
      manifest = OBJECT_MAPPER.readValue(path.toFile(), Manifest.class);
    } catch (IOException e) {
      throw new UncheckedIOException("Unable to load run manifest from " + path, e);
    }
    for (String fileName : manifest.runs()) {
      runs.add(FileRun.read(dir.resolve(fileName)));
    }
    featuresRestored += manifest.features();
  }

  private record Manifest(List<String> runs, long features) {}

  /**
   * Stores the features of writers that are still open as runs, then maps the run files into memory so they can be
   * read. Call once no thread writes anymore.
   */
  synchronized void openForReading() {
    if (arena == null) {
      for (Writer writer : List.copyOf(openWriters)) {
        writer.close();
      }
      arena = Arena.ofShared();
      for (Run run : runs) {
        if (run instanceof FileRun fileRun) {
          fileRun.map(arena);
        }
      }
      logRuns();
    }
  }

  private void logRuns() {
    if (runs.isEmpty() || !LOGGER.isInfoEnabled()) {
      return;
    }
    var format = Format.defaultInstance();
    LongSummaryStatistics inMemory = runs.stream().filter(MemoryRun.class::isInstance).mapToLong(Run::bytes)
      .summaryStatistics();
    LongSummaryStatistics inFiles = runs.stream().filter(FileRun.class::isInstance).mapToLong(Run::bytes)
      .summaryStatistics();
    LongSummaryStatistics all = runs.stream().mapToLong(Run::bytes).summaryStatistics();
    LOGGER.info("Sorted runs: {} in memory ({}), {} in files ({}), {} to {} each",
      inMemory.getCount(),
      format.storage(inMemory.getSum()),
      inFiles.getCount(),
      format.storage(inFiles.getSum()),
      format.storage(all.getMin()),
      format.storage(all.getMax()));
  }

  /** Unmaps the run files once nothing reads them anymore, and drops the runs in memory. */
  synchronized void close() {
    if (arena != null) {
      arena.close();
      arena = null;
    }
    runs.clear();
    heapBytesUsed.set(0);
  }

  /**
   * Splits all tiles into consecutive {@link FeatureGroup.TileRange TileRanges} of whole tiles holding about
   * {@code targetBytes} of features each, in tile order from one dispatch thread to plan ranges to hand off to workers.
   * <p>
   * A range ends before the span of some run that would push it past the target, so a tile bigger than the target gets
   * a range (nearly) to itself. Byte counts are exact to within one span per run at each end.
   */
  void forEachTileRange(long targetBytes, Consumer<FeatureGroup.TileRange> consumer) {
    Run[] all = runs.toArray(Run[]::new);
    int[] nextSpan = new int[all.length];
    var heap = LongMinHeap.newUnsignedArrayHeap(Math.max(1, all.length), (a, b) -> 0);
    for (int i = 0; i < all.length; i++) {
      if (all[i].spans() > 0) {
        heap.push(i, all[i].spanFirstTiles()[0]);
      }
    }
    long startTile = 0;
    long bytes = 0;
    while (!heap.isEmpty()) {
      long tile = heap.peekValue();
      long bytesFromTile = 0;
      // grab any other spans belonging to this same tile
      while (!heap.isEmpty() && heap.peekValue() == tile) {
        int i = heap.peekId();
        Run run = all[i];
        int span = nextSpan[i]++;
        bytesFromTile += run.spanStarts()[span + 1] - run.spanStarts()[span];
        if (nextSpan[i] < run.spans()) {
          heap.updateHead(run.spanFirstTiles()[nextSpan[i]]);
        } else {
          heap.poll();
        }
      }
      if (bytes > 0 && bytes + bytesFromTile > targetBytes) {
        consumer.accept(new FeatureGroup.TileRange(startTile, tile, bytes));
        startTile = tile;
        bytes = 0;
      }
      bytes += bytesFromTile;
    }
    if (bytes > 0) {
      consumer.accept(new FeatureGroup.TileRange(startTile, END_TILE, bytes));
    }
  }

  /**
   * Returns the features with tiles in {@code [startTile, endTile)} in sorted order. Safe to call from several threads
   * at once after {@link #openForReading()}.
   */
  Iterator<SortableFeature> iterator(long startTile, long endTile) {
    List<Cursor> cursors = new ArrayList<>();
    for (Run run : runs) {
      int span = Arrays.binarySearch(run.spanFirstTiles(), startTile);
      if (span < 0) {
        // the span before the insertion point may hold the first tiles in the range
        span = Math.max(0, -span - 2);
      }
      if (span < run.spans() && run.spanFirstTiles()[span] < endTile) {
        var cursor = new Cursor(run, span, startTile, endTile);
        if (cursor.hasNext()) {
          cursors.add(cursor);
        }
      }
    }
    return LongMerger.mergeIterators(cursors, SortableFeature.COMPARE_BYTES);
  }

  /**
   * A sorted run.
   * <p>
   * {@code spanFirstTiles[i]} is the first tile in span {@code i}, and the span's records sit at {@code [spanStarts[i],
   * spanStarts[i + 1])} in the uncompressed run, so {@code spanStarts} has one more entry than there are spans.
   */
  private sealed interface Run {

    long[] spanFirstTiles();

    long[] spanStarts();

    default int spans() {
      return spanFirstTiles().length;
    }

    default long bytes() {
      return spanStarts()[spans()];
    }

    /** Returns the records of span {@code i}, using {@code buffer} if it needs to decompress them. */
    MemorySegment span(int i, SpanBuffer buffer);
  }

  /** A run held in memory, one {@code byte[]} per span. */
  @SuppressWarnings("java:S6218") // private and nothing uses equals/hashcode
  private record MemoryRun(long[] spanFirstTiles, long[] spanStarts, byte[][] spanData) implements Run {

    @Override
    public MemorySegment span(int i, SpanBuffer buffer) {
      return MemorySegment.ofArray(spanData[i]);
    }

    long heapBytes() {
      long bytes = MemoryEstimator.estimateSize(spanFirstTiles) +
        MemoryEstimator.estimateSize(spanStarts) +
        MemoryEstimator.estimateSize(spanData);
      for (byte[] span : spanData) {
        bytes += MemoryEstimator.estimateSize(span);
      }
      return bytes;
    }
  }

  /**
   * A run in a file: its spans, then an index with the start tile, uncompressed start and file position of each span,
   * then a footer with the number of spans and whether they are compressed.
   */
  private static final class FileRun implements Run {

    private static final int FOOTER_BYTES = Integer.BYTES + 1;
    private final Path path;
    private final long[] spanFirstTiles;
    private final long[] spanStarts;
    private final long[] spanFilePositions;
    private final boolean compressed;
    private MemorySegment mapped;

    private FileRun(Path path, long[] spanFirstTiles, long[] spanStarts, long[] spanFilePositions, boolean compressed) {
      this.path = path;
      this.spanFirstTiles = spanFirstTiles;
      this.spanStarts = spanStarts;
      this.spanFilePositions = spanFilePositions;
      this.compressed = compressed;
    }

    static FileRun read(Path path) {
      try (
        var channel = FileChannel.open(path, StandardOpenOption.READ);
        var arena = Arena.ofConfined()
      ) {
        var file = channel.map(FileChannel.MapMode.READ_ONLY, 0, channel.size(), arena);
        long footer = file.byteSize() - FOOTER_BYTES;
        int spans = file.get(SEGMENT_INT_BE, footer);
        boolean compressed = file.get(ValueLayout.JAVA_BYTE, footer + Integer.BYTES) != 0;
        long indexStart = footer - (3L * spans + 2) * Long.BYTES;
        long[] spanFirstTiles = file.asSlice(indexStart, (long) spans * Long.BYTES).toArray(SEGMENT_LONG);
        long[] spanStarts =
          file.asSlice(indexStart + (long) spans * Long.BYTES, (spans + 1L) * Long.BYTES).toArray(SEGMENT_LONG);
        long[] spanFilePositions =
          file.asSlice(indexStart + (2L * spans + 1) * Long.BYTES, (spans + 1L) * Long.BYTES).toArray(SEGMENT_LONG);
        return new FileRun(path, spanFirstTiles, spanStarts, spanFilePositions, compressed);
      } catch (IOException e) {
        throw new UncheckedIOException("Unable to read run " + path, e);
      }
    }

    Path path() {
      return path;
    }

    @Override
    public long[] spanFirstTiles() {
      return spanFirstTiles;
    }

    @Override
    public long[] spanStarts() {
      return spanStarts;
    }

    void map(Arena arena) {
      try (var channel = FileChannel.open(path, StandardOpenOption.READ)) {
        mapped = channel.map(FileChannel.MapMode.READ_ONLY, 0, spanFilePositions[spans()], arena);
      } catch (IOException e) {
        throw new UncheckedIOException("Unable to map run " + path, e);
      }
    }

    @Override
    public MemorySegment span(int i, SpanBuffer buffer) {
      long position = spanFilePositions[i];
      long fileBytes = spanFilePositions[i + 1] - position;
      if (!compressed) {
        return mapped.asSlice(position, fileBytes);
      }
      int spanBytes = (int) (spanStarts[i + 1] - spanStarts[i]);
      return buffer.decompress(mapped.asSlice(position, fileBytes), spanBytes);
    }
  }

  /** Reusable arrays for one reader to decompress spans into. */
  private static final class SpanBuffer {

    private byte[] compressed = new byte[0];
    private byte[] uncompressed = new byte[0];

    MemorySegment decompress(MemorySegment source, int uncompressedBytes) {
      int compressedBytes = (int) source.byteSize();
      if (compressed.length < compressedBytes) {
        compressed = new byte[compressedBytes];
      }
      if (uncompressed.length < uncompressedBytes) {
        uncompressed = new byte[uncompressedBytes];
      }
      MemorySegment.copy(source, ValueLayout.JAVA_BYTE, 0, compressed, 0, compressedBytes);
      try {
        Snappy.uncompress(compressed, 0, compressedBytes, uncompressed, 0);
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
      return MemorySegment.ofArray(uncompressed).asSlice(0, uncompressedBytes);
    }
  }

  /** Reads one run's features with tiles in {@code [startTile, endTile)}, starting at span {@code span}. */
  private static final class Cursor implements Iterator<SortableFeature> {

    private final Run run;
    private final long endTile;
    // review: memory: with --compress_temp every cursor keeps its own ~16 KB+ uncompressed + compressed arrays, and a range opens a cursor per run, so live buffers ~= runs x encoders x ~24 KB; runs = 16 x threads x total / heap (create()), e.g. planet 270 GB, 64 threads, -Xmx32g: ~8.6k runs x 64 x 24 KB ~= 13 GB on top of the heap/4 in-flight budget. Unmeasured on the planet; at least share the compressed scratch per iterator.
    private final SpanBuffer buffer = new SpanBuffer();
    private int span;
    private MemorySegment records;
    private long position = 0;
    private SortableFeature next;

    Cursor(Run run, int span, long startTile, long endTile) {
      this.run = run;
      this.endTile = endTile;
      this.span = span;
      this.records = run.span(span, buffer);
      // the first span may start with tiles before the range
      while (position < records.byteSize() &&
        FeatureGroup.extractTileFromKey(records.get(SEGMENT_LONG, position)) < startTile) {
        position += RECORD_HEADER_BYTES + records.get(SEGMENT_INT_BE, position + Long.BYTES);
      }
      advance();
    }

    private void advance() {
      if (position >= records.byteSize()) {
        if (++span >= run.spans() || run.spanFirstTiles()[span] >= endTile) {
          next = null;
          return;
        }
        records = run.span(span, buffer);
        position = 0;
      }
      long key = records.get(SEGMENT_LONG, position);
      if (FeatureGroup.extractTileFromKey(key) >= endTile) {
        next = null;
        return;
      }
      int length = records.get(SEGMENT_INT_BE, position + Long.BYTES);
      byte[] value = new byte[length];
      MemorySegment.copy(records, ValueLayout.JAVA_BYTE, position + RECORD_HEADER_BYTES, value, 0, length);
      position += RECORD_HEADER_BYTES + length;
      next = new SortableFeature(key, value);
    }

    @Override
    public boolean hasNext() {
      return next != null;
    }

    @Override
    public SortableFeature next() {
      SortableFeature result = next;
      if (result == null) {
        throw new NoSuchElementException();
      }
      advance();
      return result;
    }
  }

  /** Stages one thread's features and stores them as a sorted run when it holds {@link #maxRunBytes} or closes. */
  @NotThreadSafe
  private final class Writer implements CloseableConsumer<SortableFeature> {

    private final StagedFeatures staged = new StagedFeatures();
    private final Counter features = featuresWritten.counterForThread();

    @Override
    public void accept(SortableFeature feature) {
      // TODO: let the feature encoder write into staging directly
      features.inc();
      staged.add(feature.key(), feature.value());
      if (staged.valueBytes() + (long) staged.size() * RECORD_HEADER_BYTES >= maxRunBytes) {
        storeRun();
      }
    }

    private void storeRun() {
      if (staged.isEmpty()) {
        return;
      }
      staged.sort();
      runs.add(dir == null ? storeInMemory() : storeInFile());
      staged.clear();
    }

    private MemoryRun storeInMemory() {
      List<byte[]> spans = new ArrayList<>();
      var builder = new MemoryRunBuilder(spans);
      builder.addAll(staged);
      var run = builder.finish();
      heapBytesUsed.addAndGet(run.heapBytes());
      return run;
    }

    private FileRun storeInFile() {
      Path path = dir.resolve("run" + runNumber.incrementAndGet());
      if (!keepOnDisk) {
        FileUtils.deleteOnExit(path);
      }
      fileWriters.acquireUninterruptibly();
      try (var out = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(path), 1 << 20))) {
        var builder = new FileRunBuilder(out);
        builder.addAll(staged);
        return builder.finish(path);
      } catch (IOException e) {
        throw new UncheckedIOException("Unable to write run " + path, e);
      } finally {
        fileWriters.release();
      }
    }

    @Override
    public void close() {
      if (openWriters.remove(this)) {
        storeRun();
        staged.release();
      }
    }
  }

  /** Cuts sorted features into spans of records that start at a tile boundary. */
  private abstract static class RunBuilder {

    final LongArrayList spanFirstTiles = new LongArrayList();
    final LongArrayList spanStarts = new LongArrayList();
    private byte[] span = new byte[2 * SPAN_BYTES];
    private int spanLength = 0;
    private long runBytes = 0;
    private long lastTile = -1;

    void addAll(StagedFeatures staged) {
      for (int i = 0; i < staged.size(); i++) {
        add(staged.key(i), staged.valueBlock(i), staged.valueOffset(i), staged.valueLength(i));
      }
      finishSpan();
      spanStarts.add(runBytes);
    }

    private void add(long key, byte[] block, int offset, int length) {
      long tile = FeatureGroup.extractTileFromKey(key);
      if (tile != lastTile) {
        if (spanLength >= SPAN_BYTES) {
          finishSpan();
        }
        if (spanLength == 0) {
          spanFirstTiles.add(tile);
          spanStarts.add(runBytes);
        }
        lastTile = tile;
      }
      int recordBytes = RECORD_HEADER_BYTES + length;
      if (spanLength + recordBytes > span.length) {
        span = Arrays.copyOf(span, Math.max(span.length * 2, spanLength + recordBytes));
      }
      LONG_BE.set(span, spanLength, key);
      INT_BE.set(span, spanLength + Long.BYTES, length);
      System.arraycopy(block, offset, span, spanLength + RECORD_HEADER_BYTES, length);
      spanLength += recordBytes;
      runBytes += recordBytes;
    }

    private void finishSpan() {
      if (spanLength > 0) {
        storeSpan(span, spanLength);
        spanLength = 0;
      }
    }

    abstract void storeSpan(byte[] records, int length);
  }

  /** Stores spans in memory. */
  private final class MemoryRunBuilder extends RunBuilder {

    private final List<byte[]> spans;

    MemoryRunBuilder(List<byte[]> spans) {
      this.spans = spans;
    }

    @Override
    void storeSpan(byte[] records, int length) {
      spans.add(Arrays.copyOf(records, length));
    }

    public MemoryRun finish() {
      return new MemoryRun(spanFirstTiles.toArray(), spanStarts.toArray(), spans.toArray(byte[][]::new));
    }
  }

  /** Writes spans to a run file, compressed if {@link #compress} is set, followed by the index and footer. */
  private final class FileRunBuilder extends RunBuilder {

    private final DataOutputStream out;
    private final LongArrayList spanFilePositions = new LongArrayList();
    private byte[] compressed = new byte[0];
    private long filePosition = 0;

    FileRunBuilder(DataOutputStream out) {
      this.out = out;
    }

    @Override
    void storeSpan(byte[] records, int length) {
      try {
        spanFilePositions.add(filePosition);
        if (compress) {
          int maxBytes = Snappy.maxCompressedLength(length);
          if (compressed.length < maxBytes) {
            compressed = new byte[maxBytes];
          }
          int compressedBytes = Snappy.compress(records, 0, length, compressed, 0);
          write(out, compressed, compressedBytes);
        } else {
          write(out, records, length);
        }
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }

    private void write(OutputStream stream, byte[] bytes, int length) throws IOException {
      stream.write(bytes, 0, length);
      filePosition += length;
      diskBytesWritten.add(length);
    }

    FileRun finish(Path path) throws IOException {
      spanFilePositions.add(filePosition);
      long[] tiles = spanFirstTiles.toArray();
      long[] starts = spanStarts.toArray();
      long[] positions = spanFilePositions.toArray();
      for (long[] array : List.of(tiles, starts, positions)) {
        for (long value : array) {
          out.writeLong(value);
        }
      }
      int spans = tiles.length;
      out.writeInt(spans);
      out.writeByte(compress ? 1 : 0);
      long indexBytes = (3L * spans + 2) * Long.BYTES + FileRun.FOOTER_BYTES;
      diskBytesWritten.add(indexBytes);
      return new FileRun(path, tiles, starts, positions, compress);
    }
  }
}
