package com.onthegomap.planetiler.archive;

import static com.onthegomap.planetiler.util.CompletableFutures.joinFutures;
import static com.onthegomap.planetiler.util.Gzip.gzip;

import com.onthegomap.planetiler.VectorTile;
import com.onthegomap.planetiler.collection.FeatureGroup;
import com.onthegomap.planetiler.config.PlanetilerConfig;
import com.onthegomap.planetiler.geo.TileCoord;
import com.onthegomap.planetiler.stats.Counter;
import com.onthegomap.planetiler.stats.ProcessInfo;
import com.onthegomap.planetiler.stats.ProgressLoggers;
import com.onthegomap.planetiler.stats.Stats;
import com.onthegomap.planetiler.stats.Timer;
import com.onthegomap.planetiler.util.DiskBacked;
import com.onthegomap.planetiler.util.Format;
import com.onthegomap.planetiler.util.Hashing;
import com.onthegomap.planetiler.util.LayerAttrStats;
import com.onthegomap.planetiler.util.TileSizeStats;
import com.onthegomap.planetiler.util.TileWeights;
import com.onthegomap.planetiler.util.TilesetSummaryStatistics;
import com.onthegomap.planetiler.worker.WorkQueue;
import com.onthegomap.planetiler.worker.WorkerPipeline;
import java.io.IOException;
import java.nio.file.Path;
import java.text.NumberFormat;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Final stage of the map generation process that encodes vector tiles using {@link VectorTile} and writes them to a
 * {@link WriteableTileArchive}.
 */
public class TileArchiveWriter {

  private static final Logger LOGGER = LoggerFactory.getLogger(TileArchiveWriter.class);
  private final Counter.Readable featuresProcessed;
  private final Supplier<TileEncoder> tileEncoderFactory;
  private final Counter memoizedTiles;
  private final WriteableTileArchive archive;
  private final PlanetilerConfig config;
  private final Stats stats;
  private final Counter.Readable[] tilesByZoom;
  private final FeatureGroup features;
  private final AtomicReference<TileCoord> lastTileWritten = new AtomicReference<>();
  private final TileArchiveMetadata tileArchiveMetadata;
  private final TilesetSummaryStatistics tileStats;
  private final LayerAttrStats layerAttrStats = new LayerAttrStats();

  private TileArchiveWriter(FeatureGroup features, WriteableTileArchive archive,
    PlanetilerConfig config, TileArchiveMetadata tileArchiveMetadata, Stats stats) {
    this.tileStats = new TilesetSummaryStatistics(
      TileWeights.readFromFile(config.tileWeights(), tile -> tile.z() <= config.maxzoom() &&
        config.bounds().tileExtents().test(tile)));
    this.features = features;
    this.archive = archive;
    this.config = config;
    this.tileArchiveMetadata = tileArchiveMetadata;
    this.stats = stats;
    tileEncoderFactory = TileEncoder.factory(config, stats);
    tilesByZoom = IntStream.rangeClosed(0, config.maxzoom())
      .mapToObj(i -> Counter.newSingleThreadCounter())
      .toArray(Counter.Readable[]::new);
    memoizedTiles = stats.longCounter("archive_memoized_tiles");
    featuresProcessed = stats.longCounter("archive_features_processed");
    Map<String, LongSupplier> countsByZoom = new LinkedHashMap<>();
    for (int zoom = config.minzoom(); zoom <= config.maxzoom(); zoom++) {
      countsByZoom.put(Integer.toString(zoom), tilesByZoom[zoom]);
    }
    stats.counter("archive_tiles_written", "zoom", () -> countsByZoom);
  }

  /**
   * Reads all {@code features}, encodes them in parallel, writes to {@code output}, and returns the number of tiles
   * written.
   */
  public static long writeOutput(FeatureGroup features, WriteableTileArchive output, DiskBacked fileSize,
    TileArchiveMetadata tileArchiveMetadata, Path layerStatsPath, PlanetilerConfig config, Stats stats) {
    var timer = stats.startStage("archive");
    features.prepare();
    int encodeThreads = config.threads();
    var inFlight =
      new InFlightByteThrottler(features.totalBytes(), features.tileRangeReadOverheadBytes(), encodeThreads);
    long tileRangeBytes = inFlight.tileRangeBytes;
    LOGGER.atDebug()
      .setMessage("Reading {} of features from {} sorted runs in tile ranges of {}, {} in flight")
      .addArgument(() -> Format.defaultInstance().storage(features.totalBytes()))
      .addArgument(features::numRuns)
      .addArgument(() -> Format.defaultInstance().storage(tileRangeBytes))
      .addArgument(() -> Format.defaultInstance().storage(inFlight.capacity))
      .log();

    TileArchiveWriter writer = new TileArchiveWriter(features, output, config, tileArchiveMetadata, stats);

    var pipeline = WorkerPipeline.start("archive", stats);

    /*
     * The dispatcher cuts the tiles into ranges and sends each range to both an encoder and the writer, which waits
     * for each range to be encoded in the order it was dispatched, so tiles get written in order while the encoders
     * work in parallel. The in-flight budget is the only limit on how far the encoders get ahead of the writer, so the
     * queues are big enough to never fill up.
     */
    int queueSize = 100_000;
    WorkQueue<TileBatch> writerQueue = new WorkQueue<>("archive_writer_queue", queueSize, 1, stats);
    WorkQueue<TileBatch> layerStatsQueue = new WorkQueue<>("archive_layerstats_queue", queueSize, 1, stats);
    WorkerPipeline<TileBatch> encodeBranch = pipeline
      .<TileBatch>fromGenerator("dispatch", next -> {
        try (writerQueue; layerStatsQueue) {
          var writerEnqueuer = writerQueue.threadLocalWriter();
          var statsEnqueuer = layerStatsQueue.threadLocalWriter();
          features.forEachTileRange(tileRangeBytes, range -> {
            inFlight.acquire(range.bytes());
            var batch = new TileBatch(range, config.outputLayerStats() ? 2 : 1);
            next.accept(batch);
            writerEnqueuer.accept(batch);
            if (config.outputLayerStats()) {
              statsEnqueuer.accept(batch);
            }
          });
        }
      })
      .addBuffer("tile_range_queue", queueSize)
      .sinkTo("encode", encodeThreads, batches -> writer.tileEncoderSink(batches, inFlight));

    // ensure to initialize the archive BEFORE starting to write any tiles
    output.initialize();

    // the tile writer will wait on the result of each batch to ensure tiles are written in order
    WorkerPipeline<TileBatch> writeBranch = pipeline.readFromQueue(writerQueue)
      .sinkTo("write", config.tileWriteThreads(), batches -> writer.tileWriter(batches, inFlight));

    WorkerPipeline<TileBatch> layerStatsBranch = null;

    if (config.outputLayerStats()) {
      layerStatsBranch = pipeline.readFromQueue(layerStatsQueue)
        .sinkTo("stats", 1, tileStatsWriter(layerStatsPath, inFlight));
    }

    var loggers = ProgressLoggers.create()
      .addRatePercentCounter("features", features.numFeaturesWritten(), writer.featuresProcessed, true)
      .addFileSize(features)
      .addRateCounter("tiles", writer::tilesEmitted)
      .addFileSize(fileSize)
      .newLine()
      .addProcessStats()
      .newLine()
      .addPipelineStats(encodeBranch)
      .addPipelineStats(writeBranch);
    if (layerStatsBranch != null) {
      loggers.addPipelineStats(layerStatsBranch);
    }
    loggers.newLine()
      .add(writer::getLastTileLogDetails);

    final CompletableFuture<Void> tileWritersFuture = writeBranch.done();
    final CompletableFuture<Void> layerStatsFuture =
      layerStatsBranch == null ? CompletableFuture.completedFuture(null) : layerStatsBranch.done();
    final CompletableFuture<Void> archiveFinisher =
      CompletableFuture.allOf(tileWritersFuture, layerStatsFuture).thenRun(writer::finishArchive);

    var doneFuture = joinFutures(tileWritersFuture, layerStatsFuture, encodeBranch.done(), archiveFinisher);
    // If a step fails, let the dispatcher run to the end instead of hanging.
    doneFuture.whenComplete((result, error) -> inFlight.stopLimiting());
    loggers.awaitAndLog(doneFuture, config.logInterval());
    writer.printTileStats();
    timer.stop();
    return writer.tilesEmitted();
  }

  /**
   * Picks the size of the tile ranges to encode, and throttles the ranges in flight to maximize throughput while
   * staying within memory budget.
   * <p>
   * A range counts its bytes of features from when it is dispatched until it is encoded, then only the bytes of its
   * encoded tiles until the tile writer (and the layer stats writer, if there is one) are done with them.
   */
  private static final class InFlightByteThrottler {

    // Semaphore permits are ints, so count KiB to allow budgets over 2 GB.
    private static final int BYTES_PER_PERMIT = 1024;

    private final long tileRangeBytes;
    private final long capacity;
    private final int capacityPermits;
    private final Semaphore permits;
    private volatile boolean limiting = true;

    private InFlightByteThrottler(long totalBytes, long tileRangeReadOverheadBytes, int encodeThreads) {
      // Target each encoder getting about 50 ranges to balance the load...
      long targetRangeBytes = totalBytes / (encodeThreads * 50L);
      // cap at 64MB since anything bigger only adds memory for encoded tiles waiting to be written.
      targetRangeBytes = Math.min(targetRangeBytes, 64_000_000);
      // but no smaller than what each range read costs anyway to avoid wasting read bytes
      tileRangeBytes = Math.max(targetRangeBytes, tileRangeReadOverheadBytes);

      // Target a big enough limit to keep all workers busy, guess that a slow range takes ~16x longer than average
      long targetCapacity = 16L * encodeThreads * tileRangeBytes;
      // but cap at 1/4 available memory
      targetCapacity = Math.min(targetCapacity, ProcessInfo.getMaxMemoryBytes() / 4);
      capacity = Math.max(targetCapacity, 2 * tileRangeBytes);

      // Leaves room for stopLimiting to add a whole budget's worth of permits without overflowing.
      capacityPermits = (int) Math.min(Math.ceilDiv(capacity, BYTES_PER_PERMIT), Integer.MAX_VALUE / 2);
      permits = new Semaphore(capacityPermits);
    }

    // A range bigger than the whole budget still gets dispatched once nothing else is in flight.
    private int permitsFor(long bytes) {
      return (int) Math.min(Math.ceilDiv(bytes, BYTES_PER_PERMIT), capacityPermits);
    }

    void acquire(long bytes) {
      if (limiting) {
        try {
          permits.acquire(permitsFor(bytes));
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException(e);
        }
      }
    }

    void encoded(long rangeBytes, long encodedBytes) {
      release(permitsFor(rangeBytes) - permitsHeldWhileEncoded(rangeBytes, encodedBytes));
    }

    void doneReading(long rangeBytes, long encodedBytes) {
      release(permitsHeldWhileEncoded(rangeBytes, encodedBytes));
    }

    /*
     * Encoded tiles are much smaller than the features they come from, so giving the rest of the range's budget back
     * once it's encoded lets the other encoders keep going while the writer waits on a slow range.
     */
    private int permitsHeldWhileEncoded(long rangeBytes, long encodedBytes) {
      return Math.min(permitsFor(rangeBytes), permitsFor(encodedBytes));
    }

    private void release(int numPermits) {
      if (limiting) {
        permits.release(numPermits);
      }
    }

    /** Lets every later {@link #acquire} return right away, including one that is waiting now. */
    void stopLimiting() {
      limiting = false;
      // also unblock anything that's currently waiting
      permits.release(capacityPermits);
    }
  }

  private static WorkerPipeline.SinkStep<TileBatch> tileStatsWriter(Path layerStatsPath,
    InFlightByteThrottler inFlight) {
    return prev -> {
      try (var statsWriter = TileSizeStats.newWriter(layerStatsPath)) {
        statsWriter.write(TileSizeStats.headerRow());
        for (var batch : prev) {
          for (var encodedTile : batch.out().get().tiles()) {
            for (var line : encodedTile.layerStats()) {
              statsWriter.write(line);
            }
          }
          batch.doneReading(inFlight);
        }
      }
    };
  }

  private String getLastTileLogDetails() {
    TileCoord lastTile = lastTileWritten.get();
    String blurb;
    if (lastTile == null) {
      blurb = "n/a";
    } else {
      blurb = "%d/%d/%d (z%d %s) %s".formatted(
        lastTile.z(), lastTile.x(), lastTile.y(),
        lastTile.z(),
        Format.defaultInstance().percent(archive.tileOrder().progressOnLevel(lastTile, config.bounds().tileExtents())),
        lastTile.getDebugUrl(config.debugUrlPattern())
      );
    }
    return "last tile: " + blurb;
  }

  private void tileEncoderSink(Iterable<TileBatch> prev, InFlightByteThrottler inFlight) throws IOException {
    try (var tileEncoder = tileEncoderFactory.get()) {
      encodeTiles(prev, tileEncoder, inFlight);
    }
  }

  private void encodeTiles(Iterable<TileBatch> prev, TileEncoder tileEncoder, InFlightByteThrottler inFlight)
    throws IOException {
    /*
     * To optimize emitting many identical consecutive tiles (like large ocean areas), memoize output to avoid
     * recomputing if the input hasn't changed.
     */
    byte[] lastBytes = null, lastEncoded = null;
    Long lastTileDataHash = null;
    boolean lastIsFill = false;
    List<TileSizeStats.LayerStats> lastLayerStats = null;
    boolean skipFilled = config.skipFilledTiles();
    var layerStatsSerializer = TileSizeStats.newThreadLocalSerializer();
    boolean includeIds = !config.excludeIds();

    var tileStatsUpdater = tileStats.threadLocalUpdater();
    var layerAttrStatsUpdater = layerAttrStats.handlerForThread();
    for (TileBatch batch : prev) {
      try {
        List<TileEncodingResult> result = new ArrayList<>();
        long encodedBytes = 0;
        FeatureGroup.TileFeatures last = null;
        var range = batch.range;
        for (FeatureGroup.TileFeatures tileFeatures : features.tilesInRange(range.startTile(), range.endTile())) {
          featuresProcessed.incBy(tileFeatures.getNumFeaturesProcessed());
          byte[] bytes;
          byte[] encoded;
          List<TileSizeStats.LayerStats> layerStats;
          Long tileDataHash;
          if (tileFeatures.producesSameOutputAs(last)) {
            bytes = lastBytes;
            encoded = lastEncoded;
            tileDataHash = lastTileDataHash;
            layerStats = lastLayerStats;
            memoizedTiles.inc();
          } else {
            VectorTile tile = tileFeatures.getVectorTile(layerAttrStatsUpdater);
            if (tile.isEmpty()) {
              continue;
            } else if ((skipFilled && (lastIsFill = tile.containsOnlyFills()))) {
              encoded = null;
              layerStats = null;
              bytes = null;
            } else {
              var encodedTile = tileEncoder.encode(tile, includeIds);
              encoded = encodedTile.bytes();
              layerStats = encodedTile.layerStats();
              bytes = switch (config.tileCompression()) {
                case GZIP -> gzip(encoded);
                case NONE -> encoded;
                case UNKNOWN -> throw new IllegalArgumentException("cannot compress \"UNKNOWN\"");
              };
              if (encoded.length > config.tileWarningSizeBytes()) {
                LOGGER.warn("{} {}kb uncompressed",
                  tileFeatures.tileCoord(),
                  encoded.length / 1024);
              }
            }
            lastLayerStats = layerStats;
            lastEncoded = encoded;
            lastBytes = bytes;
            last = tileFeatures;
            if (archive.deduplicates() && tile.likelyToBeDuplicated() && bytes != null) {
              tileDataHash = generateContentHash(bytes);
            } else {
              tileDataHash = null;
            }
            lastTileDataHash = tileDataHash;
          }
          if (!(skipFilled && lastIsFill) && bytes != null) {
            tileStatsUpdater.recordTile(tileFeatures.tileCoord(), bytes.length, layerStats);
            List<String> layerStatsRows = config.outputLayerStats() ?
              layerStatsSerializer.formatOutputRows(tileFeatures.tileCoord(), bytes.length, layerStats) :
              List.of();
            result.add(
              new TileEncodingResult(
                tileFeatures.tileCoord(),
                bytes,
                encoded.length,
                tileDataHash == null ? OptionalLong.empty() : OptionalLong.of(tileDataHash),
                layerStatsRows
              )
            );
            encodedBytes += bytes.length;
            for (String row : layerStatsRows) {
              encodedBytes += row.length();
            }
          }
        }
        inFlight.encoded(range.bytes(), encodedBytes);
        // hand result off to writer
        batch.out.complete(new EncodedTiles(result, encodedBytes));
      } catch (Throwable e) { // NOSONAR - re-thrown
        batch.out.completeExceptionally(e);
        throw e;
      }
    }
  }

  private final AtomicBoolean firstTileWriterTracker = new AtomicBoolean(true);

  private void tileWriter(Iterable<TileBatch> tileBatches, InFlightByteThrottler inFlight)
    throws ExecutionException, InterruptedException {

    final boolean firstTileWriter = firstTileWriterTracker.compareAndExchange(true, false);

    var f = NumberFormat.getNumberInstance(Locale.getDefault());
    f.setMaximumFractionDigits(5);

    var order = archive.tileOrder();

    TileCoord lastTile = null;
    Timer time = null;
    int currentZ = Integer.MIN_VALUE;
    try (var tileWriter = archive.newTileWriter()) {
      for (TileBatch batch : tileBatches) {
        for (var encodedTile : batch.out.get().tiles()) {
          TileCoord tileCoord = encodedTile.coord();
          assert lastTile == null ||
            order.encode(tileCoord) > order.encode(lastTile) : "Tiles out of order %s before %s"
              .formatted(lastTile, tileCoord);
          lastTile = encodedTile.coord();
          int z = tileCoord.z();
          if (z != currentZ) {
            // for multiple writers the starting/finish log message of the _first_ tilewriter
            // is not 100% accurate in terms of overall "zoom-progress",
            // but it should be a "good-enough" indicator for "zoom-progress"-logging
            if (firstTileWriter) {
              if (time == null) {
                LOGGER.debug("Starting z{}", z);
              } else {
                LOGGER.debug("Finished z{} in {}, now starting z{}", currentZ, time.stop(), z);
              }
            }
            time = Timer.start();
            currentZ = z;
          }
          tileWriter.write(encodedTile);

          stats.wroteTile(z, encodedTile.tileData().length);
          tilesByZoom[z].inc();
        }
        lastTileWritten.set(lastTile);
        batch.doneReading(inFlight);
      }
      tileWriter.printStats();
    }

    if (time != null) {
      LOGGER.debug("Finished z{} in {}", currentZ, time.stop());
    }
  }

  @SuppressWarnings("java:S2629")
  private void printTileStats() {
    Format format = Format.defaultInstance();
    tileStats.printStats(config.debugUrlPattern());
    LOGGER.debug(" # features: {}", format.integer(featuresProcessed.get()));
  }

  private long tilesEmitted() {
    return Stream.of(tilesByZoom).mapToLong(c -> c.get()).sum();
  }

  private void finishArchive() {
    archive.finish(tileArchiveMetadata.withLayerStats(layerAttrStats.getTileStats()));
  }

  /**
   * Generates a hash over encoded and compressed tile.
   * <p>
   * Used as an optimization to avoid writing the same (mostly ocean) tiles over and over again.
   */
  public static long generateContentHash(byte[] bytes) {
    return Hashing.fnv1a64(bytes);
  }

  /**
   * A range of tiles for an encoder thread to encode, and the future it completes to hand the encoded tiles to the
   * writer thread (and the layer stats writer).
   * <p>
   * Ranges hold about the same bytes of features, so a range may have a single large tile, or many thousands of small
   * ones, which keeps the encoders evenly busy.
   */
  private record TileBatch(
    FeatureGroup.TileRange range,
    CompletableFuture<EncodedTiles> out,
    AtomicInteger readersLeft
  ) {

    TileBatch(FeatureGroup.TileRange range, int readers) {
      this(range, new CompletableFuture<>(), new AtomicInteger(readers));
    }

    /** Called by each reader of the encoded tiles once it's done with them, so the last one frees their budget. */
    void doneReading(InFlightByteThrottler inFlight) {
      if (readersLeft.decrementAndGet() == 0) {
        inFlight.doneReading(range.bytes(), out.join().bytes());
      }
    }
  }

  /** The tiles encoded from one range, and how many bytes they hold. */
  private record EncodedTiles(List<TileEncodingResult> tiles, long bytes) {}
}
