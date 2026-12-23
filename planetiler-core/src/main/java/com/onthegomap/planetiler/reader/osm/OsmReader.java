package com.onthegomap.planetiler.reader.osm;

import static com.onthegomap.planetiler.util.MemoryEstimator.estimateSize;

import com.carrotsearch.hppc.IntArrayList;
import com.carrotsearch.hppc.IntObjectHashMap;
import com.carrotsearch.hppc.LongArrayList;
import com.carrotsearch.hppc.LongObjectHashMap;
import com.carrotsearch.hppc.ObjectIntHashMap;
import com.onthegomap.planetiler.FeatureCollector;
import com.onthegomap.planetiler.Profile;
import com.onthegomap.planetiler.collection.FeatureGroup;
import com.onthegomap.planetiler.collection.Hppc;
import com.onthegomap.planetiler.collection.LongLongMap;
import com.onthegomap.planetiler.collection.LongLongMultimap;
import com.onthegomap.planetiler.collection.SortableFeature;
import com.onthegomap.planetiler.collection.Storage;
import com.onthegomap.planetiler.config.PlanetilerConfig;
import com.onthegomap.planetiler.geo.GeoUtils;
import com.onthegomap.planetiler.geo.GeometryException;
import com.onthegomap.planetiler.reader.SourceFeature;
import com.onthegomap.planetiler.render.FeatureRenderer;
import com.onthegomap.planetiler.stats.Counter;
import com.onthegomap.planetiler.stats.ProgressLoggers;
import com.onthegomap.planetiler.stats.Stats;
import com.onthegomap.planetiler.util.AnonymousMemory;
import com.onthegomap.planetiler.util.Format;
import com.onthegomap.planetiler.util.MemoryEstimator;
import com.onthegomap.planetiler.util.RepeatedErrorLogger;
import com.onthegomap.planetiler.util.ResourceUsage;
import com.onthegomap.planetiler.worker.Distributor;
import com.onthegomap.planetiler.worker.WorkerPipeline;
import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.CoordinateList;
import org.locationtech.jts.geom.CoordinateSequence;
import org.locationtech.jts.geom.CoordinateXY;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.LineString;
import org.locationtech.jts.geom.MultiPolygon;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.geom.impl.CoordinateArraySequence;
import org.locationtech.jts.geom.impl.PackedCoordinateSequence;
import org.roaringbitmap.longlong.Roaring64Bitmap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Utility that constructs {@link SourceFeature SourceFeatures} from the raw nodes, ways, and relations contained in an
 * {@link OsmInputFile}.
 */
public class OsmReader implements Closeable, MemoryEstimator.HasEstimate {

  private static final Logger LOGGER = LoggerFactory.getLogger(OsmReader.class);
  private static final Format FORMAT = Format.defaultInstance();
  private static final int ROLE_BITS = 16;
  private static final int MAX_ROLES = (1 << ROLE_BITS) - 10;
  private static final int ROLE_SHIFT = 64 - ROLE_BITS;
  private static final int ROLE_MASK = (1 << ROLE_BITS) - 1;
  private static final long NOT_ROLE_MASK = (1L << ROLE_SHIFT) - 1L;
  private final OsmBlockSource osmBlockSource;
  private final RepeatedErrorLogger featureErrors = new RepeatedErrorLogger(LOGGER, 10);
  private final Stats stats;
  private final LongLongMap nodeLocationDb;
  private final Counter.Readable PASS1_BLOCKS = Counter.newSingleThreadCounter();
  private final Profile profile;
  private final String name;
  private final AtomicLong relationInfoSizes = new AtomicLong(0);
  // need a few large objects to process ways in relations, should be small enough to keep in memory
  // for routes (750k rels 40m ways) and boundaries (650k rels, 8m ways)
  // need to store route info to use later when processing ways
  // <~500mb
  private LongObjectHashMap<List<OsmRelationInfo>> relationInfo = Hppc.newLongObjectHashMap();
  // Pass 1 can process relations from several threads, which append to these in a different order every run, so
  // order values by relation ID (not role, since role IDs are also assigned in a different order each time planetiler
  // runs) to keep output deterministic between runs
  // ~800mb, ~1.6GB when sorting
  private LongLongMultimap.Appendable wayToRelations = LongLongMultimap.newAppendableMultimap(NOT_ROLE_MASK);
  // ~16-32mb for OMT on the planet, mostly admin_centre / label nodes of boundaries
  private LongLongMultimap.Appendable nodeToRelations = LongLongMultimap.newAppendableMultimap(NOT_ROLE_MASK);

  // ~20mb or ~40mb while sorting
  private LongLongMultimap.Appendable relationToParentRelations =
    LongLongMultimap.newAppendableMultimap(NOT_ROLE_MASK);

  private final Object relationLock = new Object();
  // for multipolygons need to store way info (20m ways, 800m nodes) to use when processing relations (4.5m)
  // ~300mb
  private Roaring64Bitmap waysInMultipolygon = new Roaring64Bitmap();
  private final Object waysInMultipolygonLock = new Object();
  // ~7GB
  private LongLongMultimap.Replaceable multipolygonWayGeometries;
  // keep track of data needed to encode/decode role strings into a long
  private final ObjectIntHashMap<String> roleIds = new ObjectIntHashMap<>();
  private final IntObjectHashMap<String> roleIdsReverse = new IntObjectHashMap<>();
  private final AtomicLong roleSizes = new AtomicLong(0);
  private final OsmPhaser pass1Phaser = new OsmPhaser(0);
  private final OsmWaySplitter waySplitter = OsmWaySplitter.roaringBitmapSplitter();
  private final AtomicLong maxWayId = new AtomicLong(Long.MIN_VALUE);

  /**
   * Constructs a new {@code OsmReader} from an {@code osmSourceProvider} that will use {@code nodeLocationDb} as a
   * temporary store for node locations.
   *
   * @param name                   ID for this reader to use in stats and logs
   * @param osmSourceProvider      the file to read raw nodes, ways, and relations from
   * @param nodeLocationDb         store that will temporarily hold node locations (encoded as a long) between passes to
   *                               reconstruct way geometries
   * @param multipolygonGeometries store that will temporarily hold multipolygon way geometries
   * @param profile                logic that defines what map features to emit for each source feature
   * @param stats                  to keep track of counters and timings
   */
  public OsmReader(String name, Supplier<OsmBlockSource> osmSourceProvider, LongLongMap nodeLocationDb,
    LongLongMultimap.Replaceable multipolygonGeometries, Profile profile, Stats stats) {
    this.name = name;
    this.osmBlockSource = osmSourceProvider.get();
    this.nodeLocationDb = nodeLocationDb;
    this.stats = stats;
    this.profile = profile;
    stats.monitorInMemoryObject("osm_relations", this);
    stats.counter("osm_pass1_elements_processed", "type", () -> Map.of(
      "blocks", PASS1_BLOCKS,
      "nodes", pass1Phaser::nodes,
      "ways", pass1Phaser::ways,
      "relations", pass1Phaser::relations
    ));
    this.multipolygonWayGeometries = multipolygonGeometries;
  }

  /**
   * Alias for {@link #OsmReader(String, Supplier, LongLongMap, LongLongMultimap.Replaceable, Profile, Stats)} that sets
   * the multipolygon geometry multimap to a default in-memory implementation.
   */
  public OsmReader(String name, Supplier<OsmBlockSource> osmSourceProvider, LongLongMap nodeLocationDb, Profile profile,
    Stats stats) {
    this(name, osmSourceProvider, nodeLocationDb, LongLongMultimap.newInMemoryReplaceableMultimap(), profile, stats);
  }

  /**
   * Pre-processes all OSM elements before {@link #pass2(FeatureGroup, PlanetilerConfig)} is used to emit map features.
   * <p>
   * Stores node locations for pass2 to use to reconstruct way geometries.
   * <p>
   * Also stores the result of {@link Profile#preprocessOsmRelation(OsmElement.Relation)} so that pass2 can know the
   * relevant relations that a way belongs to.
   *
   * @param config user-provided arguments to control the number of threads, and log interval
   */
  public void pass1(PlanetilerConfig config) {
    var timer = stats.startStage("osm_pass1");
    int threads = config.threads();
    int parseThreads = Math.max(1, threads < 8 ? threads : (threads - 1));
    pass1Phaser.registerWorkers(parseThreads);
    var pipeline = WorkerPipeline.start("osm_pass1", stats)
      .fromGenerator("read", osmBlockSource::forEachBlock)
      .addBuffer("pbf_blocks", parseThreads * 2)
      .sinkTo("process", parseThreads, this::processPass1Blocks);

    var loggers = ProgressLoggers.create()
      .addRateCounter("nodes", pass1Phaser::nodes, true)
      .addFileSizeAndRam(nodeLocationDb)
      .addRateCounter("ways", pass1Phaser::ways, true)
      .addRateCounter("rels", pass1Phaser::relations, true)
      .addRateCounter("blocks", PASS1_BLOCKS)
      .newLine()
      .addProcessStats()
      .addInMemoryObject("hppc", this)
      .newLine()
      .addPipelineStats(pipeline);
    loggers.awaitAndLog(pipeline.done(), config.logInterval());

    LOGGER.debug("Processed " + FORMAT.integer(PASS1_BLOCKS.get()) + " blocks:");
    pass1Phaser.printSummary();
    timer.stop();

    waySplitter.finish();
  }

  void processPass1Blocks(Iterable<? extends Iterable<? extends OsmElement>> blocks) {
    // may be called by multiple threads so need to synchronize access to any shared data structures
    long threadLocalMaxWayId = Long.MIN_VALUE;
    try (
      var nodeWriter = nodeLocationDb.newWriter();
      var waySplitWriter = waySplitter.writerForThread();
    ) {
      // closing can block waiting for other threads to catch up, so only close
      // phaser after finishing successfully so if an error gets thrown we
      // won't block waiting for it to print and kill the process.
      var phases = pass1Phaser.forWorker()
        .whenWorkerFinishes(OsmPhaser.Phase.NODES, nodeWriter::close);
      for (var block : blocks) {
        try (var nodeBlock = nodeWriter.newBlock()) {
          for (OsmElement element : block) {
            if (element.id() < 0) {
              throw new IllegalArgumentException("Negative OSM element IDs not supported: " + element);
            }
            if (element instanceof OsmElement.Node node) {
              phases.arriveAndWaitForOthers(OsmPhaser.Phase.NODES);
              try {
                profile.preprocessOsmNode(node);
              } catch (Exception e) {
                LOGGER.error("Error preprocessing OSM node {}", node.id(), e);
              }
              // TODO allow limiting node storage to only ones that profile cares about
              nodeBlock.put(node.id(), node.encodedLocation());
            } else if (element instanceof OsmElement.Way way) {
              phases.arriveAndWaitForOthers(OsmPhaser.Phase.WAYS);
              try {
                profile.preprocessOsmWay(way);
                if (profile.splitOsmWayAtIntersections(way)) {
                  waySplitWriter.addWay(way.nodes());
                }
              } catch (Exception e) {
                LOGGER.error("Error preprocessing OSM way {}", way.id(), e);
              }
              threadLocalMaxWayId = Math.max(threadLocalMaxWayId, way.id());
            } else if (element instanceof OsmElement.Relation relation) {
              phases.arrive(OsmPhaser.Phase.RELATIONS);
              try {
                List<OsmRelationInfo> infos = profile.preprocessOsmRelation(relation);
                if (infos != null && !infos.isEmpty()) {
                  // freeze if mutable
                  infos = List.copyOf(infos);
                  long infosBytes = MemoryEstimator.estimateObjectArraySize(infos.size());
                  for (OsmRelationInfo info : infos) {
                    infosBytes += info.estimateMemoryUsageBytes();
                  }
                  relationInfoSizes.addAndGet(infosBytes);
                  synchronized (relationLock) {
                    relationInfo.put(relation.id(), infos);
                    for (var member : relation.members()) {
                      var type = member.type();
                      if (type == OsmElement.Type.NODE) {
                        nodeToRelations.put(member.ref(), encodeRelationMembership(member.role(), relation.id()));
                      } else if (type == OsmElement.Type.WAY) {
                        wayToRelations.put(member.ref(), encodeRelationMembership(member.role(), relation.id()));
                      } else if (type == OsmElement.Type.RELATION) {
                        relationToParentRelations.put(member.ref(),
                          encodeRelationMembership(member.role(), relation.id()));
                      }
                    }
                  }
                }
              } catch (Exception e) {
                LOGGER.error("Error preprocessing OSM relation {}", relation.id(), e);
              }
              // TODO allow limiting multipolygon storage to only ones that profile cares about
              if (isMultipolygon(relation)) {
                synchronized (waysInMultipolygonLock) {
                  for (var member : relation.members()) {
                    if (member.type() == OsmElement.Type.WAY) {
                      waysInMultipolygon.add(member.ref());
                    }
                  }
                }
              }
            }
          }
        }
        PASS1_BLOCKS.inc();
      }
      phases.close();
    }
    maxWayId.accumulateAndGet(threadLocalMaxWayId, Long::max);
  }

  private static boolean isMultipolygon(OsmElement.Relation relation) {
    return relation.hasTag("type", "multipolygon", "boundary", "land_area") &&
      relation.members().stream().anyMatch(m -> m.type() == OsmElement.Type.WAY);
  }

  /**
   * Constructs geometries from OSM elements and emits map features as defined by the {@link Profile}.
   *
   * @param writer consumer that will store finished features
   * @param config user-provided arguments to control the number of threads, and log interval
   */
  public void pass2(FeatureGroup writer, PlanetilerConfig config) {
    var timer = stats.startStage("osm_pass2");
    int processThreads = config.featureProcessThreads();
    long splitWayMultiplier = getSplitWayMultiplier(maxWayId.get());
    boolean processUntaggedNodes = profile.processUntaggedOsmNodes();
    boolean prefetchNodes = nodeLocationDb.prefetches();
    Counter.MultiThreadCounter blocksProcessed = Counter.newMultiThreadCounter();
    // track relation count separately because they get enqueued onto the distributor near the end
    Counter.MultiThreadCounter relationsProcessed = Counter.newMultiThreadCounter();
    OsmPhaser pass2Phaser = new OsmPhaser(processThreads);
    stats.counter("osm_pass2_elements_processed", "type", () -> Map.of(
      "blocks", blocksProcessed::get,
      "nodes", pass2Phaser::nodes,
      "ways", pass2Phaser::ways,
      "relations", relationsProcessed
    ));

    // Use a Distributor to keep all worker threads busy when processing the final blocks of relations by offloading
    // items to threads that are done reading blocks
    Distributor<OsmElement.Relation> relationDistributor = Distributor.createWithCapacity(1_000);

    var pipeline = WorkerPipeline.start("osm_pass2", stats)
      .fromGenerator("read", osmBlockSource::forEachBlock)
      .addBuffer("pbf_blocks", Math.max(10, processThreads / 2))
      .processAndWrite(processThreads, writer, (prev, next) -> {
        // avoid contention trying to get the thread-local counters by getting them once when thread starts
        Counter blocks = blocksProcessed.counterForThread();
        Counter rels = relationsProcessed.counterForThread();

        var featureCollectors = new FeatureCollector.Factory(config, stats);
        final NodeLocationProvider nodeLocations = newNodeLocationProvider();
        try (var renderer = createFeatureRenderer(writer, config, next)) {
          var phaser = pass2Phaser.forWorker();
          var relationHandler = relationDistributor.forThread(relation -> {
            var feature = processRelationPass2(relation, nodeLocations);
            if (feature != null) {
              render(featureCollectors, renderer, relation, feature);
            }
            rels.inc();
          });
          var nodesToPrefetch = new LongArrayList();
          for (var block : prev) {
            var elements = block.decodeElements();
            if (prefetchNodes) {
              elements = prefetchWayNodes(elements, nodeLocations, nodesToPrefetch);
            }
            for (var element : elements) {
              if (element instanceof OsmElement.Node node) {
                phaser.arrive(OsmPhaser.Phase.NODES);
                if (processUntaggedNodes || !node.tags().isEmpty()) {
                  SourceFeature feature = processNodePass2(node);
                  render(featureCollectors, renderer, element, feature);
                }
              } else if (element instanceof OsmElement.Way way) {
                phaser.arrive(OsmPhaser.Phase.WAYS);
                WaySourceFeature feature = processWayPass2(way, nodeLocations);
                for (var splitFeature : splitWayIfNecessary(way, feature, splitWayMultiplier)) {
                  render(featureCollectors, renderer, element, splitFeature);
                }
              } else if (element instanceof OsmElement.Relation relation) {
                phaser.arriveAndWaitForOthers(OsmPhaser.Phase.RELATIONS);
                relationHandler.accept(relation);
              }
            }
            blocks.inc();
          }

          phaser.close();

          // do work for other threads that are still processing blocks of relations
          relationHandler.close();
        }
      });

    var logger = ProgressLoggers.create()
      .addRatePercentCounter("nodes", pass1Phaser.nodes(), pass2Phaser::nodes, true)
      .addFileSizeAndRam(nodeLocationDb)
      .addRatePercentCounter("ways", pass1Phaser.ways(), pass2Phaser::ways, true)
      .addRatePercentCounter("rels", pass1Phaser.relations(), relationsProcessed, true)
      .addRateCounter("features", writer::numFeaturesWritten)
      .addFileSizeAndRam(writer)
      .addRatePercentCounter("blocks", PASS1_BLOCKS.get(), blocksProcessed, false)
      .newLine()
      .addProcessStats()
      .addInMemoryObject("relInfo", this)
      .addFileSizeAndRam("mpGeoms", multipolygonWayGeometries)
      .newLine()
      .addPipelineStats(pipeline);

    pipeline.awaitAndLog(logger, config.logInterval());

    LOGGER.debug("Processed " + FORMAT.integer(blocksProcessed.get()) + " blocks:");
    pass2Phaser.printSummary();

    timer.stop();

    try (
      var writerForThread = writer.writerForThread();
      var renderer = createFeatureRenderer(writer, config, writerForThread)
    ) {
      profile.finish(name, new FeatureCollector.Factory(config, stats), renderer);
    } catch (Exception e) {
      LOGGER.error("Error calling profile.finish", e);
    }
  }

  private long getSplitWayMultiplier(long maxWayId) {
    long splitWayMultiplier = 1;
    while (splitWayMultiplier < maxWayId) {
      splitWayMultiplier *= 10L;
    }
    return splitWayMultiplier;
  }

  List<WaySourceFeature> splitWayIfNecessary(OsmElement.Way way, WaySourceFeature feature, long multiplier) {
    IntArrayList splits;
    if (feature.canBeLine() && profile.splitOsmWayAtIntersections(way) &&
      !(splits = waySplitter.getSplitIndices(way.nodes())).isEmpty()) {
      List<WaySourceFeature> features = new ArrayList<>();
      features.add(feature.asFullWay());
      features.addAll(feature.asSplitLine(splits, multiplier));
      return features;
    } else {
      return List.of(feature);
    }
  }

  /** Estimates the resource requirements for a nodemap but parses the type/storage from strings. */
  public static ResourceUsage estimateNodeLocationUsage(String type, String storage, long osmFileSize, Path path) {
    return estimateNodeLocationUsage(LongLongMap.Type.from(type), Storage.from(storage), osmFileSize, path);
  }

  /** Estimates the resource requirements for a nodemap for a given OSM input file. */
  public static ResourceUsage estimateNodeLocationUsage(LongLongMap.Type type, Storage storage, long osmFileSize,
    Path path) {
    long nodes = estimateNumNodes(osmFileSize);
    long maxNodeId = estimateMaxNodeId(osmFileSize);

    ResourceUsage check = new ResourceUsage("nodemap");

    return switch (type) {
      case NOOP -> check;
      // ~4.1 bytes per node on the planet and 4.4 on Massachusetts, plus 1 MB for small extracts, whose sparser node
      // ids compress less (Monaco: 5.7), and a directory of ~30 bytes per few thousand nodes on the heap
      case COMPACT -> addNodeLocations(check.addMemory(nodes / 100, "compact node location directory"), path, storage,
        nodes * 9 / 2 + (1 << 20), "compact node location cache");
      case ARRAY -> {
        var arrayStorage = storage == Storage.DIRECT && !AnonymousMemory.isAvailable() ? Storage.RAM : storage;
        yield addNodeLocations(check, path, arrayStorage, estimateArrayBytes(arrayStorage, nodes, maxNodeId),
          "array node location cache (switch to compact to reduce size)");
      }
    };
  }

  private static long estimateArrayBytes(Storage storage, long nodes, long maxNodeId) {
    long fullSize = 8 * maxNodeId;
    if (storage == Storage.MMAP) {
      return fullSize;
    }
    // Sparse extracts touch about 2 KB of pages per node until the pages fill up
    return Math.min(fullSize, nodes * 2048);
  }

  private static ResourceUsage addNodeLocations(ResourceUsage check, Path path, Storage storage, long amount,
    String description) {
    // The node maps allocate direct storage as memory segments, which -XX:MaxDirectMemorySize doesn't limit.
    return storage == Storage.DIRECT ? check.addOffHeapMemory(amount, description) :
      check.add(path, storage, amount, description);
  }

  /**
   * Estimates the resource requirements for a multipolygon geometry multimap but parses the type/storage from strings.
   */
  public static ResourceUsage estimateMultipolygonGeometryUsage(String storage, long osmFileSize, Path path) {
    return estimateMultipolygonGeometryUsage(Storage.from(storage), osmFileSize, path);
  }

  /** Estimates the resource requirements for a multipolygon geometry multimap for a given OSM input file. */
  public static ResourceUsage estimateMultipolygonGeometryUsage(Storage storage, long osmFileSize, Path path) {
    // Planet extract (62G) requires about 9.5G for way geometries
    long estimatedSize = (long) (9.5 * osmFileSize / 62);

    return new ResourceUsage("way geometry multipolygon")
      .add(path, storage, estimatedSize, "multipolygon way geometries");
  }

  private static long estimateNumNodes(long osmFileSize) {
    // On 2/14/2022, planet.pbf was 66691979646 bytes with ~7.5b nodes, so scale from there
    return Math.round(7_500_000_000d * (osmFileSize / 66_691_979_646d));
  }

  private static long estimateMaxNodeId(long osmFileSize) {
    // On 2/14/2022, planet.pbf was 66691979646 bytes and max node ID was ~9.5b, so scale from there
    // but don't go less than 14b (it was ~14.3b on 10/29/2026) since extracts contain recent nodes too
    return Math.max(14_000_000_000L, Math.round(9_500_000_000d * osmFileSize / 66_691_979_646d));
  }

  private void render(FeatureCollector.Factory featureCollectors, FeatureRenderer renderer, OsmElement element,
    SourceFeature feature) {
    FeatureCollector features = featureCollectors.get(feature);
    try {
      profile.processFeature(feature, features);
      for (FeatureCollector.Feature renderable : features) {
        renderer.accept(renderable);
      }
    } catch (Exception e) {
      String type = element.getClass().getSimpleName();
      featureErrors.log("Error processing OSM " + type + " " + element.id(), e);
    }
  }

  private FeatureRenderer createFeatureRenderer(FeatureGroup writer, PlanetilerConfig config,
    Consumer<SortableFeature> next) {
    @SuppressWarnings("java:S2095") // closed by FeatureRenderer
    var encoder = writer.newRenderedFeatureEncoder();
    return new FeatureRenderer(
      config,
      rendered -> next.accept(encoder.apply(rendered)),
      stats,
      encoder
    );
  }

  SourceFeature processNodePass2(OsmElement.Node node) {
    // nodes are simple because they already contain their location
    return new NodeSourceFeature(node, getRelationMemberships(nodeToRelations.get(node.id())));
  }

  /**
   * Decodes {@code elements} and hints the node map about the nodes of every tagged way in them before the worker
   * processes them, so a map that doesn't fit in the page cache reads them in parallel in the background instead of one
   * page fault at a time.
   */
  private static List<OsmElement> prefetchWayNodes(Iterable<OsmElement> elements, NodeLocationProvider nodeLocations,
    LongArrayList nodesToPrefetch) {
    List<OsmElement> decoded = new ArrayList<>();
    nodesToPrefetch.clear();
    for (var element : elements) {
      decoded.add(element);
      if (element instanceof OsmElement.Way way && !way.tags().isEmpty()) {
        nodesToPrefetch.addAll(way.nodes());
      }
    }
    if (!nodesToPrefetch.isEmpty()) {
      nodeLocations.willNeed(nodesToPrefetch);
    }
    return decoded;
  }

  WaySourceFeature processWayPass2(OsmElement.Way way, NodeLocationProvider nodeLocations) {
    // ways contain an ordered list of node IDs, so we need to join that with node locations
    // from pass1 to reconstruct the geometry.
    LongArrayList nodes = way.nodes();
    if (waysInMultipolygon.contains(way.id())) {
      // if this is part of a multipolygon, store the node IDs for this way ID so that when
      // we get to the multipolygon we can go from way IDs -> node IDs -> node locations.
      synchronized (this) { // multiple threads may update this concurrently
        multipolygonWayGeometries.replaceValues(way.id(), nodes);
      }
    }
    boolean closed = nodes.size() > 1 && nodes.get(0) == nodes.get(nodes.size() - 1);
    // area tag used to differentiate between whether a closed way should be treated as a polygon or linestring
    String area = way.getString("area");
    List<RelationMember<OsmRelationInfo>> rels = getRelationMemberships(wayToRelations.get(way.id()));
    return new WaySourceFeature(way, closed, area, nodeLocations, rels);
  }

  SourceFeature processRelationPass2(OsmElement.Relation rel, NodeLocationProvider nodeLocations) {
    // Relation info gets used during way processing, except multipolygons which we have to process after we've
    // stored all the node IDs for each way.
    if (isMultipolygon(rel)) {
      List<RelationMember<OsmRelationInfo>> parentRelations =
        getRelationMemberships(relationToParentRelations.get(rel.id()));
      return new MultipolygonSourceFeature(rel, nodeLocations, parentRelations);
    } else {
      return null;
    }
  }

  private List<RelationMember<OsmRelationInfo>> getRelationMemberships(LongArrayList relationIds) {
    List<RelationMember<OsmRelationInfo>> rels = null;
    if (!relationIds.isEmpty()) {
      rels = new ArrayList<>(relationIds.size());
      for (int r = 0; r < relationIds.size(); r++) {
        long encoded = relationIds.get(r);
        // encoded ID uses the upper few bits of the long to encode the role
        RelationMembership parsed = decodeRelationMembership(encoded);
        addRelationMembers(rels, parsed, List.of());
        LongArrayList parentRelations = relationToParentRelations.get(parsed.relationId);
        if (parentRelations.isEmpty()) {
          continue;
        }
        var visited = new HashSet<Long>();
        visited.add(parsed.relationId);
        for (int p = 0; p < parentRelations.size(); p++) {
          rels.addAll(getRelationInfosForRelationId(parentRelations.get(p), visited, List.of(parsed.relationId())));
        }
      }
    }
    return rels;
  }

  private List<RelationMember<OsmRelationInfo>> getRelationInfosForRelationId(long relationIdAndRole,
    HashSet<Long> visited, List<Long> parentRelationPath) {
    var parsed = decodeRelationMembership(relationIdAndRole);
    if (!visited.add(parsed.relationId)) {
      return List.of();
    }
    LongArrayList parentRelations = relationToParentRelations.get(parsed.relationId);
    List<RelationMember<OsmRelationInfo>> rels = new ArrayList<>(parentRelations.size());
    addRelationMembers(rels, parsed, parentRelationPath);
    for (int p = 0; p < parentRelations.size(); p++) {
      rels.addAll(getRelationInfosForRelationId(parentRelations.get(p), visited,
        Stream.concat(parentRelationPath.stream(), Stream.of(parsed.relationId)).toList()));
    }
    return rels;
  }

  private void addRelationMembers(List<RelationMember<OsmRelationInfo>> rels, RelationMembership membership,
    List<Long> parentRelationPath) {
    var infos = relationInfo.get(membership.relationId);
    if (infos != null) {
      for (var info : infos) {
        rels.add(new RelationMember<>(membership.role, info, parentRelationPath));
      }
    }
  }

  @Override
  public long estimateMemoryUsageBytes() {
    long size = 0;
    size += waysInMultipolygon == null ? 0 : waysInMultipolygon.serializedSizeInBytes();
    // multipolygonWayGeometries is reported separately
    size += estimateSize(wayToRelations);
    size += estimateSize(nodeToRelations);
    size += estimateSize(relationToParentRelations);
    size += estimateSize(relationInfo);
    size += estimateSize(roleIdsReverse);
    size += estimateSize(roleIds);
    size += roleSizes.get();
    size += relationInfoSizes.get();
    size += waySplitter.estimateMemoryUsageBytes();
    return size;
  }

  @Override
  public void close() throws IOException {
    if (multipolygonWayGeometries != null) {
      multipolygonWayGeometries.close();
      multipolygonWayGeometries = null;
    }
    wayToRelations = null;
    nodeToRelations = null;
    relationToParentRelations = null;
    waysInMultipolygon = null;
    relationInfo = null;
    nodeLocationDb.close();
    roleIds.release();
    roleIdsReverse.release();
    osmBlockSource.close();
  }

  NodeLocationProvider newNodeLocationProvider() {
    return new NodeDbLocationProvider();
  }

  public interface NodeLocationProvider {

    default CoordinateSequence getWayGeometry(LongArrayList nodeIds) {
      CoordinateList coordList = new CoordinateList();
      for (var cursor : nodeIds) {
        coordList.add(getCoordinate(cursor.value));
      }
      return new CoordinateArraySequence(coordList.toCoordinateArray());
    }

    Coordinate getCoordinate(long id);

    /** Hints that the locations of {@code nodeIds} will be needed soon. May reorder {@code nodeIds}. */
    default void willNeed(LongArrayList nodeIds) {}
  }

  /**
   * Member of a relation extracted from OSM input data.
   *
   * @param <T>                type of the user-defined class storing information about the relation
   * @param role               "role" of the relation member
   * @param relation           user-provided data about the relation from pass1
   * @param parentRelationPath the sequence of relation IDs that were traversed to get to this relation (if it is a
   *                           super-relation). An empty list means this is a direct parent.
   */
  public record RelationMember<T extends OsmRelationInfo>(String role, T relation, List<Long> parentRelationPath) {

    public RelationMember(String role, T relation) {
      this(role, relation, List.of());
    }

    /** Returns {@code true} if this is from a super-relation that contains a relation this element belongs to. */
    public boolean isSuperRelation() {
      return !parentRelationPath.isEmpty();
    }
  }

  /** Raw relation membership data that gets encoded/decoded into a long. */
  private record RelationMembership(String role, long relationId) {}

  /** Returns the role and relation ID packed into a long. */
  private RelationMembership decodeRelationMembership(long encoded) {
    int role = (int) ((encoded >>> ROLE_SHIFT) & ROLE_MASK);
    return new RelationMembership(roleIdsReverse.get(role), encoded & NOT_ROLE_MASK);
  }

  /** Packs a string role and relation into a compact long for storage. */
  private long encodeRelationMembership(String role, long relationId) {
    int roleId = roleIds.getOrDefault(role, -1);
    if (roleId == -1) {
      roleSizes.addAndGet(estimateSize(role));
      roleId = roleIds.size() + 1;
      roleIds.put(role, roleId);
      roleIdsReverse.put(roleId, role);
      if (roleId > MAX_ROLES) {
        throw new IllegalStateException("Too many roles to encode: " + role);
      }
    }
    return relationId | ((long) roleId << ROLE_SHIFT);
  }

  /**
   * A source feature generated from OSM elements. Inferring the geometry can be expensive, so each subclass is
   * constructed with the inputs necessary to create the geometry, but the geometry is constructed lazily on read.
   */
  private abstract class OsmFeature<T extends OsmElement> extends SourceFeature implements OsmSourceFeature<T> {

    private final T originalElement;
    private final boolean polygon;
    private final boolean line;
    private final boolean point;
    private Geometry latLonGeom;
    private Geometry worldGeom;


    public OsmFeature(T elem, boolean point, boolean line, boolean polygon,
      List<RelationMember<OsmRelationInfo>> relationInfo) {
      super(elem.tags(), name, null, relationInfo, elem.id());
      this.originalElement = elem;
      this.point = point;
      this.line = line;
      this.polygon = polygon;
    }

    @Override
    public long vectorTileFeatureId(int multiplier, boolean renumber) {
      return OsmElement.vectorTileFeatureId(multiplier, id(), originalElement.type());
    }

    @Override
    public Geometry latLonGeometry() throws GeometryException {
      return latLonGeom != null ? latLonGeom : (latLonGeom = GeoUtils.worldToLatLonCoords(worldGeometry()));
    }

    @Override
    public Geometry worldGeometry() throws GeometryException {
      return worldGeom != null ? worldGeom : (worldGeom = computeWorldGeometry());
    }

    protected abstract Geometry computeWorldGeometry() throws GeometryException;

    @Override
    public boolean isPoint() {
      return point;
    }

    @Override
    public boolean canBeLine() {
      return line;
    }

    @Override
    public boolean canBePolygon() {
      return polygon;
    }

    @Override
    public T originalElement() {
      return originalElement;
    }
  }

  /** A {@link Point} created from an OSM node. */
  private class NodeSourceFeature extends OsmFeature<OsmElement.Node> {

    private final long encodedLocation;

    NodeSourceFeature(OsmElement.Node node, List<RelationMember<OsmRelationInfo>> relationInfo) {
      super(node, true, false, false, relationInfo);
      this.encodedLocation = node.encodedLocation();
    }

    @Override
    protected Geometry computeWorldGeometry() {
      return GeoUtils.point(
        GeoUtils.decodeWorldX(encodedLocation),
        GeoUtils.decodeWorldY(encodedLocation)
      );
    }

    @Override
    public boolean isPoint() {
      return true;
    }

    @Override
    public String toString() {
      return "OsmNode[" + id() + ']';
    }
  }

  /** Returns {@code true} if a way can be interpreted as a line. */
  public static boolean canBeLine(boolean closed, String area, int points) {
    return (!closed || !"yes".equals(area)) && points >= 2;
  }

  /** Returns {@code true} if a way can be interpreted as a polygon. */
  public static boolean canBePolygon(boolean closed, String area, int points) {
    return (closed && !"no".equals(area)) && points >= 4;
  }

  /**
   * A {@link LineString} or {@link Polygon} created from an OSM way.
   * <p>
   * Unclosed rings are always interpreted as linestrings. Closed rings can be interpreted as either a polygon or a
   * linestring unless {@code area=yes} tag prevents them from being a linestring or {@code area=no} tag prevents them
   * from being a polygon.
   */
  class WaySourceFeature extends OsmFeature<OsmElement.Way> {

    private final NodeLocationProvider nodeLocations;
    private final LongArrayList nodeIds;

    private WaySourceFeature(OsmElement.Way way, boolean canBeLine, boolean canBePolygon,
      NodeLocationProvider nodeLocations, List<RelationMember<OsmRelationInfo>> relationInfo) {
      super(way, false, canBeLine, canBePolygon, relationInfo);
      this.nodeIds = way.nodes();
      this.nodeLocations = nodeLocations;
    }

    public WaySourceFeature(OsmElement.Way way, boolean closed, String area, NodeLocationProvider nodeLocations,
      List<RelationMember<OsmRelationInfo>> relationInfo) {
      this(
        way,
        OsmReader.canBeLine(closed, area, way.nodes().size()),
        OsmReader.canBePolygon(closed, area, way.nodes().size()),
        nodeLocations,
        relationInfo
      );
    }

    @Override
    protected Geometry computeLine() throws GeometryException {
      try {
        CoordinateSequence coords = nodeLocations.getWayGeometry(nodeIds);
        return GeoUtils.JTS_FACTORY.createLineString(coords);
      } catch (IllegalArgumentException e) {
        throw new GeometryException("osm_invalid_line", "Error building line for way " + id() + ": " + e);
      }
    }

    @Override
    protected Geometry computePolygon() throws GeometryException {
      try {
        CoordinateSequence coords = nodeLocations.getWayGeometry(nodeIds);
        return GeoUtils.JTS_FACTORY.createPolygon(coords);
      } catch (IllegalArgumentException e) {
        throw new GeometryException("osm_invalid_polygon", "Error building polygon for way " + id() + ": " + e);
      }
    }

    @Override
    protected Geometry computeWorldGeometry() throws GeometryException {
      return super.canBePolygon() ? polygon() : line();
    }

    @Override
    public String toString() {
      return "OsmWay[" + id() + ']';
    }

    public List<WaySourceFeature> asSplitLine(IntArrayList splits, long idMulitplier) {
      List<WaySourceFeature> result = new ArrayList<>(splits.size() + 1);
      OsmElement.Way way = originalElement();
      int start = 0;
      int segmentIndex = 0;
      for (var split : splits) {
        int end = split.value;
        result
          .add(new SplitWaySourceFeature(way.split(start, end + 1), super.canBeLine(), false, nodeLocations,
            relationInfos, id() + (segmentIndex++) * idMulitplier));
        start = end;
      }
      result
        .add(new SplitWaySourceFeature(way.split(start, way.nodes().size()), super.canBeLine(), false, nodeLocations,
          relationInfos, id() + segmentIndex * idMulitplier));
      return result;
    }

    public WaySourceFeature asFullWay() {
      return new FullWaySourceFeature(originalElement(), super.canBeLine(), super.canBePolygon(), nodeLocations,
        relationInfos);
    }
  }

  class FullWaySourceFeature extends WaySourceFeature implements FullWay {

    private FullWaySourceFeature(OsmElement.Way way, boolean canBeLine, boolean canBePolygon,
      NodeLocationProvider nodeLocations, List<RelationMember<OsmRelationInfo>> relationInfo) {
      super(way, canBeLine, canBePolygon, nodeLocations, relationInfo);
    }
  }

  class SplitWaySourceFeature extends WaySourceFeature implements SplitWay {

    private final long uniqueId;

    private SplitWaySourceFeature(OsmElement.Way way, boolean canBeLine, boolean canBePolygon,
      NodeLocationProvider nodeLocations, List<RelationMember<OsmRelationInfo>> relationInfo, long uniqueId) {
      super(way, canBeLine, canBePolygon, nodeLocations, relationInfo);
      this.uniqueId = uniqueId;
    }

    @Override
    public long vectorTileFeatureId(int multiplier, boolean renumber) {
      return OsmElement.vectorTileFeatureId(multiplier, renumber ? uniqueId() : id(), originalElement().type());
    }


    @Override
    public long uniqueId() {
      return uniqueId;
    }
  }

  /**
   * A {@link MultiPolygon} created from an OSM relation where {@code type=multipolygon}.
   * <p>
   * Delegates complex reconstruction work to {@link OsmMultipolygon}.
   */
  private class MultipolygonSourceFeature extends OsmFeature<OsmElement.Relation> {

    private final OsmElement.Relation relation;
    private final NodeLocationProvider nodeLocations;

    public MultipolygonSourceFeature(OsmElement.Relation relation, NodeLocationProvider nodeLocations,
      List<RelationMember<OsmRelationInfo>> parentRelations) {
      super(relation, false, false, true, parentRelations);
      this.relation = relation;
      this.nodeLocations = nodeLocations;
    }

    @Override
    protected Geometry computeWorldGeometry() throws GeometryException {
      List<LongArrayList> rings = new ArrayList<>(relation.members().size());
      Set<Long> added = new HashSet<>();
      for (OsmElement.Relation.Member member : relation.members()) {
        String role = member.role();
        LongArrayList poly = multipolygonWayGeometries.get(member.ref());
        if (member.type() == OsmElement.Type.WAY) {
          if (!added.add(member.ref())) {
            // ignore duplicate relation members
            stats.dataError("osm_" + relation.getTag("type") + "_duplicate_member");
          } else if (poly != null && !poly.isEmpty()) {
            rings.add(poly);
          } else {
            // boundary and land_area relations might not be complete for extracts, but multipolygons should be
            stats.dataError("osm_" + relation.getTag("type") + "_missing_way");
            LOGGER.trace(
              "Missing {} OsmWay[{}] for {} {}", role, member.ref(), relation.getTag("type"), this);
          }
        }
      }
      return OsmMultipolygon.build(rings, nodeLocations, id());
    }

    @Override
    public String toString() {
      return "OsmRelation[" + id() + ']';
    }
  }

  /**
   * A thin layer on top of {@link LongLongMap} that decodes node locations stored as {@code long} values.
   * <p>
   * Safe to use from any thread: the thread that created it reads through a {@link LongLongMap.Reader} that caches
   * recently decoded values, and other threads read from the map directly.
   */
  private class NodeDbLocationProvider implements NodeLocationProvider {
    private final Thread owner = Thread.currentThread();
    private final LongLongMap.Reader ownerReader = nodeLocationDb.newReader();

    private LongLongMap.Reader reader() {
      return Thread.currentThread() == owner ? ownerReader : nodeLocationDb::get;
    }

    @Override
    public Coordinate getCoordinate(long id) {
      long encoded = reader().get(id);
      if (encoded == LongLongMap.MISSING_VALUE) {
        throw new IllegalArgumentException("Missing location for node: " + id);
      }
      return new CoordinateXY(GeoUtils.decodeWorldX(encoded), GeoUtils.decodeWorldY(encoded));
    }

    @Override
    public void willNeed(LongArrayList nodeIds) {
      reader().willNeed(nodeIds);
    }

    @Override
    public CoordinateSequence getWayGeometry(LongArrayList nodeIds) {
      var nodes = reader();
      int num = nodeIds.size();
      CoordinateSequence seq = new PackedCoordinateSequence.Double(nodeIds.size(), 2, 0);

      for (int i = 0; i < num; i++) {
        long encoded = nodes.get(nodeIds.get(i));
        if (encoded == LongLongMap.MISSING_VALUE) {
          throw new IllegalArgumentException("Missing location for node: " + nodeIds.get(i));
        }
        seq.setOrdinate(i, 0, GeoUtils.decodeWorldX(encoded));
        seq.setOrdinate(i, 1, GeoUtils.decodeWorldY(encoded));
      }
      return seq;
    }
  }
}
