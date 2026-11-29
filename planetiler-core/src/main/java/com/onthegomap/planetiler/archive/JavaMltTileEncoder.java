package com.onthegomap.planetiler.archive;

import com.onthegomap.planetiler.VectorTile;
import com.onthegomap.planetiler.util.TileSizeStats;
import com.onthegomap.planetiler.config.PlanetilerConfig;
import com.onthegomap.planetiler.geo.GeometryException;
import com.onthegomap.planetiler.stats.Stats;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.maplibre.mlt.converter.ConversionConfig;
import org.maplibre.mlt.converter.FeatureTableOptimizations;
import org.maplibre.mlt.converter.MltConverter;
import org.maplibre.mlt.converter.ColumnMapping;
import org.maplibre.mlt.converter.ColumnMappingConfig;
import org.maplibre.mlt.data.MapboxVectorTile;
import org.maplibre.mlt.data.Feature;
import org.maplibre.mlt.data.Layer;
import org.maplibre.mlt.data.MVTFeature;

/**
 * Encodes tiles to MLT with the pure-Java encoder of {@code org.maplibre:mlt}, which works on every platform. Mixed
 * value types of one key become text.
 */
final class JavaMltTileEncoder implements TileEncoder {

  private static final Pattern MATCH_ALL = Pattern.compile(".*");
  private static final ColumnMappingConfig EMPTY_COLUMN_MAPPING = new ColumnMappingConfig();
  // testing showed a shared dictionary only pays off with >~50 repeated strings
  private static final int MIN_REPEATED_STRINGS = 50;

  private final PlanetilerConfig config;
  private final Stats stats;

  /** Creates an encoder with the {@code mlt_*} settings in {@code config} that logs conversion errors to stats. */
  JavaMltTileEncoder(PlanetilerConfig config, Stats stats) {
    this.config = config;
    this.stats = stats;
  }

  @Override
  public Encoded encode(VectorTile tile, boolean includeIds) {
    MapboxVectorTile mltInput = toMltInput(tile);
    StringColumns stringColumns = config.mltSharedDictionaries() ? StringColumns.find(mltInput) : StringColumns.NONE;
    ColumnMappingConfig columnMappings = stringColumns.all().isEmpty() ? EMPTY_COLUMN_MAPPING :
      ColumnMappingConfig.of(MATCH_ALL, List.of(new ColumnMapping(stringColumns.all(), true)));
    var conversionConfig = ConversionConfig.builder()
      .includeIds(includeIds)
      .useFastPFOR(config.mltFastPfor())
      .useFSST(config.mltFsst())
      .typeMismatchPolicy(ConversionConfig.TypeMismatchPolicy.COERCE)
      .optimizations(mltInput.getLayerStream().collect(Collectors.toMap(
        Layer::name,
        layer -> {
          Set<String> layerStringColumns = stringColumns.byLayer().get(layer.name());
          return new FeatureTableOptimizations(config.mltReorderFeature(), !includeIds,
            layerStringColumns == null || layerStringColumns.isEmpty() ? null :
              List.of(new ColumnMapping(layerStringColumns, true)));
        }
      )))
      .preTessellatePolygons(config.mltTessellatePolygons())
      .outlineFeatureTableNames(config.mltPolygonOutline() ? List.of("ALL") : List.of())
      .useMortonEncoding(true)
      .build();
    var tilesetMetadata = MltConverter.createTilesetMetadata(mltInput, conversionConfig, columnMappings, includeIds);
    try {
      var mlt = MltConverter.encode(mltInput, tilesetMetadata, conversionConfig, null);
      return new Encoded(mlt, TileSizeStats.computeMltTileStats(tile, mltInput, mlt));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Returns the input for the Java MLT encoder, leaving out (and logging) features whose geometry cannot be decoded. */
  private MapboxVectorTile toMltInput(VectorTile tile) {
    var builder = new MltInputBuilder();
    tile.visitFeatures(builder);
    return builder.build();
  }

  /** Collects the layers and features passed to it into the input of the Java MLT encoder. */
  private final class MltInputBuilder implements VectorTile.FeatureVisitor {

    private final Map<String, List<Feature>> layers = new LinkedHashMap<>();
    private List<Feature> features;
    private List<String> keys;
    private List<Object> values;

    @Override
    public void visitLayer(String name, List<String> keys, List<Object> values) {
      this.keys = keys;
      this.values = values;
      features = new ArrayList<>();
      layers.put(name, features);
    }

    @Override
    public void visitFeature(long id, VectorTile.VectorGeometry geometry, int[] tags) {
      Map<String, Object> properties = new LinkedHashMap<>();
      for (int i = 0; i < tags.length; i += 2) {
        properties.put(keys.get(tags[i]), values.get(tags[i + 1]));
      }
      try {
        features.add(MVTFeature.builder()
          .index(features.size())
          .id(id)
          .geometry(geometry.decodeToExtent())
          .properties(properties)
          .build());
      } catch (GeometryException e) {
        e.log(stats, "mlt_feature", "Error converting to MLT " + properties);
      }
    }

    MapboxVectorTile build() {
      return new MapboxVectorTile(layers.entrySet().stream()
        .map(entry -> new Layer(entry.getKey(), entry.getValue(), VectorTile.EXTENT))
        .toList());
    }
  }

  /** String-only columns to share dictionaries between, in the whole tile and by layer. */
  private record StringColumns(Set<String> all, Map<String, Set<String>> byLayer) {

    static final StringColumns NONE = new StringColumns(Set.of(), Map.of());

    /** Returns the columns of {@code mltInput} that only hold strings, or none if too few strings repeat. */
    static StringColumns find(MapboxVectorTile mltInput) {
      Set<String> all = new HashSet<>();
      Map<String, Set<String>> byLayer = new HashMap<>();
      Map<String, Integer> valueCounts = new HashMap<>();
      Set<String> notStringColumns = new HashSet<>();
      int numRepeats = 0;
      for (var layer : mltInput.getLayers()) {
        for (var feature : layer.features()) {
          for (var property : feature.getProperties()) {
            if (property.getValue(feature.getIndex()) instanceof String value) {
              if (numRepeats < MIN_REPEATED_STRINGS) {
                int count = valueCounts.merge(value, 1, Integer::sum);
                if (count > 1) {
                  numRepeats += count == 2 ? 2 : 1;
                }
              }
              all.add(property.getName());
              byLayer.computeIfAbsent(layer.name(), name -> new HashSet<>()).add(property.getName());
            } else {
              notStringColumns.add(property.getName());
            }
          }
        }
      }
      if (numRepeats < MIN_REPEATED_STRINGS) {
        return NONE;
      }
      all.removeAll(notStringColumns);
      byLayer.values().forEach(columns -> columns.removeAll(notStringColumns));
      return new StringColumns(all, byLayer);
    }
  }
}
