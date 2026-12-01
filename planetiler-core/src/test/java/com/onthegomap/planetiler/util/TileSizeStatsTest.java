package com.onthegomap.planetiler.util;

import static com.onthegomap.planetiler.TestUtils.newPoint;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.onthegomap.planetiler.VectorTile;
import com.onthegomap.planetiler.geo.GeometryException;
import com.onthegomap.planetiler.geo.TileCoord;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.maplibre.mlt.converter.ConversionConfig;
import org.maplibre.mlt.converter.FeatureTableOptimizations;
import org.maplibre.mlt.converter.MltConverter;
import org.maplibre.mlt.converter.ColumnMapping;
import org.maplibre.mlt.converter.ColumnMappingConfig;
import org.maplibre.mlt.data.MapboxVectorTile;
import org.maplibre.mlt.data.Feature;
import org.maplibre.mlt.data.Layer;
import org.maplibre.mlt.data.MVTFeature;
import org.maplibre.mlt.decoder.MltDecoder;

class TileSizeStatsTest {
  @Test
  void computeStatsEmpty() {
    var stats = TileSizeStats.computeTileStats(new VectorTile().toProto());
    assertEquals(0, stats.size());
  }

  @Test
  void computeStatsOneFeature() throws IOException {
    var stats = TileSizeStats.computeTileStats(new VectorTile()
      .addLayerFeatures("layer", List.of(new VectorTile.Feature(
        "layer",
        1,
        VectorTile.encodeGeometry(newPoint(0, 0)),
        Map.of("key1", "value1", "key2", 2)
      )))
      .toProto());
    assertEquals(1, stats.size());
    var entry1 = stats.get(0);
    assertEquals("layer", entry1.layer());
    assertEquals(1, entry1.layerFeatures());
    assertEquals(55, entry1.layerBytes());

    assertEquals(18, entry1.layerAttrBytes());
    assertEquals(2, entry1.layerAttrKeys());
    assertEquals(2, entry1.layerAttrValues());

    var formatted = TileSizeStats.newThreadLocalSerializer().formatOutputRows(TileCoord.ofXYZ(1, 2, 3), 999, stats);
    assertEquals(
      """
        z	x	y	hilbert	archived_tile_bytes	layer	layer_bytes	layer_features	layer_geometries	layer_attr_bytes	layer_attr_keys	layer_attr_values
        3	1	2	34	999	layer	55	1	1	18	2	2
        """
        .trim(),
      (TileSizeStats.headerRow() + String.join("", formatted)).trim());
  }

  @Test
  void computeStats2Features() throws IOException {
    var stats = TileSizeStats.computeTileStats(new VectorTile()
      .addLayerFeatures("b", List.of(
        new VectorTile.Feature(
          "b",
          1,
          VectorTile.encodeGeometry(newPoint(0, 0)),
          Map.of()
        )
      ))
      .addLayerFeatures("a", List.of(
        new VectorTile.Feature(
          "a",
          1,
          VectorTile.encodeGeometry(newPoint(0, 0)),
          Map.of("key1", "value1", "key2", 2)
        ),
        new VectorTile.Feature(
          "a",
          2,
          VectorTile.encodeGeometry(newPoint(1, 1)),
          Map.of("key1", 2, "key2", 3)
        )
      ))
      .toProto());
    assertEquals(2, stats.size());
    var entry1 = stats.get(0);
    assertEquals("a", entry1.layer());
    assertEquals(2, entry1.layerFeatures());
    assertEquals(72, entry1.layerBytes());

    assertEquals(20, entry1.layerAttrBytes());
    assertEquals(2, entry1.layerAttrKeys());
    assertEquals(3, entry1.layerAttrValues());
    var entry2 = stats.get(1);
    assertEquals("b", entry2.layer());
    assertEquals(1, entry2.layerFeatures());

    var formatted = TileSizeStats.newThreadLocalSerializer().formatOutputRows(TileCoord.ofXYZ(1, 2, 3), 999, stats);
    assertEquals(
      """
        z	x	y	hilbert	archived_tile_bytes	layer	layer_bytes	layer_features	layer_geometries	layer_attr_bytes	layer_attr_keys	layer_attr_values
        3	1	2	34	999	a	72	2	2	20	2	3
        3	1	2	34	999	b	19	1	1	0	0	0
        """
        .trim(),
      (TileSizeStats.headerRow() + String.join("", formatted)).trim());
  }

  @Test
  void computeStats2FeaturesMlt() throws IOException, GeometryException {
    List<VectorTile.Feature> features = List.of(
      new VectorTile.Feature(
        "b",
        1,
        VectorTile.encodeGeometry(newPoint(0, 0)),
        Map.of()
      ),
      new VectorTile.Feature(
        "a",
        1,
        VectorTile.encodeGeometry(newPoint(0, 0)),
        Map.of("key1", "value1", "key2", 2)
      ),
      new VectorTile.Feature(
        "a",
        2,
        VectorTile.encodeGeometry(newPoint(1, 1)),
        Map.of("key1", "value1", "key2", 3)
      )
    );
    VectorTile vectorTile = tileOf(features);
    MapboxVectorTile mltInput = mltInput(features);
    ColumnMappingConfig columnMappings = new ColumnMappingConfig();
    var tilesetMetadata = MltConverter.createTilesetMetadata(mltInput, columnMappings, true);
    Map<String, FeatureTableOptimizations> optimizations = Map.of();
    var conversionConfig = ConversionConfig.builder().includeIds(true).useFSST(false).useFastPFOR(false)
      .optimizations(optimizations).build();
    var mlt = MltConverter.encode(mltInput, tilesetMetadata, conversionConfig, null);
    var stats = TileSizeStats.computeMltTileStats(vectorTile, mltInput, mlt);
    assertEquals(2, stats.size());
    var entry1 = stats.getFirst();
    assertEquals("a", entry1.layer());
    assertEquals(2, entry1.layerFeatures());
    assertEquals(73, entry1.layerBytes());

    assertEquals(30, entry1.layerAttrBytes());
    assertEquals(2, entry1.layerAttrKeys());
    assertEquals(3, entry1.layerAttrValues());
    var entry2 = stats.get(1);
    assertEquals("b", entry2.layer());
    assertEquals(1, entry2.layerFeatures());

    var formatted = TileSizeStats.newThreadLocalSerializer().formatOutputRows(TileCoord.ofXYZ(1, 2, 3), 999, stats);
    assertEquals(
      """
        z	x	y	hilbert	archived_tile_bytes	layer	layer_bytes	layer_features	layer_geometries	layer_attr_bytes	layer_attr_keys	layer_attr_values
        3	1	2	34	999	a	73	2	2	30	2	3
        3	1	2	34	999	b	25	1	1	0	0	0
        """
        .trim(),
      (TileSizeStats.headerRow() + String.join("", formatted)).trim());
  }

  @Test
  void issue1470_computeMltFastPforStats() throws IOException {
    try (var is = Objects.requireNonNull(getClass().getResourceAsStream("/fastpfor.mlt"))) {
      var bytes = is.readAllBytes();
      var mlt = MltDecoder.decodeMlTile(bytes);
      var mvt = new MapboxVectorTile(mlt.getLayerStream().toList());
      TileSizeStats.computeMltTileStats(null, mvt, bytes);
    }
  }

  @Test
  void computeStats2FeaturesNested() throws IOException, GeometryException {
    List<VectorTile.Feature> features = List.of(
      new VectorTile.Feature(
        "a",
        1,
        VectorTile.encodeGeometry(newPoint(0, 0)),
        Map.of("key:1", "value1", "key:2", "value2")
      ),
      new VectorTile.Feature(
        "a",
        2,
        VectorTile.encodeGeometry(newPoint(1, 1)),
        Map.of("key:1", "value2", "key:2", "value1")
      )
    );
    VectorTile vectorTile = tileOf(features);
    MapboxVectorTile mltInput = mltInput(features);
    ColumnMappingConfig columnMappings =
      ColumnMappingConfig.of(Pattern.compile(".*"), List.of(new ColumnMapping("key", ":", true)));
    var tilesetMetadata = MltConverter.createTilesetMetadata(mltInput, columnMappings, true);
    var conversionConfig = ConversionConfig.builder().includeIds(true).useFSST(true).useFastPFOR(false)
      .optimizations(
        Map.of("a",
          new FeatureTableOptimizations(false, false,
            List.of(new ColumnMapping("key", ":", true)))))
      .build();
    var mlt = MltConverter.encode(mltInput, tilesetMetadata, conversionConfig, null);
    var stats = TileSizeStats.computeMltTileStats(vectorTile, mltInput, mlt);
    assertEquals(1, stats.size());
    var entry1 = stats.getFirst();
    assertEquals("a", entry1.layer());
    assertEquals(2, entry1.layerFeatures());
    assertEquals(95, entry1.layerBytes());

    assertEquals(51, entry1.layerAttrBytes());
    assertEquals(2, entry1.layerAttrKeys());
    assertEquals(2, entry1.layerAttrValues());

    var formatted = TileSizeStats.newThreadLocalSerializer().formatOutputRows(TileCoord.ofXYZ(1, 2, 3), 999, stats);
    assertEquals(
      """
        z	x	y	hilbert	archived_tile_bytes	layer	layer_bytes	layer_features	layer_geometries	layer_attr_bytes	layer_attr_keys	layer_attr_values
        3	1	2	34	999	a	95	2	2	51	2	2
        """
        .trim(),
      (TileSizeStats.headerRow() + String.join("", formatted)).trim());
  }

  private static VectorTile tileOf(List<VectorTile.Feature> features) {
    var tile = new VectorTile();
    features.stream().collect(Collectors.groupingBy(VectorTile.Feature::layer)).forEach(tile::addLayerFeatures);
    return tile;
  }

  /** Sorts layers by name, like {@link VectorTile}. */
  private static MapboxVectorTile mltInput(List<VectorTile.Feature> features) throws GeometryException {
    Map<String, List<Feature>> layers = new TreeMap<>();
    for (var feature : features) {
      layers.computeIfAbsent(feature.layer(), layer -> new ArrayList<>())
        .add(MVTFeature.builder()
          .index(layers.get(feature.layer()).size())
          .id(feature.id())
          .geometry(feature.geometry().decodeToExtent())
          .properties(feature.tags())
          .build());
    }
    return new MapboxVectorTile(layers.entrySet().stream()
      .map(layer -> new Layer(layer.getKey(), layer.getValue(), VectorTile.EXTENT))
      .toList());
  }
}
