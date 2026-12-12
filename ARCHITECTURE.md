# Planetiler Architecture

![Architecture Diagram](diagrams/architecture.png)

Planetiler builds a map in 3 phases:

1. [Process Input Files](#1-process-input-files) according to the [Profile](#profiles) and write vector tile features to
   intermediate files on disk
2. [Sort Features](#2-sort-features) by tile ID, in batches as each worker writes them
3. [Emit Vector Tiles](#3-emit-vector-tiles) by merging the sorted features to group by tile ID, encoding, and writing
   to the output tile archive

User-defined [profiles](#profiles) customize the behavior of each part of this pipeline.

## 1) Process Input Files

First, Planetiler
reads [SourceFeatures](planetiler-core/src/main/java/com/onthegomap/planetiler/reader/SourceFeature.java)
from each input source:

- For "simple
  sources" [NaturalEarthReader](planetiler-core/src/main/java/com/onthegomap/planetiler/reader/NaturalEarthReader.java),
  [ShapefileReader](planetiler-core/src/main/java/com/onthegomap/planetiler/reader/shapefile/ShapefileReader.java),
  [GeoPackageReader](planetiler-core/src/main/java/com/onthegomap/planetiler/reader/GeoPackageReader.java),
  [GeoJsonReader](planetiler-core/src/main/java/com/onthegomap/planetiler/reader/geojson/GeoJsonReader.java)
  or [ParquetReader](planetiler-core/src/main/java/com/onthegomap/planetiler/reader/parquet/ParquetReader.java) can get
  the latitude/longitude geometry directly from each feature
- For OpenStreetMap `.osm.pbf` files,
  [OsmReader](planetiler-core/src/main/java/com/onthegomap/planetiler/reader/osm/OsmReader.java)
  needs to make 2 passes through the input file to construct feature geometries:
  - pass 1:
    - nodes: store node latitude/longitude locations in-memory or on disk
      using [LongLongMap](planetiler-core/src/main/java/com/onthegomap/planetiler/collection/LongLongMap.java)
    - ways: nothing
    - relations: call `preprocessOsmRelation` on the [profile](#profiles) and store information returned for each
      relation of
      interest, along with relation member IDs in-memory using
      a [LongLongMultimap](planetiler-core/src/main/java/com/onthegomap/planetiler/collection/LongLongMultimap.java).
  - pass 2:
    - nodes: emit a point source feature
    - ways:
      - lookup the latitude/longitude for each node ID to get the way geometry and relations that the way is contained
        in
      - emit a source feature with the reconstructed geometry which can either be a line or polygon, depending on
        the `area` tag and whether the way is closed
      - if this way is part of a multipolygon, also save the way geometry in-memory for later in
        a [LongLongMultimap](planetiler-core/src/main/java/com/onthegomap/planetiler/collection/LongLongMultimap.java)
    - relations: for any multipolygon relation, fetch the member geometries and attempt to reconstruct the multipolygon
      geometry
      using [OsmMultipolygon](planetiler-core/src/main/java/com/onthegomap/planetiler/reader/osm/OsmMultipolygon.java),
      then emit a polygon source feature with the reconstructed geometry if successful

Then, for each [SourceFeature](planetiler-core/src/main/java/com/onthegomap/planetiler/reader/SourceFeature.java),
generate vector tile features according to the [profile](#profiles) in a worker thread (default 1 per core):

- Call `processFeature` method on the [profile](#profiles) for each source feature
- For every vector tile feature added to
  the [FeatureCollector](planetiler-core/src/main/java/com/onthegomap/planetiler/FeatureCollector.java):
  - Call [FeatureRenderer#accept](planetiler-core/src/main/java/com/onthegomap/planetiler/render/FeatureRenderer.java)
    which for each zoom level the feature appears in:
    - Scale the geometry to that zoom level
    - Simplify it in screen pixel coordinates
    - Use [TiledGeometry](planetiler-core/src/main/java/com/onthegomap/planetiler/render/TiledGeometry.java)
      to slice the geometry into subcomponents that appear in every tile it touches using the stripe clipping algorithm
      derived from [geojson-vt](https://github.com/mapbox/geojson-vt):
      - `sliceX` splits the geometry into vertical slices for each "column" representing the X coordinate of a vector
        tile
      - `sliceY` splits each "column" into "rows" representing the Y coordinate of a vector tile
        - Uses an [IntRangeSet](planetiler-core/src/main/java/com/onthegomap/planetiler/collection/IntRangeSet.java) to
          optimize processing for large filled areas (like oceans)
      - If any features wrapped past -180 or 180 degrees longitude, repeat with a 360 or -360 degree offset
    - Reassemble each vector tile geometry and round to tile precision (4096x4096)
      - For
        polygons, [GeoUtils#snapAndFixPolygon](planetiler-core/src/main/java/com/onthegomap/planetiler/geo/GeoUtils.java)
        uses [JTS](https://github.com/locationtech/jts) utilities to fix any topology errors (i.e. self-intersections)
        introduced by rounding. This is very expensive, but necessary since clients
        like [MapLibre GL JS](https://github.com/maplibre/maplibre-gl-js) produce rendering artifacts for invalid
        polygons.
    - Encode the feature into compact binary format
      using [FeatureGroup#newRenderedFeatureEncoder](planetiler-core/src/main/java/com/onthegomap/planetiler/collection/FeatureGroup.java)
      consisting of a sortable 64-bit `long` key (zoom, x, y, layer, sort order) and a binary value encoded
      using [MessagePack](https://msgpack.org/) (feature group/limit, feature ID, geometry type, tags, geometry)
    - Hand the encoded feature to that worker's writer
      from [SortedRuns](planetiler-core/src/main/java/com/onthegomap/planetiler/collection/SortedRuns.java)

## 2) Sort Features

Each process worker sorts its features in batches and when a batch fills it, it sorts them and writes the sorted run to
disk and readers in step 3 merge the sorted runs.

- [StagedFeatures](planetiler-core/src/main/java/com/onthegomap/planetiler/collection/StagedFeatures.java) collects
  the encoded features in memory until the worker's share of a small fraction of the heap fills up
- Then it sorts them by 64-bit `long` key, breaking ties by value bytes so the output is deterministic
- And writes them to disk as a "sorted run" file made of small spans that each start at a tile boundary, followed by an
  index of the first tile in each span, then reuses the same memory for the next batch
- With `--features-in-memory`, sorted runs stay in memory instead of temp files

## 3) Emit Vector Tiles

[TileArchiveWriter](planetiler-core/src/main/java/com/onthegomap/planetiler/archive/TileArchiveWriter.java) is the main
driver.
First, a single-threaded dispatcher splits all tiles into consecutive ranges containing about the same bytes of
features, using only the index of each sorted run (so a range may have a single large tile, or many thousands of small
ones), and hands them to worker threads (default 1 per core). It limits how far the workers get ahead of the writer by
the memory that ranges in flight hold. Each worker reads its range of tiles:

- [SortedRuns](planetiler-core/src/main/java/com/onthegomap/planetiler/collection/SortedRuns.java) emits the features
  in the range in sorted order by doing a k-way merge of the part of each sorted run that contains those tiles
- [FeatureGroup](planetiler-core/src/main/java/com/onthegomap/planetiler/collection/FeatureGroup.java) collects
  consecutive features in the same tile into a `TileFeatures` instance, dropping features in the same group over the
  grouping limit to limit point label density
- For each tile in the range, first check to see if it has the same contents as the previous tile to avoid re-encoding
  the same thing for large filled areas (i.e. oceans)
- Encode using [VectorTile](planetiler-core/src/main/java/com/onthegomap/planetiler/VectorTile.java)
- gzip each encoded tile
- Pass the encoded vector tiles of the range to the writer thread

Finally, a single-threaded writer writes encoded vector tiles to the output archive format, waiting for each range in
the order it was dispatched so tiles get written in order:

- For MBTiles, create the largest prepared statement supported by SQLite (999 parameters)
- Iterate through finished vector tiles until the prepared statement is full, flush to disk, then repeat
- Then flush any remaining tiles at the end
- For PMTiles, append each tile's data to the file (writing repeated tiles like ocean only once), then write the
  directories and header at the end

## Profiles

To customize the behavior of this pipeline, custom profiles implement
the [Profile](planetiler-core/src/main/java/com/onthegomap/planetiler/Profile.java) interface to override:

- what vector tile features to generate from an input feature
- what information from OpenStreetMap relations we need to save for later use
- how to post-process vector features grouped into a tile before emitting

A Java project can implement this interface and add arbitrarily complex processing when overriding the methods.
The [custommap](planetiler-custommap) project defines
a [ConfiguredProfile](planetiler-custommap/src/main/java/com/onthegomap/planetiler/custommap/ConfiguredProfile.java)
implementation that loads instructions from a YAML config file to dynamically control how schemas are generated without
needing to write or compile Java code.
