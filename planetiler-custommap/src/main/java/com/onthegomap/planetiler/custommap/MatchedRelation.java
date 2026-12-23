package com.onthegomap.planetiler.custommap;

import static com.onthegomap.planetiler.util.MemoryEstimator.CLASS_HEADER_BYTES;
import static com.onthegomap.planetiler.util.MemoryEstimator.POINTER_BYTES;
import static com.onthegomap.planetiler.util.MemoryEstimator.estimateObjectArraySize;
import static com.onthegomap.planetiler.util.MemoryEstimator.estimateSize;
import static com.onthegomap.planetiler.util.MemoryEstimator.estimateSizeLong;

import com.onthegomap.planetiler.reader.osm.OsmRelationInfo;
import java.util.List;
import java.util.Map;

/**
 * An OSM relation that matched one or more {@code __in_relation__} filters, stored from pass 1 so that expressions on
 * its members can test and use it in pass 2.
 *
 * @param id      the relation ID
 * @param tags    the relation's tags that expressions read, see {@link RelationTagUsage}
 * @param filters the {@code __in_relation__} filters that this relation matched
 */
public record MatchedRelation(long id, Map<String, Object> tags, List<InRelation> filters) implements OsmRelationInfo {

  @Override
  public long estimateMemoryUsageBytes() {
    long size = CLASS_HEADER_BYTES + estimateSizeLong(id) + POINTER_BYTES + // tags
      POINTER_BYTES + estimateObjectArraySize(filters.size());
    for (var entry : tags.entrySet()) {
      size += CLASS_HEADER_BYTES + 2 * POINTER_BYTES + estimateSize(entry.getKey()) +
        estimateSize(String.valueOf(entry.getValue()));
    }
    return size;
  }
}
