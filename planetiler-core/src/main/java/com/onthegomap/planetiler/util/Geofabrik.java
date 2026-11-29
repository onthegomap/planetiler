package com.onthegomap.planetiler.util;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import net.jcip.annotations.Immutable;
import net.jcip.annotations.ThreadSafe;

/**
 * A utility to search <a href="https://download.geofabrik.de/">Geofabrik Download Server</a> for a {@code .osm.pbf}
 * download URL by name.
 *
 * @see <a href="https://download.geofabrik.de/technical.html">Geofabrik JSON index technical details</a>
 */
@ThreadSafe
public class Geofabrik {

  // Geofabrik's Monaco extract, copied nightly by .github/workflows/publish-sources.yml. Monaco is the default area, so
  // most first runs download it, and Geofabrik is often down.
  private static final String MONACO_MIRROR_URL = "https://planetiler.onthegomap.com/monaco.osm.pbf";
  private static volatile IndexJson index = null;
  private static final ObjectMapper objectMapper = new ObjectMapper()
    .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

  /**
   * Fetches the Geofabrik index and searches for a {@code .osm.pbf} resource to download where ID or name field
   * contains all the tokens in {@code searchQuery}.
   * <p>
   * If an exact match is found, returns that. Otherwise, looks for a resource that contains {@code searchQuery} as a
   * substring.
   * <p>
   * The index is only fetched once and cached after that. {@code "monaco"} resolves to a nightly copy of Geofabrik's
   * extract on {@code planetiler.onthegomap.com} without fetching the index.
   *
   * @param searchQuery the tokens to search for
   * @param downloader  downloader to fetch the index with
   * @return the URL of a {@code .osm.pbf} file with name or ID matching {@code searchQuery}
   * @throws IllegalArgumentException if no matches, or more than one match is found.
   */
  public static String getDownloadUrl(String searchQuery, Downloader downloader) {
    if (tokenize(searchQuery).equals(Set.of("monaco"))) {
      return MONACO_MIRROR_URL;
    }
    IndexJson index = getAndCacheIndex(downloader);
    return searchIndexForDownloadUrl(searchQuery, index);
  }

  private static synchronized IndexJson getAndCacheIndex(Downloader downloader) {
    if (index == null) {
      try (InputStream inputStream = downloader.openStream("https://download.geofabrik.de/index-v1-nogeom.json")) {
        index = parseIndexJson(inputStream);
      } catch (IOException e) {
        throw new IllegalStateException(e);
      }
    }
    return index;
  }

  private static Set<String> tokenize(String in) {
    return Stream.of(in.toLowerCase(Locale.ROOT).split("[^a-z]+")).collect(Collectors.toSet());
  }

  static IndexJson parseIndexJson(InputStream indexJsonContent) throws IOException {
    return objectMapper.readValue(indexJsonContent, IndexJson.class);
  }

  static String searchIndexForDownloadUrl(String searchQuery, IndexJson index) {
    Set<String> searchTokens = tokenize(searchQuery);
    List<PropertiesJson> approxName = new ArrayList<>();
    List<PropertiesJson> id = new ArrayList<>();
    List<PropertiesJson> exactName = new ArrayList<>();
    for (var feature : index.features) {
      PropertiesJson properties = feature.properties;
      if (properties.urls.containsKey("pbf")) {
        if (properties.ids().stream().map(Geofabrik::tokenize).anyMatch(searchTokens::equals)) {
          id.add(properties);
        } else if (tokenize(properties.name).equals(searchTokens)) {
          exactName.add(properties);
        } else if (tokenize(properties.name).containsAll(searchTokens)) {
          approxName.add(properties);
        }
      }
    }
    String result = getIfOnly(searchQuery, "exact ID matches", id);
    if (result == null) {
      result = getIfOnly(searchQuery, "exact name matches", exactName);
    }
    if (result == null) {
      result = getIfOnly(searchQuery, "approximate name matches", approxName);
    }
    if (result == null) {
      String closest = closestId(searchQuery, index);
      throw new IllegalArgumentException("No area named '" + searchQuery + "'" +
        (closest == null ? "." : ", did you mean " + closest + "?") +
        " See https://download.geofabrik.de for all the names, or use a local file with --osm-path");
    }
    return result;
  }

  /** Returns the id of the area whose name or id is closest to {@code searchQuery}, e.g. for typos. */
  private static String closestId(String searchQuery, IndexJson index) {
    // names and the last part of ids like "us/massachusetts", so a typo of the short name still matches
    Map<String, String> idsByName = new LinkedHashMap<>();
    for (var feature : index.features) {
      PropertiesJson properties = feature.properties;
      if (properties.urls.containsKey("pbf")) {
        idsByName.putIfAbsent(properties.id, properties.id);
        idsByName.putIfAbsent(properties.id.substring(properties.id.lastIndexOf('/') + 1), properties.id);
        idsByName.putIfAbsent(properties.name.toLowerCase(Locale.ROOT), properties.id);
      }
    }
    String closest = EditDistance.closest(searchQuery.toLowerCase(Locale.ROOT).strip(), idsByName.keySet());
    return closest == null ? null : idsByName.get(closest);
  }

  private static String getIfOnly(String name, String searchQuery, List<PropertiesJson> values) {
    if (values.size() > 1) {
      throw new IllegalArgumentException(
        "Multiple " + name + " for '" + searchQuery + "': " + values.stream().map(d -> d.id).collect(
          Collectors.joining(", ")));
    } else if (values.size() == 1) {
      return values.getFirst().urls.get("pbf");
    } else {
      return null;
    }
  }

  // Geofabrik's index used to list ISO codes as arrays and has written plain strings since 2026-11, so accept both.
  record PropertiesJson(String id, String parent, String name, Map<String, String> urls,
    @JsonProperty("iso3166-1:alpha2")
    @JsonFormat(with = JsonFormat.Feature.ACCEPT_SINGLE_VALUE_AS_ARRAY) List<String> iso3166_1,
    @JsonProperty("iso3166-2")
    @JsonFormat(with = JsonFormat.Feature.ACCEPT_SINGLE_VALUE_AS_ARRAY) List<String> iso3166_2
  ) {
    List<String> ids() {
      List<String> result = new ArrayList<>(List.of(id, name));
      if (iso3166_1 != null) {
        result.addAll(iso3166_1);
      }
      if (iso3166_2 != null) {
        result.addAll(iso3166_2);
      }
      return result;
    }
  }

  record FeatureJson(PropertiesJson properties) {}

  @Immutable
  record IndexJson(List<FeatureJson> features) {}
}
