package com.onthegomap.planetiler.custommap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.onthegomap.planetiler.custommap.expression.ScriptEnvironment;
import com.onthegomap.planetiler.expression.Expression;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class RelationTagUsageTest {

  // "other" is never read by any test case
  private static final Map<String, Object> TAGS =
    Map.of("a", "1", "b", "2", "name", "n", "name:en", "e", "ref", "r", "other", "o");

  private static void assertKeeps(RelationTagUsage usage, String neededKeys) {
    var kept = usage.keepUsed(TAGS);
    if ("*".equals(neededKeys)) {
      assertEquals(TAGS, kept);
    } else {
      for (String key : neededKeys == null ? new String[0] : neededKeys.split(" ")) {
        assertEquals(TAGS.get(key), kept.get(key), key);
      }
      assertFalse(kept.containsKey("other"), kept.toString());
    }
  }

  private static void assertScriptKeeps(String script, ScriptEnvironment<?> environment, String neededKeys) {
    var usage = new RelationTagUsage();
    usage.addScript(script, environment);
    assertKeeps(usage, neededKeys);
  }

  @ParameterizedTest
  @CsvSource(value = {
    "feature.relations.map(r, r.tags.name).join(';') => name",
    "feature.relations.map(r, has(r.tags.name), r.tags.name) => name",
    "feature.relations.map(relation, relation.tags.a) => a",
    "feature.relations.filter(r, r.role == 'stop').map(r, r.tags.ref) => ref",
    "feature.relations.map(r, feature.relations.map(s, s.tags.a + r.tags.b)) => a b",
    "min(feature.relations.map(r, has(r.tags.a), int(r.tags.a))) => a",
    "feature.relations[0].tags.name => name",
    "feature.relations[size(feature.relations) - 1].tags.ref => ref",
    "feature.relations[int(feature.relations[0].tags.a)].tags.b => a b",
    "size(feature.relations) > 0 ? feature.relations[0].tags.name : feature.tags.name => name",
    "{'k': feature.relations[0].tags.a, feature.relations[0].tags.b: 1} => a b",
    "[feature.relations[0].tags.a, feature.relations[0].tags['ref']] => a ref",
    "feature.relations.map(r, string(r.id) + r.role) => ",
    "size(feature.relations) > 0 => ",
    "feature.tags.name + feature.tags[feature.tags.key] => ",
    "feature.relations.map(r, r.tags.a + feature.tags[feature.tags.key]) => a",
    "feature.relations.map(r, r.tags['name:en']) => name:en",
    "feature.relations.filter(r, r.role == 'stop').map(s, s.tags.a) => a",
    "feature.relations.filter(r, has(r.tags.a))[0].tags.b => a b",
    "size(feature.relations.filter(r, r.tags.a == '1')) + feature.relations.size() => a",
    "feature.relations.sortBy(r, r.tags.name).map(r, r.tags.ref) => name ref",
    "feature.relations.first().tags.name => name",
    "feature.relations.last().tags['name:en'] => name:en",
    "feature.relations.reverse()[0].tags.a => a",
    "feature.relations.slice(0, 2).map(r, r.tags.b) => b",
    "feature.relations.filter(r, has(r.tags.a)).sortBy(r, r.tags.name).first().tags.ref => a name ref",
    "size(feature.relations.reverse()) => ",

    "feature.relations.filter(r, r.tags.has('a')) => *",
    "feature.relations.map(r, r.tags.get('b')) => *",
    "feature.relations.filter(r, 'a' in r.tags) => *",
    "feature.relations.map(r, r.tags[r.role]) => *",
    "feature.relations.map(r, r.tags['name:' + r.role]) => *",
    "feature.relations.map(r, r.tags) => *",
    "feature.relations.map(r, r.tags).map(t, t.a) => *",
    "feature.relations.map(r, size(r.tags)) => *",
    "feature.relations.map(r, r.tags.size()) => *",
    "feature.relations.map(r, r.tags.exists(k, k == 'a')) => *",
    "feature.relations.map(r, r.tags.map(k, k)) => *",
    "feature.relations.map(r, r.tags == {'a': '1'}) => *",
    "feature.relations.map(r, r.tags.has(r.role)) => *",
    "feature.relations.map(r, r.tags.get(feature.tags.key)) => *",
    "feature.relations.map(r, feature.tags.key in r.tags) => *",
    "feature.relations.map(r, r['tags'].a) => *",
    "feature.relations[0]['tags']['a'] => *",
    "[feature.relations[0].tags][0].a => *",
    "(true ? feature.relations[0].tags : {}).a => *",
    "coalesce(feature.relations[0].tags, {}).a => *",
    "feature.relations => *",
    "feature.relations[0] => *",
    "feature.relations.filter(r, r.role == 'stop') => *",
    "feature.relations + [] => *",
    "(true ? feature.relations : []).map(r, r.tags.a) => *",
    "[feature.relations][0][0].tags.a => *",
    "feature.relations.map(r, r) => *",
    "feature.relations.map(r, [r][0].tags.a) => *",
    "feature.relations.map(r, r.map(k, r[k])) => *",
    "feature.relations.map(r, r['ta' + 'gs']) => *",
    "feature.relations.map(r, r['ta' + 'gs'][feature.tags.key]) => *",
    "feature.relations.exists(r, r == feature.relations[0]) => *",
    "feature.relations.map(r, feature.tags.map(k, r)) => *",
    "feature.relations.filter(r, true).map(s, s) => *",
    "feature.relations.sortBy(r, r) => *",
    "feature.relations.sortBy(r, r.tags.name) => *",
    "feature.relations.sort().map(r, r.tags.a) => *",
    "feature.relations.distinct().map(r, r.tags.a) => *",
    "feature.relations.first() => *",
    "coalesce(feature.relations.last(), {}).tags.a => *",
    "feature.relations.reverse() => *",
    "feature.relations.slice(0, 1).map(r, r) => *",
  }, delimiterString = " => ", quoteCharacter = '"')
  void testPostMatchScript(String script, String neededKeys) {
    assertScriptKeeps(script, Contexts.FeaturePostMatch.description(Contexts.emptyRoot(), true), neededKeys);
  }

  @ParameterizedTest
  @CsvSource(value = {
    "relation.tags.a == 'x' && relation.id > 2 && relation.role == 'stop' => a",
    "has(relation.tags.name) || relation.tags['ref'] == '1' => name ref",
    "relation.tags.size() > 1 => *",
    "relation.tags[relation.role] == '1' => *",
    "relation.tags.has('a') => *",
    "relation.tags.exists(k, k == 'a') => *",
  }, delimiterString = " => ", quoteCharacter = '"')
  void testRelationScript(String script, String neededKeys) {
    assertScriptKeeps(script, Contexts.ProcessRelation.description(Contexts.emptyRoot()), neededKeys);
  }

  @Test
  void testIgnoresScriptsWithoutRelations() {
    // with feature.relations undeclared, a script can't read relation tags, even when it looks like it does
    assertScriptKeeps("x.tags[feature.tags.key]", Contexts.FeaturePostMatch.description(Contexts.emptyRoot(), false),
      null);
  }

  @Test
  void testFilters() {
    var usage = new RelationTagUsage();
    usage.addFilter(InRelation.of(Expression.and(
      Expression.matchAny("a", "1"),
      Expression.not(Expression.matchField("b")),
      Expression.matchAny("role", "stop")
    )));
    assertKeeps(usage, "a b");
  }

  @Test
  void testCombinesFiltersAndScripts() {
    var usage = new RelationTagUsage();
    var environment = Contexts.FeaturePostMatch.description(Contexts.emptyRoot(), true);
    usage.addFilter(InRelation.of(Expression.matchAny("a", "1")));
    usage.addScript("feature.relations.map(r, r.tags.name)", environment);
    assertKeeps(usage, "a name");

    usage.addScript("feature.relations.map(r, r.tags)", environment);
    assertKeeps(usage, "*");
  }

  @Test
  void testKeepsNothingWhenNothingIsRead() {
    var usage = new RelationTagUsage();
    assertTrue(usage.keepUsed(TAGS).isEmpty());
  }
}
