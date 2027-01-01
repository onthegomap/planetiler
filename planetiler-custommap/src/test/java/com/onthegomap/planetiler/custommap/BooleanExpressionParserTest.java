package com.onthegomap.planetiler.custommap;

import static com.onthegomap.planetiler.expression.Expression.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.onthegomap.planetiler.custommap.expression.BooleanExpressionScript;
import com.onthegomap.planetiler.custommap.expression.ParseException;
import com.onthegomap.planetiler.expression.Expression;
import com.onthegomap.planetiler.util.YAML;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class BooleanExpressionParserTest {
  private static final TagValueProducer TVP = new TagValueProducer(Map.of());

  private static void assertParse(String yaml, Expression parsed) {
    Object expression = YAML.load(yaml, Object.class);
    var actual = BooleanExpressionParser.parse(expression, TVP, TestContexts.ROOT_CONTEXT);
    assertEquals(
      parsed.simplify().generateJavaCode(),
      actual.simplify().generateJavaCode()
    );
    assertEquals(
      parsed.simplify(),
      actual.simplify()
    );
  }

  @Test
  void testEmpty() {
    assertParse("""
      """,
      Expression.FALSE);
  }

  @Test
  void testSingleValue() {
    assertParse("""
      a: b
      """,
      matchAny("a", "b")
    );
  }

  @Test
  void testMultivalue() {
    assertParse("""
      a:
      - b
      - c
      """,
      or(matchAny("a", "b", "c"))
    );
  }

  @Test
  void testMultiKey() {
    assertParse("""
      a: b
      c: [d, e]
      """,
      or(
        matchAny("a", "b"),
        matchAny("c", "d", "e")
      )
    );
  }

  @Test
  void testAnyValue() {
    assertParse("""
      a: __any__
      """,
      matchField("a")
    );
    assertParse("""
      a: __ANY__
      """,
      matchField("a")
    );
    assertParse("""
      a: [b, __any__]
      """,
      matchField("a")
    );
  }

  @Test
  void testEscapeAny() {
    assertParse("""
      a: \\__any__
      b: [\\__any__]
      """,
      or(
        matchAny("a", "__any__"),
        matchAny("b", "__any__")
      )
    );
    assertParse("""
      a: \\__ANY__
      """,
      matchAny("a", "__ANY__")
    );
    assertParse("""
      a: \\\\__any__
      """,
      matchAny("a", "\\__any__")
    );
    assertParse("""
      a: \\\\__ANY__
      """,
      matchAny("a", "\\__ANY__")
    );
  }

  @Test
  void testMatchAnything() {
    assertParse("__any__", Expression.TRUE);
  }

  @Test
  void testAnyWrapper() {
    assertParse("""
      __any__:
        a: b
        c: d
      """,
      or(
        matchAny("a", "b"),
        matchAny("c", "d")
      )
    );
  }

  @Test
  void testAllWrapper() {
    assertParse("""
      __all__:
        a: b
        c: d
      """,
      and(
        matchAny("a", "b"),
        matchAny("c", "d")
      )
    );
  }

  @ParameterizedTest
  @ValueSource(strings = {"_%s_", "__%s_", "_%s__", "__%s___", "' ___%s__ '"})
  void testKeywordUnderscoreVariants(String format) {
    for (String keyword : List.of("any", "ANY")) {
      String any = format.formatted(keyword);
      assertParse(any, Expression.TRUE);
      assertParse("a: " + any, matchField("a"));
      assertParse("a: [b, " + any + "]", matchField("a"));
      assertParse(any + ": {a: b, c: d}", or(matchAny("a", "b"), matchAny("c", "d")));
    }
    assertParse(format.formatted("all") + ": {a: b, c: d}", and(matchAny("a", "b"), matchAny("c", "d")));
    assertParse(format.formatted("not") + ": {a: b}", not(matchAny("a", "b")));
    assertParse(format.formatted("in_relation") + ": {type: route}", InRelation.of(matchAny("type", "route")));
  }

  @ParameterizedTest
  @ValueSource(strings = {"__any__", "__any_", "_ALL_", "___all__", "__not__", "_not__", "__in_relation__",
    "_in_relation_"})
  void testEscapedKeywordVariants(String keyword) {
    assertParse("\\" + keyword + ": d", matchAny(keyword, "d"));
    assertParse("a: \\" + keyword, matchAny("a", keyword));
  }

  @Test
  void testNestedNot() {
    assertParse("""
      __all__:
        a: b
        __not__:
          c: d
      """,
      and(
        matchAny("a", "b"),
        not(
          matchAny("c", "d")
        )
      )
    );
  }

  @Test
  void testNestedAnd() {
    assertParse("""
      a: b
      __ALL__:
        c: d
        e: f
      """,
      or(
        matchAny("a", "b"),
        and(
          matchAny("c", "d"),
          matchAny("e", "f")
        )
      )
    );
  }

  @Test
  void testNestedAndOrNot() {
    assertParse("""
      a: b
      __ALL__:
        c: d
        __NOT__:
          e: f
          g: h
      """,
      or(
        matchAny("a", "b"),
        and(
          matchAny("c", "d"),
          not(or(
            matchAny("e", "f"),
            matchAny("g", "h")
          ))
        )
      )
    );
  }

  @Test
  void testActualAnyAllUnescaped() {
    assertParse("""
      a: b
      __any__: d
      __all__: d
      """,
      or(
        matchAny("a", "b"),
        matchAny("__any__", "d"),
        matchAny("__all__", "d")
      )
    );
  }

  @Test
  void testActualAnyAll() {
    assertParse("""
      a: b
      \\__any__: d
      \\__all__: d
      """,
      or(
        matchAny("a", "b"),
        matchAny("__any__", "d"),
        matchAny("__all__", "d")
      )
    );
  }

  @Test
  void testActualAnyAllList() {
    assertParse("""
      a: b
      \\__any__: [d1, d2]
      \\__all__: [e1, e2]
      """,
      or(
        matchAny("a", "b"),
        matchAny("__any__", "d1", "d2"),
        matchAny("__all__", "e1", "e2")
      )
    );
  }

  @Test
  void testList() {
    assertParse("""
      __all__:
        - a: b
        - __any__:
          - c: d
          - e: f
        - __any__:
          - g: h
          - j: i
      """,
      and(
        matchAny("a", "b"),
        or(
          matchAny("c", "d"),
          matchAny("e", "f")
        ),
        or(
          matchAny("g", "h"),
          matchAny("j", "i")
        )
      )
    );
  }

  @Test
  void testInRelation() {
    assertParse("""
      __any__:
        a: b
        __in_relation__:
          route: train
          role: [stop, ""]
          __not__:
            disused: yes
            abandoned: yes
          __any__:
            - network: x
            - { operator: y, ref: z }
      """,
      or(
        matchAny("a", "b"),
        InRelation.of(and(
          matchAny("route", "train"),
          matchAny("role", "stop", ""),
          not(and(matchAny("disused", "yes"), matchAny("abandoned", "yes"))),
          or(matchAny("network", "x"), and(matchAny("operator", "y"), matchAny("ref", "z")))
        ))
      )
    );
  }

  @Test
  void testInRelationRelationTestIgnoresRole() {
    var inRelation = InRelation.of(and(
      matchAny("route", "bus"),
      matchAny("role", "stop"),
      not(matchAny("role", "platform"))
    ));
    assertEquals(matchAny("route", "bus"), inRelation.relationTest());

    var environment = Contexts.ProcessRelation.description(Contexts.emptyRoot());
    var readsId = BooleanExpressionScript.script("relation.id == 1", environment);
    var readsRole = BooleanExpressionScript.script("relation.role == 'stop'", environment);
    assertEquals(readsId, InRelation.of(and(readsId, readsRole)).relationTest());
    assertEquals(readsId, InRelation.of(and(readsId, not(readsRole))).relationTest());
  }

  @Test
  void testInRelationRegistersFilter() {
    var root = Contexts.emptyRoot();
    var expression = BooleanExpressionParser.parse(YAML.load("""
      __in_relation__:
        route: bus
      """, Object.class), TVP, Contexts.ProcessFeature.description(root));
    assertEquals(List.of(expression.simplify()), root.inRelationFilters());
  }

  @Test
  void testInRelationCannotBeNested() {
    Object expression = YAML.load("""
      __in_relation__:
        __in_relation__:
          route: train
      """, Object.class);
    assertThrows(ParseException.class,
      () -> BooleanExpressionParser.parse(expression, TVP, TestContexts.ROOT_CONTEXT));
  }

  @ParameterizedTest
  @ValueSource(strings = {
    "{}",
    "{ role: stop }",
    "'${ relation.role == \"stop\" }'",
  })
  void testInRelationMustTestRelation(String filter) {
    Object expression = YAML.load("__in_relation__: " + filter, Object.class);
    assertThrows(ParseException.class,
      () -> BooleanExpressionParser.parse(expression, TVP, TestContexts.ROOT_CONTEXT));
  }

  @Test
  void testInRelationAnyRelation() {
    var root = Contexts.emptyRoot();
    BooleanExpressionParser.parse(YAML.load("""
      __in_relation__:
        type: __any__
        role: stop
      """, Object.class), TVP, Contexts.ProcessFeature.description(root));
    assertEquals(matchField("type"), root.inRelationFilters().getFirst().relationTest());
  }
}
