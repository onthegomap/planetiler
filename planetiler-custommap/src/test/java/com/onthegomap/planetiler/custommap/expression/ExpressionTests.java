package com.onthegomap.planetiler.custommap.expression;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.onthegomap.planetiler.config.Arguments;
import com.onthegomap.planetiler.custommap.Contexts;
import java.util.Map;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class ExpressionTests {
  @ParameterizedTest
  @CsvSource(value = {
    "1|1|long",
    "1+1|2|long",
    "'1' + string(1)|11|string",

    "coalesce(null, null)||null",
    "coalesce(null, 1)|1|long",
    "coalesce(1, null)|1|long",
    "coalesce(1, 2)|1|long",
    "coalesce(null, null, 1)|1|long",
    "coalesce(null, 1, 2)|1|long",
    "coalesce(1, 2, null)+2|3|long",

    "nullif('abc', '')|abc|string",
    "nullif('', '')|null|null",
    "nullif(1, 1)|null|null",
    "nullif(1, 12)|1|long",
    "string(nullif(1, 2)) + nullif('a', 'b')|1a|string",

    "'123'.replace('12', 'X')|X3|string",
    "'123'.replaceRegex('1(.)', '$1')|23|string",
    "string(123)|123|string",
    "string({1:2,3:'4'}[1])|2|string",

    "'abc'.matches('a.c')|true|boolean",
    "'abc'.matches('a.d')|false|boolean",

    "{'a': 1}.has('a')|true|boolean",
    "{'a': 1}.has('a', 1)|true|boolean",
    "{'a': 1}.has('a', 1, 2)|true|boolean",
    "{'a': 2}.has('a', 1, 2)|true|boolean",
    "{'a': 2}.has('a', 3)|false|boolean",
    "{'a': 1}.has('b')|false|boolean",
    "string({'a': 1}.has('a')) + string({1: 'x'}.has(1, 'x'))|truetrue|string",
    "int({'tags': {'wikidata': 'Q1'}}.tags.wikidata.replace('Q', ''))|1|long",

    "coalesce({'a': 1}.get('a'), 2)|1|long",
    "coalesce({'a': 1}.get('b'), 2)|2|long",
    "string({'a': 1}.get('a')) + {'b': 'x'}.get('b')|1x|string",
    "{'a': 1}.getOrDefault('a', 2)|1|long",
    "{'a': 1}.getOrDefault('b', 2)|2|long",
    "string({'a': 1}.getOrDefault('a', 2)) + {'b': 'x'}.getOrDefault('c', 'y')|1y|string",
    "{'a': 'b'}.getOrKeep('a')|b|string",
    "{'a': 'b'}.getOrKeep('c')|c|string",
    "string({1: 2}.getOrKeep(1)) + {'a': 'b'}.getOrKeep('a')|2b|string",

    "max([1, 2, 3])|3|long",
    "max([1.1, 2.2, 3.3])|3.3|double",
    "min([1, 2, 3])|1|long",
    "min([1.1, 2.2, 3.3])|1.1|double",
    "max([1])|1|long",
    "min([1])|1|long",

    "['b', 'a', 'b', 'c', 'a'].distinct().join(';')|b;a;c|string",
    "size([1, 2, 1, 1].distinct())|2|long",
    "size([{'a': 1}, {'a': 1}, {'a': 2}].distinct())|2|long",
    "size([].distinct())|0|long",
    "string(size([1, 1].distinct())) + ['a', 'a'].distinct().join('')|1a|string",

    "['b', 'a', 'c'].sort().join(';')|a;b;c|string",
    "[3, 1, 2].sort()[0]|1|long",
    "[2.5, 1.5].sort()[0]|1.5|double",
    "[2, 1.5, 1].sort()[1]|1.5|double",
    "['b', 'A', 'a', 'Z'].sort().join(';')|A;Z;a;b|string",
    "[true, false].sort()[0]|false|boolean",
    "size([].sort())|0|long",
    "['b', 'a', 'c'].reverse().join(';')|c;a;b|string",
    "['b', 'a', 'c'].sort().reverse().join(';')|c;b;a|string",
    "size([].reverse())|0|long",
    "[['b', 'c', 'a']].map(l, l.sort().join('') + l.reverse().join('') + l.join(''))[0]|abcacbbca|string",

    "['bb', 'a', 'ccc'].sortBy(x, size(x)).join(';')|a;bb;ccc|string",
    "[{'n': 'x', 'k': 2}, {'n': 'y', 'k': 1}].sortBy(e, e.k).map(e, e.n).join('')|yx|string",
    "[['b', 'a'], ['c']].sortBy(l, size(l)).map(l, l.sortBy(x, x).join('')).join(';')|c;ab|string",
    "[[2, 1], [0]].sortBy(l, l.sortBy(x, x)[0])[0][0]|0|long",
    "[3, 1, 2].sortBy(x, x % 2).map(x, string(x)).join('')|231|string",
    "size([].sortBy(x, x))|0|long",
    "[2, 1].sort().map(x, string(x)).join('') + ['b', 'a'].sort().join('')|12ab|string",
    "[2, 1].sortBy(x, -x).map(x, string(x)).join('') + ['b', 'a'].sortBy(x, x).join('')|21ab|string",
    "string([1, 2].reverse()[0]) + ['a', 'b'].reverse()[0]|2b|string",

    "[1, [2, 3], [4]].flatten().map(x, string(x)).join('')|1234|string",
    "size([1, [2, [3, 4]]].flatten())|3|long",
    "size([1, 2, [], [], [3, 4]].flatten())|4|long",
    "size([1, [2, [3, [4]]]].flatten(2))|4|long",
    "size([1, [2, [3, [4]]]].flatten(3))|4|long",
    "size([1, [2]].flatten(0))|2|long",

    "['a', 'b', 'c', 'd'].slice(1, 3).join('')|bc|string",
    "['a', 'b', 'c', 'd'].slice(2, 4).join('')|cd|string",
    "size(['a'].slice(1, 1))|0|long",
    "string([1, 2].slice(1, 2)[0]) + ['a', 'b'].slice(0, 1)[0]|2a|string",

    "['a', 'b'].first()|a|string",
    "['a', 'b'].last()|b|string",
    "[].first()||null",
    "[].last()||null",
    "coalesce([].first(), 'x')|x|string",
    "string([1, 2].first()) + ['a', 'b'].first()|1a|string",
    "string([1, 2].last()) + ['a', 'b'].last()|2b|string",

    "lists.range(4).map(x, string(x)).join('')|0123|string",
    "size(lists.range(0))|0|long",

    "args.arg_from_config|1|long",
    "args.arg_from_config + 1|2|long",
    "args[\"arg_from_config\"]|1|long",
    "args[\"arg_from_config\"] + 1|2|long",
    "args.overridden_arg_from_config|4|long",
    "args[\"overridden_arg_from_config\"] + 1|5|long",
    "args.arg_from_cli|2|string",
    "args[\"arg_from_cli\"]|2|string",
  }, delimiter = '|', quoteCharacter = '\0')
  void testExpression(String in, String expected, String type) {
    Map<String, Object> configFromSchema = Map.of("arg_from_config", 1, "overridden_arg_from_config", 3);
    Map<String, String> configFromCli = Map.of("arg_from_cli", "2", "overridden_arg_from_config", "4");
    var context = Contexts.buildRootContext(
      Arguments.of(configFromCli),
      configFromSchema
    );
    var expression = ConfigExpressionScript.parse(in, context.description());
    var result = expression.apply(context);
    switch (type) {
      case "long" -> assertEquals(Long.valueOf(expected), result);
      case "double" -> assertEquals(Double.valueOf(expected), result);
      case "string" -> assertEquals(expected, result);
      case "boolean" -> assertEquals(Boolean.valueOf(expected), result);
      case "null" -> assertNull(result);
      default -> throw new IllegalArgumentException(type);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {
    "[1, 'a'].sort()",
    "['a', null].sort()",
    "[1, 'a'].sortBy(x, x)",
    "[[1], [2]].sortBy(x, x)",
    "['a', 'b'].sortBy(x, null)",
    "[1].flatten(-1)",
    "[1, 2].slice(-1, 1)",
    "[1, 2].slice(2, 1)",
    "[1, 2].slice(0, 3)",
  })
  void testListFunctionFailsOnBadInput(String in) {
    var context = Contexts.buildRootContext(Arguments.of(), Map.of());
    var expression = ConfigExpressionScript.parse(in, context.description());
    assertThrows(EvaluationException.class, () -> expression.apply(context));
  }
}
