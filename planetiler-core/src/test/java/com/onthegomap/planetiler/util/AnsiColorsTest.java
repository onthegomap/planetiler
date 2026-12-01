package com.onthegomap.planetiler.util;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class AnsiColorsTest {

  @ParameterizedTest
  @CsvSource({
    "true, , , , true",
    "false, , , , false",
    "false, , , true, true",
    "false, , , false, false",
    "true, 1, , , false",
    "true, '', , , true",
    "true, , dumb, , false",
    "true, , xterm-256color, , true",
    "false, 1, , true, false",
  })
  void testUseColorsByDefault(boolean terminal, String noColor, String term, String ci, boolean expected) {
    Map<String, String> env = new HashMap<>();
    putIfSet(env, "NO_COLOR", noColor);
    putIfSet(env, "TERM", term);
    putIfSet(env, "CI", ci);
    assertEquals(expected, AnsiColors.useColorsByDefault(env, terminal));
  }

  private static void putIfSet(Map<String, String> env, String key, String value) {
    if (value != null) {
      env.put(key, value);
    }
  }
}
