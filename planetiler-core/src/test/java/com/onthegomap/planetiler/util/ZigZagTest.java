package com.onthegomap.planetiler.util;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class ZigZagTest {

  @ParameterizedTest
  @CsvSource({
    "0, 0",
    "-1, 1",
    "1, 2",
    "-2, 3",
    "2, 4",
    "1073741824, -2147483648",
    "2147483647, -2",
    "-2147483648, -1"
  })
  void testEncodeAndDecode(int value, int encoded) {
    assertEquals(encoded, ZigZag.encode(value));
    assertEquals(value, ZigZag.decode(encoded));
  }
}
