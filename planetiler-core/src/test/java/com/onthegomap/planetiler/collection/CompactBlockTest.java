package com.onthegomap.planetiler.collection;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class CompactBlockTest {

  private static void assertRoundTrip(long presentMask, long[] values) {
    int count = Long.bitCount(presentMask);
    byte[] bytes = new byte[3 + CompactBlock.MAX_BYTES + CompactBlock.PADDING];
    // garbage around the block must not change what it decodes to
    Arrays.fill(bytes, (byte) 0xA5);
    int end = CompactBlock.encode(bytes, 3, presentMask, values);
    assertTrue(end - 3 <= CompactBlock.MAX_BYTES, "size " + (end - 3));
    long[] decoded = new long[2 + 64];
    long decodedMask = new CompactBlock.Decoder().decode(MemorySegment.ofArray(bytes), 3, decoded, 2);
    assertEquals(presentMask, decodedMask);
    assertArrayEquals(Arrays.copyOf(values, count), Arrays.copyOfRange(decoded, 2, 2 + count));
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 7, 8, 9, 31, 32, 63, 64})
  void keysPresent(int count) {
    long mask = count == 64 ? -1L : 0;
    for (int i = 0; i < count && count < 64; i++) {
      // spread over the block, so position lists and masks see high positions too
      mask |= 1L << (63 - i * (64 / count) % 64);
    }
    long[] values = new long[64];
    for (int i = 0; i < 64; i++) {
      values[i] = ((long) (1000 + i * 3) << 32) | (2000 - i * 5);
    }
    assertRoundTrip(mask, values);
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2, 5, 8, 15, 16, 17, 24, 31, 32})
  void differencesOfEveryWidth(int width) {
    long[] values = new long[64];
    for (int i = 1; i < 64; i++) {
      // mostly small differences with a few at the full width (exceptions), in opposite directions per coordinate
      int big = (int) ((1L << width) - 1) >>> 1;
      int delta = i % 9 == 0 ? big : i % 3;
      int high = (int) (values[i - 1] >>> 32) + (i % 2 == 0 ? delta : -delta);
      int low = (int) values[i - 1] - delta * 7;
      values[i] = ((long) high << 32) | Integer.toUnsignedLong(low);
    }
    assertRoundTrip(-1L, values);
  }

  @ParameterizedTest
  @ValueSource(longs = {0, 1, -1, Long.MAX_VALUE, Long.MIN_VALUE, 0x7fffffff_80000000L, 0x80000000_7fffffffL})
  void extremeValues(long extreme) {
    long[] values = new long[64];
    for (int i = 0; i < 64; i++) {
      values[i] = i % 2 == 0 ? extreme : ~extreme + i;
    }
    assertRoundTrip(-1L, values);
    assertRoundTrip(0b1011L, values);
  }
}
