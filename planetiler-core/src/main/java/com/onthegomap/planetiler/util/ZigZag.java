package com.onthegomap.planetiler.util;

/**
 * Maps signed integers to unsigned ones so that values close to 0 stay small: 0, -1, 1, -2, 2 become 0, 1, 2, 3, 4.
 *
 * @see <a href="https://protobuf.dev/programming-guides/encoding/#signed-ints">Protocol buffer signed integers</a>
 */
public class ZigZag {
  private ZigZag() {}

  /** Returns the zigzag encoding of {@code value}, to treat as an unsigned integer. */
  public static int encode(int value) {
    return (value << 1) ^ (value >> 31);
  }

  /** Returns the value that {@link #encode} turned into {@code encoded}. */
  public static int decode(int encoded) {
    return (encoded >>> 1) ^ -(encoded & 1);
  }
}
