package com.onthegomap.planetiler.collection;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;

/**
 * Encodes and decodes the values of up to 64 keys from one aligned block of 64 keys for {@link CompactLongLongMap}.
 * <p>
 * Nodes with nearby ids are usually close together, so most values differ little from the one before: a few bytes per
 * node.
 */
final class CompactBlock {
  // Each value is treated as two 32-bit coordinates (an encoded node location's x in the high bits, y in the low bits).
  // A block's layout:
  // - count (1 byte): the number of values in this block (1-64)
  // - presence:
  //   - if count < 8: one byte per present key with its position in the block (0-63)
  //   - if count is 8-63: an 8-byte mask with bit i set if the key at position i is present
  //   - if count = 64: nothing, every key is present
  // - first value (8 bytes): x and y as they are, one little-endian long
  // - rest of the x coordinates: each one's difference from the one before, zigzag-encoded so small negative
  //   differences become small positive numbers, then stored in the OptPFD variant (Yan, Ding and Suel 2009) of
  //   "patched frame of reference" (PFOR, Zukowski et al. 2006):
  //   - width (1 byte): the number of low bits stored for every difference, chosen to make the block smallest
  //   - exceptions (1 byte): the number of differences that need more bits than that
  //   - differences: the low "width" bits of each one, bit-packed in order
  //   - then if there are exceptions:
  //     - exception width (1 byte): the number of extra high bits each exception needs
  //     - positions (1 byte each): the index of each exception among the differences (0-62)
  //     - high bits: the extra high bits of each exception, bit-packed in order
  // - rest of the y coordinates: same format as x
  //
  // Decoding reads 8 bytes at a time, so readers need PADDING bytes after the last block of a page.

  /** Bytes that decoding may read past the end of a block. */
  static final int PADDING = Long.BYTES;
  /**
   * Upper bound on the size of an encoded block: the encoder never picks a layout for a coordinate that is larger than
   * packing all 63 differences at 32 bits.
   */
  static final int MAX_BYTES = 1 + 8 + 8 + 2 * (2 + 63 * 4);
  // A position list is smaller than the 8-byte mask for fewer than 8 keys.
  private static final int POSITIONS_BELOW = 8;
  private static final int KEYS = 64;

  private static final VarHandle LONG_LE = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
  private static final VarHandle INT_LE = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);
  private static final ValueLayout.OfLong LONG = ValueLayout.JAVA_LONG_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN);

  private CompactBlock() {}

  /**
   * Writes the {@code values} of the keys present in {@code presentMask} (in key order) to {@code out} at
   * {@code position} and returns the position after them.
   */
  static int encode(byte[] out, int position, long presentMask, long[] values) {
    int count = Long.bitCount(presentMask);
    int pos = position;
    out[pos++] = (byte) count;
    if (count < POSITIONS_BELOW) {
      for (int key = 0; key < KEYS; key++) {
        if ((presentMask & (1L << key)) != 0) {
          out[pos++] = (byte) key;
        }
      }
    } else if (count < KEYS) {
      LONG_LE.set(out, pos, presentMask);
      pos += 8;
    } else {
      // count=64, every value is used, omit the presence mask
    }
    LONG_LE.set(out, pos, values[0]);
    pos += 8;
    if (count > 1) {
      pos = encodeCoordinate(out, pos, values, count - 1, 32);
      pos = encodeCoordinate(out, pos, values, count - 1, 0);
    }
    return pos;
  }

  private static int encodeCoordinate(byte[] out, int position, long[] values, int deltas, int shift) {
    int[] zigzag = new int[deltas];
    int[] widthCounts = new int[33];
    for (int i = 0; i < deltas; i++) {
      int curr = (int) (values[i] >>> shift);
      int next = (int) (values[i + 1] >>> shift);
      int delta = next - curr;
      zigzag[i] = zigzag(delta);
      int bitWidth = 32 - Integer.numberOfLeadingZeros(zigzag[i]);
      widthCounts[bitWidth]++;
    }
    int maxWidth = 32;
    while (maxWidth > 0 && widthCounts[maxWidth] == 0) {
      maxWidth--;
    }
    // Pick the width that minimizes the total size: lower widths pack the common small differences tighter but turn
    // more of the large ones into exceptions. Ties go to the wider one (fewer exceptions to patch when decoding).
    int width = maxWidth;
    int exceptions = 0;
    long bestSize = packedBytes(deltas, maxWidth);
    int exceptionsBelow = 0;
    for (int w = maxWidth - 1; w >= 0; w--) {
      exceptionsBelow += widthCounts[w + 1];
      long size = packedBytes(deltas, w) + 1 + exceptionsBelow + (long) packedBytes(exceptionsBelow, maxWidth - w);
      if (size < bestSize) {
        bestSize = size;
        width = w;
        exceptions = exceptionsBelow;
      }
    }
    int pos = position;
    out[pos++] = (byte) width;
    out[pos++] = (byte) exceptions;
    pos = pack(out, pos, zigzag, deltas, width);
    if (exceptions > 0) {
      int exceptionWidth = maxWidth - width;
      out[pos++] = (byte) exceptionWidth;
      int[] highBits = new int[exceptions];
      int numHigh = 0;
      for (int i = 0; i < deltas; i++) {
        int high = zigzag[i] >>> width;
        if (high != 0) {
          out[pos++] = (byte) i;
          highBits[numHigh++] = high;
        }
      }
      pos = pack(out, pos, highBits, exceptions, exceptionWidth);
    }
    return pos;
  }

  private static int zigzag(int value) {
    return (value << 1) ^ (value >> 31);
  }

  /** Decodes blocks into a reused buffer, so each reading thread needs its own. */
  static final class Decoder {
    // Sharing an instance across all decodes within a thread makes reads 10-15% faster.
    private final int[] zigzag = new int[2 * KEYS];

    /**
     * Decodes the block at {@code position} of {@code page} into {@code out}, starting at {@code outOffset}, and
     * returns the mask of keys present: the value of the key at bit {@code i} is at
     * {@code out[outOffset + bitCount(mask & ((1L << i) - 1))]}.
     */
    long decode(MemorySegment page, long position, long[] out, int outOffset) {
      long pos = position;
      int count = Byte.toUnsignedInt(page.get(ValueLayout.JAVA_BYTE, pos++));
      long presentMask;
      if (count < POSITIONS_BELOW) {
        presentMask = 0;
        for (int i = 0; i < count; i++) {
          presentMask |= 1L << page.get(ValueLayout.JAVA_BYTE, pos++);
        }
      } else if (count < KEYS) {
        presentMask = page.get(LONG, pos);
        pos += 8;
      } else {
        presentMask = -1L; // all 64 keys present
      }
      long first = page.get(LONG, pos);
      pos += 8;
      out[outOffset] = first;
      int deltas = count - 1;
      if (deltas > 0) {
        pos = decodeCoordinate(page, pos, deltas, zigzag, 0);
        decodeCoordinate(page, pos, deltas, zigzag, KEYS);
        int x = (int) (first >>> 32);
        int y = (int) first;
        for (int i = 0; i < deltas; i++) {
          x += unzigzag(zigzag[i]);
          y += unzigzag(zigzag[KEYS + i]);
          out[outOffset + 1 + i] = ((long) x << 32) | Integer.toUnsignedLong(y);
        }
      }
      return presentMask;
    }

    private static int unzigzag(int z) {
      return (z >>> 1) ^ -(z & 1);
    }

    private static long decodeCoordinate(MemorySegment page, long position, int deltas, int[] zigzag, int offset) {
      long pos = position;
      int width = page.get(ValueLayout.JAVA_BYTE, pos++);
      int exceptions = page.get(ValueLayout.JAVA_BYTE, pos++);
      unpack(page, pos, deltas, width, zigzag, offset);
      pos += packedBytes(deltas, width);
      if (exceptions > 0) {
        int exceptionWidth = page.get(ValueLayout.JAVA_BYTE, pos++);
        long highBits = pos + exceptions;
        long valueMask = (1L << exceptionWidth) - 1;
        for (int i = 0; i < exceptions; i++) {
          int index = page.get(ValueLayout.JAVA_BYTE, pos + i);
          int bit = i * exceptionWidth;
          int high = (int) ((page.get(LONG, highBits + (bit >>> 3)) >>> (bit & 7)) & valueMask);
          zigzag[offset + index] |= high << width;
        }
        pos = highBits + packedBytes(exceptions, exceptionWidth);
      }
      return pos;
    }

    private static void unpack(MemorySegment page, long position, int count, int width, int[] out, int offset) {
      long valueMask = (1L << width) - 1;
      for (int i = 0, bit = 0; i < count; i++, bit += width) {
        // width <= 32 and bit & 7 <= 7, so one unaligned 8-byte read always holds the whole value
        out[offset + i] = (int) ((page.get(LONG, position + (bit >>> 3)) >>> (bit & 7)) & valueMask);
      }
    }
  }

  /** Writes the low {@code width} bits of {@code count} values, least significant bit first. */
  private static int pack(byte[] out, int position, int[] values, int count, int width) {
    int pos = position;
    long valueMask = (1L << width) - 1;
    long pending = 0;
    int pendingBits = 0;
    for (int i = 0; i < count; i++) {
      pending |= (values[i] & valueMask) << pendingBits;
      pendingBits += width;
      if (pendingBits >= 32) {
        INT_LE.set(out, pos, (int) pending);
        pos += 4;
        pending >>>= 32;
        pendingBits -= 32;
      }
    }
    for (; pendingBits > 0; pendingBits -= 8) {
      out[pos++] = (byte) pending;
      pending >>>= 8;
    }
    return pos;
  }

  private static int packedBytes(int count, int width) {
    return (count * width + 7) >>> 3;
  }
}
