package com.onthegomap.planetiler.collection;

import com.carrotsearch.hppc.LongArrayList;
import com.carrotsearch.hppc.sorting.IndirectSort;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import net.jcip.annotations.NotThreadSafe;

/**
 * Features that one writer thread has accepted but not yet written to a sorted run. {@link #sort()} orders features by
 * key (unsigned), then by value bytes (unsigned).
 */
@NotThreadSafe
final class StagedFeatures {

  static final int BLOCK_BYTES = 256 * 1024;
  private static final VarHandle INT = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.nativeOrder());

  private final LongArrayList keys = new LongArrayList();
  // values stored as length, bytes...
  private final List<byte[]> valueBlocks = new ArrayList<>();
  // for each key, point to its value with: (block index << 32) | position in block
  private final LongArrayList refs = new LongArrayList();
  private byte[] currentBlock = null;
  private int currentBlockIndex = -1;
  private int positionInBlock = 0;
  private long valueBytes = 0;
  private long[] keysSortBuffer = new long[0];
  private long[] refsSortBuffer = new long[0];
  // when encoder passes same byte[] (ie. for ocean polygon fills), reuse the same value ref
  private byte[] lastValue = null;
  private long lastRef = -1;

  // TODO: add a way to stage a value written straight into the current block (e.g. by the msgpack encoder)
  /** Stages a feature. {@code value} must not change after this call. */
  void add(long key, byte[] value) {
    if (value != lastValue) {
      int recordBytes = Integer.BYTES + value.length;
      if (currentBlock == null || positionInBlock + recordBytes > currentBlock.length) {
        nextBlock(recordBytes);
      }
      INT.set(currentBlock, positionInBlock, value.length);
      System.arraycopy(value, 0, currentBlock, positionInBlock + Integer.BYTES, value.length);
      lastValue = value;
      lastRef = ((long) currentBlockIndex << 32) | positionInBlock;
      positionInBlock += recordBytes;
    }
    keys.add(key);
    refs.add(lastRef);
    valueBytes += value.length;
  }

  private void nextBlock(int minBytes) {
    currentBlockIndex++;
    if (minBytes > BLOCK_BYTES) {
      // A value too big for a block gets one of its own, which clear() drops so it doesn't stay allocated.
      valueBlocks.add(currentBlockIndex, new byte[minBytes]);
    } else if (currentBlockIndex == valueBlocks.size()) {
      valueBlocks.add(new byte[BLOCK_BYTES]);
    }
    currentBlock = valueBlocks.get(currentBlockIndex);
    positionInBlock = 0;
  }

  int size() {
    return keys.size();
  }

  boolean isEmpty() {
    return keys.isEmpty();
  }

  /** Returns the total bytes of all staged values. */
  long valueBytes() {
    return valueBytes;
  }

  long key(int i) {
    return keys.get(i);
  }

  /** Returns the block that holds the value of feature {@code i}. */
  byte[] valueBlock(int i) {
    return valueBlocks.get((int) (refs.get(i) >>> 32));
  }

  /** Returns where the value of feature {@code i} starts in {@link #valueBlock(int)}. */
  int valueOffset(int i) {
    return (int) refs.get(i) + Integer.BYTES;
  }

  int valueLength(int i) {
    return (int) INT.get(valueBlock(i), (int) refs.get(i));
  }

  /** Forgets all features but keeps the blocks and lists to reuse. */
  void clear() {
    valueBlocks.removeIf(block -> block.length != BLOCK_BYTES);
    currentBlock = null;
    currentBlockIndex = -1;
    positionInBlock = 0;
    lastValue = null;
    lastRef = -1;
    valueBytes = 0;
    keys.clear();
    refs.clear();
  }

  /** Forgets all features and frees the blocks and lists. */
  void release() {
    clear();
    valueBlocks.clear();
    keys.release();
    refs.release();
    keysSortBuffer = new long[0];
    refsSortBuffer = new long[0];
  }

  /** Sorts features by key (unsigned), then features with equal keys by value bytes (unsigned). */
  void sort() {
    radixSortByKey();
    long[] sortedKeys = keys.buffer;
    int start = 0;
    while (start < size()) {
      int end = start + 1;
      while (end < size() && sortedKeys[end] == sortedKeys[start]) {
        end++;
      }
      if (end - start > 1) {
        sortByValue(start, end);
      }
      start = end;
    }
  }

  // Radix sort keys and refs value pointer array by key, 1 byte at a time
  private void radixSortByKey() {
    int size = size();
    if (keysSortBuffer.length < size) {
      keysSortBuffer = new long[size];
      refsSortBuffer = new long[size];
    }
    long[] keysIn = keys.buffer;
    long[] refsIn = refs.buffer;
    long[] keysOut = keysSortBuffer;
    long[] refsOut = refsSortBuffer;
    int[] firstPositionOfByte = new int[256];
    for (int shift = 0; shift < Long.SIZE; shift += 8) {
      int[] counts = new int[256];
      for (int i = 0; i < size; i++) {
        counts[byteAt(keysIn[i], shift)]++;
      }
      if (size == 0 || counts[byteAt(keysIn[0], shift)] == size) {
        continue; // every key has the same byte here, so this pass wouldn't change the order
      }
      int position = 0;
      for (int b = 0; b < 256; b++) {
        firstPositionOfByte[b] = position;
        position += counts[b];
      }
      for (int i = 0; i < size; i++) {
        int destination = firstPositionOfByte[byteAt(keysIn[i], shift)]++;
        keysOut[destination] = keysIn[i];
        refsOut[destination] = refsIn[i];
      }
      long[] swap = keysIn;
      keysIn = keysOut;
      keysOut = swap;
      swap = refsIn;
      refsIn = refsOut;
      refsOut = swap;
    }
    keys.buffer = keysIn;
    refs.buffer = refsIn;
    keysSortBuffer = keysOut;
    refsSortBuffer = refsOut;
  }

  private static int byteAt(long key, int shift) {
    return (int) (key >>> shift) & 0xff;
  }

  // Features with equal keys are ordered by value so a run doesn't depend on the order its features arrived in.
  private void sortByValue(int from, int to) {
    long[] refsBuffer = refs.buffer;
    int[] order = IndirectSort.mergesort(from, to - from, (a, b) -> compareValues(refsBuffer[a], refsBuffer[b]));
    // the refs sort buffer is free once the keys are sorted
    for (int i = 0; i < order.length; i++) {
      refsSortBuffer[i] = refsBuffer[order[i]];
    }
    System.arraycopy(refsSortBuffer, 0, refsBuffer, from, order.length);
  }

  private int compareValues(long refA, long refB) {
    byte[] blockA = valueBlocks.get((int) (refA >>> 32));
    byte[] blockB = valueBlocks.get((int) (refB >>> 32));
    int startA = (int) refA + Integer.BYTES;
    int startB = (int) refB + Integer.BYTES;
    int endA = startA + (int) INT.get(blockA, (int) refA);
    int endB = startB + (int) INT.get(blockB, (int) refB);
    return Arrays.compareUnsigned(blockA, startA, endA, blockB, startB, endB);
  }
}
