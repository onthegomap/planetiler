package com.onthegomap.planetiler.collection;

import com.onthegomap.planetiler.stats.ProcessInfo;
import com.onthegomap.planetiler.util.MemoryEstimator;
import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A {@link LongLongMap} that compresses values written in key order in {@link CompactBlock blocks} of 64 consecutive
 * IDs, using delta encoding inside each block. This requires ~4-5 bytes per node location on OSM data however large the
 * node ids get.
 * <p>
 * Each block's keys must be ascending, and must not interleave with any other block's keys. {@link #newReader()} keeps
 * the most recently decoded blocks, so most lookups for way nodes come from its cache because nearby ways share nodes
 * from the same blocks.
 * <p>
 * Inspired by the node store in <a href="https://github.com/nyurik/osmflow">osmflow</a>.
 */
final class CompactLongLongMap implements LongLongMap {
  // Layout:
  //
  // Blocks: keys are grouped in aligned blocks of 64 (key >>> BLOCK_BITS), each encoded with CompactBlock (x/y values
  // as deltas from the previous one).
  //
  // Ranges: each range is a sequence of blocks from one BlockWriter (pass 1: one PBF block), so its keys don't
  // overlap any other range's. After its last block comes a table with one entry per block:
  // - block number (key / 64) relative to the range's first block (2 bytes, unsigned, which is why a range spans at
  //   most Range.MAX_SPAN block numbers)
  // - how many bytes before the table the block starts (2 bytes, unsigned, which is why a range's blocks take at most
  //   Range.MAX_SPAN bytes)
  //
  // Pages: each writer (one per thread) appends finished ranges to its own 256 KB pages in a PageStore (in memory or on
  // disk). Writers share nothing but the page number counter until they close and hand their ranges to the map.
  //
  // Directory: a global index of the ranges in every writer's pages, created on the first read. It contains for each
  // range, sorted by first key:
  // - first key (8 bytes)
  // - last key (8 bytes)
  // - reference (8 bytes), packing from the high bits down:
  //   - page number (34 bits)
  //   - position of the table in the page (PAGE_BITS)
  //   - number of blocks minus 1 (Range.BLOCKS_BITS), so a lookup reads one table entry and nothing else from the table
  // It also holds "buckets" of the key space that point to the first range starting in each, to narrow the search.
  //
  // Each read finds the range containing the key, finds the block's table entry, decodes and caches the block, then
  // extracts the value for that key from the decoded block.

  private static final int BLOCK_BITS = 6;
  private static final long BLOCK_MASK = (1 << BLOCK_BITS) - 1L;
  // 256 KB pages stay below G1's humongous object size for every heap region size, and are small enough that the last
  // partially filled page of each writer doesn't matter.
  private static final int PAGE_BITS = 18;
  private static final int PAGE_SIZE = 1 << PAGE_BITS;
  // 2 MB of decoded values per reader: enough to keep the blocks of the nodes nearby ways share.
  private static final int MAX_CACHE_SLOTS = 4096;
  // Every pass 2 thread has a reader, so on small heaps cap each reader's cache at 1/256 of the heap (full size from
  // 1 GB). Fewer slots make reads slower (MA: 32 ns per lookup with 4096 slots, 39 with 1024), but on heaps that small
  // the memory matters more.
  private static final int CACHE_SLOT_BYTES = (1 << BLOCK_BITS) * Long.BYTES;
  private static final long CACHE_FRACTION_OF_HEAP = 256;
  private final PageStore pageStore;
  private final AtomicInteger nextPageNumber = new AtomicInteger();
  private List<Range> ranges = new ArrayList<>();
  private long blocks = 0;
  @SuppressWarnings("java:S3077") // immutable once published
  private volatile Directory directory;

  CompactLongLongMap(PageStore pageStore) {
    this.pageStore = pageStore;
  }

  /** Returns the bit for {@code key} in its block's mask of present keys. */
  private static long keyBit(long key) {
    return 1L << (key & BLOCK_MASK);
  }

  /** Returns the smallest key present in {@code block}. */
  private static long firstKeyIn(long block, long presentMask) {
    return (block << BLOCK_BITS) | Long.numberOfTrailingZeros(presentMask);
  }

  /** Returns the largest key present in {@code block}. */
  private static long lastKeyIn(long block, long presentMask) {
    return (block << BLOCK_BITS) | (63 - Long.numberOfLeadingZeros(presentMask));
  }

  private static long blockValue(long key, long presentMask, long[] values, int offset) {
    long bit = keyBit(key);
    return (presentMask & bit) == 0 ? MISSING_VALUE : values[offset + Long.bitCount(presentMask & (bit - 1))];
  }

  @Override
  public LongLongMap.Writer newWriter() {
    return new Writer();
  }

  @Override
  public Reader newReader() {
    return new CachingReader(directory());
  }

  /** Decodes the key's whole block on every call, so use {@link #newReader()} for many lookups. */
  @Override
  public long get(long key) {
    return directory().get(key);
  }

  @Override
  public long diskUsageBytes() {
    return pageStore.diskUsageBytes();
  }

  @Override
  public long estimateMemoryUsageBytes() {
    var sealed = directory;
    return pageStore.estimateMemoryUsageBytes() + (sealed == null ? 0 : sealed.estimateMemoryUsageBytes());
  }

  @Override
  public void close() throws IOException {
    pageStore.close();
  }

  private Directory directory() {
    var result = directory;
    if (result == null) {
      synchronized (this) {
        result = directory;
        if (result == null) {
          result = directory = new Directory(pageStore.pages(), ranges, blocks);
          ranges = null;
        }
      }
    }
    return result;
  }

  /** The keys one range holds and where to find it, the unit the directory indexes. */
  private record Range(long firstKey, long lastKey, long reference) {

    static final int TABLE_ENTRY_BYTES = 4;
    static final int MAX_SPAN = 0xFFFF;
    private static final int BLOCKS_BITS = 12;
    static final int MAX_BLOCKS = 1 << BLOCKS_BITS;
    private static final VarHandle SHORT_LE =
      MethodHandles.byteArrayViewVarHandle(short[].class, ByteOrder.LITTLE_ENDIAN);
    private static final ValueLayout.OfShort SHORT =
      ValueLayout.JAVA_SHORT_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN);

    Range(long firstKey, long lastKey, int pageNumber, int tablePosition, int blocks) {
      this(firstKey, lastKey, (((long) pageNumber << PAGE_BITS | tablePosition) << BLOCKS_BITS) | (blocks - 1));
    }

    private static int pageNumber(long reference) {
      return (int) (reference >>> (BLOCKS_BITS + PAGE_BITS));
    }

    private static long tablePosition(long reference) {
      return (reference >>> BLOCKS_BITS) & (PAGE_SIZE - 1);
    }

    private static int numBlocks(long reference) {
      return (int) (reference & (MAX_BLOCKS - 1)) + 1;
    }

    static void writeTableEntry(byte[] page, int entryPosition, int blockNumber, int bytesBeforeTable) {
      SHORT_LE.set(page, entryPosition, (short) blockNumber);
      SHORT_LE.set(page, entryPosition + 2, (short) bytesBeforeTable);
    }

    /**
     * Returns the position in {@code page} of the range's block number {@code target} (relative to its first block), or
     * -1 if the range doesn't have it.
     */
    static long blockPosition(MemorySegment page, long reference, int target) {
      long tablePosition = tablePosition(reference);
      int numBlocks = numBlocks(reference);
      // ranges of densely packed ids have every block, so block i is entry i
      int entry = target < numBlocks && blockNumber(page, tablePosition, target) == target ? target :
        binarySearch(page, tablePosition, numBlocks, target);
      if (entry < 0) {
        return -1;
      }
      long entryPosition = tablePosition + (long) TABLE_ENTRY_BYTES * entry;
      return tablePosition - Short.toUnsignedInt(page.get(SHORT, entryPosition + 2));
    }

    private static int blockNumber(MemorySegment page, long tablePosition, int entry) {
      return Short.toUnsignedInt(page.get(SHORT, tablePosition + (long) TABLE_ENTRY_BYTES * entry));
    }

    /** Returns the table entry for block number {@code target}, or -1 if there is none. */
    private static int binarySearch(MemorySegment page, long tablePosition, int numBlocks, int target) {
      int low = 0;
      int high = numBlocks - 1;
      while (low <= high) {
        int mid = (low + high) >>> 1;
        int blockNumber = blockNumber(page, tablePosition, mid);
        if (blockNumber < target) {
          low = mid + 1;
        } else if (blockNumber > target) {
          high = mid - 1;
        } else {
          return mid;
        }
      }
      return -1;
    }
  }

  /** Everything readers need, built once all writers are closed. */
  private static final class Directory {
    private final MemorySegment[] pages;
    // First key, last key and reference of each range, sorted by key. They sit side by side in a long[] instead of a
    // Range[] so a lookup touches one cache line instead of following a pointer to each range it checks.
    private final long[] ranges;
    private final int numRanges;
    // Ranges whose first key is in bucket b (firstKey >>> bucketShift == b) start at bucketStarts[b]. Sized to about
    // one range per bucket, so finding a range is one lookup and a short search instead of a binary search over all
    // ranges.
    private final int bucketShift;
    private final int[] bucketStarts;
    private final int cacheSlots;

    Directory(MemorySegment[] pages, List<Range> unsortedRanges, long blocks) {
      this.pages = pages;
      unsortedRanges.sort(Comparator.comparingLong(Range::firstKey));
      numRanges = unsortedRanges.size();
      ranges = new long[numRanges * 3];
      for (int i = 0; i < numRanges; i++) {
        var range = unsortedRanges.get(i);
        if (i > 0 && range.firstKey <= lastKey(i - 1)) {
          throw new IllegalStateException(
            "Nodes must be sorted ascending by ID, writers wrote overlapping ids " + firstKey(i - 1) + "-" +
              lastKey(i - 1) + " and " + range.firstKey + "-" + range.lastKey);
        }
        ranges[i * 3] = range.firstKey;
        ranges[i * 3 + 1] = range.lastKey;
        ranges[i * 3 + 2] = range.reference;
      }
      long maxKey = numRanges == 0 ? 0 : lastKey(numRanges - 1);
      bucketShift = computeBucketShift(maxKey);
      int numBuckets = (int) (maxKey >>> bucketShift) + 1;
      bucketStarts = new int[numBuckets + 1];
      int range = 0;
      for (int bucket = 0; bucket <= numBuckets; bucket++) {
        while (range < numRanges && (firstKey(range) >>> bucketShift) < bucket) {
          range++;
        }
        bucketStarts[bucket] = range;
      }
      long slotsForBlocks = Long.highestOneBit(Math.max(1, blocks) * 2 - 1);
      long slotsBasedOnAvailableMemory = Long.highestOneBit(
        Math.max(1, ProcessInfo.getMaxMemoryBytes() / CACHE_FRACTION_OF_HEAP / CACHE_SLOT_BYTES));
      cacheSlots = (int) Math.min(MAX_CACHE_SLOTS, Math.min(slotsForBlocks, slotsBasedOnAvailableMemory));
    }

    private int computeBucketShift(long maxKey) {
      int shift = 0;
      while ((maxKey >>> shift) > numRanges) {
        shift++;
      }
      return shift;
    }

    private long firstKey(int range) {
      return ranges[range * 3];
    }

    private long lastKey(int range) {
      return ranges[range * 3 + 1];
    }

    long estimateMemoryUsageBytes() {
      return MemoryEstimator.estimateLongArraySize(ranges.length) +
        MemoryEstimator.estimateIntArraySize(bucketStarts.length) +
        MemoryEstimator.estimateObjectArraySize(pages.length);
    }

    /** Returns the index of the range that includes {@code key}, or -1. */
    int findRange(long key) {
      if (numRanges == 0 || key < firstKey(0) || key > lastKey(numRanges - 1)) {
        return -1;
      }
      int bucket = (int) (key >>> bucketShift);
      // the last range with firstKey <= key is the one before this bucket's ranges or one of them
      int low = Math.max(0, bucketStarts[bucket] - 1);
      int high = bucketStarts[bucket + 1] - 1;
      while (low < high) {
        int mid = (low + high + 1) >>> 1;
        if (firstKey(mid) <= key) {
          low = mid;
        } else {
          high = mid - 1;
        }
      }
      return key <= lastKey(low) ? low : -1;
    }

    boolean rangeContains(int range, long key) {
      return firstKey(range) <= key && key <= lastKey(range);
    }

    /**
     * Decodes {@code block} from {@code range} into {@code out} at {@code outOffset} and returns its mask of present
     * keys (0 if the range doesn't have the block).
     */
    long decode(int range, long block, long[] out, int outOffset, CompactBlock.Decoder decoder) {
      long reference = ranges[range * 3 + 2];
      var page = pages[Range.pageNumber(reference)];
      int target = (int) (block - (firstKey(range) >>> BLOCK_BITS));
      long blockPosition = Range.blockPosition(page, reference, target);
      return blockPosition < 0 ? 0 : decoder.decode(page, blockPosition, out, outOffset);
    }

    // Decodes the key's whole block on every call, so use a CachingReader for many lookups.
    long get(long key) {
      int range = findRange(key);
      if (range < 0) {
        return MISSING_VALUE;
      }
      long[] values = new long[1 << BLOCK_BITS];
      long presentMask = decode(range, key >>> BLOCK_BITS, values, 0, new CompactBlock.Decoder());
      return blockValue(key, presentMask, values, 0);
    }
  }

  /**
   * Caches decoded blocks in a direct-mapped cache: block {@code n} goes in slot {@code n % slots}.
   * <p>
   * Each slot also remembers the range it was decoded from, since a block split between two ranges needs both.
   */
  private static final class CachingReader implements Reader {
    private final Directory directory;
    private final CompactBlock.Decoder decoder = new CompactBlock.Decoder();
    private final int slotMask;
    // Each slot holds the most recently decoded block whose number's low bits are the slot number.
    // alternate block ID and present bitmasks for each slot (2i: block ID, 2i+1: the block's present bitmask)
    private final long[] slotBlocksAndMasks;
    // slotRanges[i] contains the index of the range that slot i's block was decoded from
    private final int[] slotRanges;
    // slotValues[64*i + j] contains the j'th present value from slot i
    private final long[] slotValues;
    private int lastRange = -1;

    CachingReader(Directory directory) {
      this.directory = directory;
      int slots = directory.cacheSlots;
      slotMask = slots - 1;
      slotBlocksAndMasks = new long[slots * 2];
      for (int slot = 0; slot < slots; slot++) {
        slotBlocksAndMasks[slot * 2] = -1;
      }
      slotRanges = new int[slots];
      slotValues = new long[slots << BLOCK_BITS];
    }

    @Override
    public long get(long key) {
      long block = key >>> BLOCK_BITS;
      int slot = (int) block & slotMask;
      if (slotBlocksAndMasks[slot * 2] == block) {
        long presentMask = slotBlocksAndMasks[slot * 2 + 1];
        long bit = keyBit(key);
        if ((presentMask & bit) != 0) {
          return slotValues[(slot << BLOCK_BITS) + Long.bitCount(presentMask & (bit - 1))];
        }
      }
      return load(key, block, slot);
    }

    private long load(long key, long block, int slot) {
      // Consecutive lookups usually stay in the same range, so check it before searching the directory.
      int range = lastRange >= 0 && directory.rangeContains(lastRange, key) ? lastRange : directory.findRange(key);
      if (range < 0 || (slotBlocksAndMasks[slot * 2] == block && slotRanges[slot] == range)) {
        return MISSING_VALUE;
      }
      lastRange = range;
      int offset = slot << BLOCK_BITS;
      long presentMask = directory.decode(range, block, slotValues, offset, decoder);
      slotBlocksAndMasks[slot * 2] = block;
      slotBlocksAndMasks[slot * 2 + 1] = presentMask;
      slotRanges[slot] = range;
      return blockValue(key, presentMask, slotValues, offset);
    }
  }

  // Contains local state for writing from a single thread (the current page and scratch arrays) and what it hands to
  // the map on close (the finished ranges).
  private final class Writer implements LongLongMap.Writer {
    private final List<Range> writtenRanges = new ArrayList<>();
    private final long[] values = new long[1 << BLOCK_BITS];
    // the page being filled
    private final byte[] page = new byte[PAGE_SIZE];
    // The open range's table entries so far: each block's number minus the range's first block number, and its
    // position in the page minus the range's start.
    private final char[] blockNumbersInRange = new char[Range.MAX_BLOCKS];
    private final char[] blockPositionsInRange = new char[Range.MAX_BLOCKS];
    private long writtenBlocks = 0;
    private int pageNumber = -1;
    private int pagePosition = 0;
    private Block openBlock;
    private boolean closed = false;

    @Override
    public BlockWriter newBlock() {
      // An open block's range has no table in the page yet, and the next block reuses the table arrays.
      if (openBlock != null) {
        openBlock.close();
      }
      openBlock = new Block();
      return openBlock;
    }

    @Override
    public void close() {
      if (openBlock != null) {
        openBlock.close();
        openBlock = null;
      }
      closed = true;
      finishPage();
      if (!writtenRanges.isEmpty()) {
        addRanges();
      }
    }

    private void addRanges() {
      synchronized (CompactLongLongMap.this) {
        checkNotSealed();
        ranges.addAll(writtenRanges);
        blocks += writtenBlocks;
      }
      writtenRanges.clear();
      writtenBlocks = 0;
    }

    private void checkNotSealed() {
      if (directory != null) {
        throw new IllegalStateException("Cannot write to the node map after reading from it");
      }
    }

    private void finishPage() {
      if (pageNumber >= 0) {
        checkNotSealed();
        pageStore.put(pageNumber, page, pagePosition + CompactBlock.PADDING);
        pageNumber = -1;
        pagePosition = 0;
      }
    }

    // Handles a single PBF node block (with ascending, uninterrupted node IDs)
    private final class Block implements BlockWriter {
      private long lastKey = -1;
      // the 64-key block being collected
      private long currentBlock = -1;
      private long presentMask = 0;
      private int valueCount = 0;
      // The open range: its blocks are already in the page, finishRange() appends its table.
      private int rangeBlocks = 0;
      private long rangeFirstKey;
      private long rangeLastKey;
      private long rangeFirstBlock;
      private int rangeStart;

      @Override
      public void put(long key, long value) {
        if (closed) {
          throw new IllegalStateException("Cannot write to a block after its writer was closed");
        }
        if (key <= lastKey) {
          throw new IllegalArgumentException("Nodes must be sorted ascending by ID, " + key + " came after " + lastKey);
        }
        long keyBlock = key >>> BLOCK_BITS;
        if (keyBlock != currentBlock) {
          writeBlock();
          currentBlock = keyBlock;
        }
        presentMask |= keyBit(key);
        values[valueCount++] = value;
        lastKey = key;
      }

      @Override
      public void close() {
        writeBlock();
        finishRange();
      }

      private void writeBlock() {
        if (valueCount == 0) {
          return;
        }
        if (rangeBlocks > 0 && !rangeHasRoomForBlock()) {
          finishRange();
        }
        if (!pageHasRoomForBlock()) {
          finishRange();
          finishPage();
        }
        if (rangeBlocks == 0) {
          startRange();
        }
        blockNumbersInRange[rangeBlocks] = (char) (currentBlock - rangeFirstBlock);
        blockPositionsInRange[rangeBlocks] = (char) (pagePosition - rangeStart);
        rangeBlocks++;
        pagePosition = CompactBlock.encode(page, pagePosition, presentMask, values);
        rangeLastKey = lastKeyIn(currentBlock, presentMask);
        presentMask = 0;
        valueCount = 0;
      }

      /** Returns whether the range's 16-bit table entries can still point to the current block. */
      private boolean rangeHasRoomForBlock() {
        return rangeBlocks < Range.MAX_BLOCKS &&
          currentBlock - rangeFirstBlock <= Range.MAX_SPAN &&
          pagePosition - rangeStart + CompactBlock.MAX_BYTES <= Range.MAX_SPAN;
      }

      /**
       * Returns whether the page has room for the current block, the range's table with it, and the decoding padding.
       */
      private boolean pageHasRoomForBlock() {
        int tableBytes = Range.TABLE_ENTRY_BYTES * (rangeBlocks + 1);
        return pagePosition + CompactBlock.MAX_BYTES + tableBytes + CompactBlock.PADDING <= PAGE_SIZE;
      }

      private void startRange() {
        if (pageNumber < 0) {
          // The range's reference holds its page number, so reserve one before the page is stored.
          pageNumber = nextPageNumber.getAndIncrement();
        }
        rangeFirstBlock = currentBlock;
        rangeFirstKey = firstKeyIn(currentBlock, presentMask);
        rangeStart = pagePosition;
      }

      private void finishRange() {
        if (rangeBlocks == 0) {
          return;
        }
        int tablePosition = pagePosition;
        int rangeLength = tablePosition - rangeStart;
        for (int i = 0; i < rangeBlocks; i++) {
          Range.writeTableEntry(page, pagePosition, blockNumbersInRange[i], rangeLength - blockPositionsInRange[i]);
          pagePosition += Range.TABLE_ENTRY_BYTES;
        }
        writtenRanges.add(new Range(rangeFirstKey, rangeLastKey, pageNumber, tablePosition, rangeBlocks));
        writtenBlocks += rangeBlocks;
        rangeBlocks = 0;
      }
    }
  }
}
