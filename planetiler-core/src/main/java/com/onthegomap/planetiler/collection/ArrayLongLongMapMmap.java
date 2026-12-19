package com.onthegomap.planetiler.collection;

import static java.nio.file.StandardOpenOption.CREATE;
import static java.nio.file.StandardOpenOption.WRITE;

import com.carrotsearch.hppc.LongArrayList;
import com.onthegomap.planetiler.util.FileUtils;
import com.onthegomap.planetiler.util.Madvise;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.Arrays;

/**
 * A map from {@code long} keys to {@code long} values stored in a file on disk at offset {@code key * 8}, then
 * memory-mapped for reads.
 * <p>
 * Each block's keys must be ascending, and must not interleave with any other block's keys.
 */
class ArrayLongLongMapMmap implements LongLongMap {
  // File layout: a single file with the value for key k at byte offset k * 8, in native byte order, and 0 for missing
  // keys.
  //
  // On write, each OsmReader thread has a Writer with a 1 MB "window" that collects values before they go to the file,
  // and starts a BlockWriter for each PBF node block, which contains a contiguous, ascending set of node IDs. The
  // window is flushed to the file when it is full and when the block ends, so a flush never covers keys from another
  // block.
  //
  // On read, OsmReader passes the node IDs that the ways in a PBF block need to Reader.willNeed, which gives the OS a
  // WILLNEED hint for each run of pages they are on, so it can read them in the background before they are needed.

  private static final ValueLayout.OfLong LONG = ValueLayout.JAVA_LONG_UNALIGNED;
  // 1 MB per writer: big enough that a block of densely numbered nodes is one write, small enough to not matter per
  // thread.
  private static final int DEFAULT_WINDOW_KEYS = 1 << 17;
  // The file grows 1 GB at a time. It stays sparse, so the space only gets used once values are written there.
  private static final long FILE_GROWTH_BYTES = 1L << 30;

  private final Path path;
  private final boolean madvise;
  private final int maxKeysPerWindow;
  private final FileChannel writeChannel;
  // A best-effort record of recently hinted pages, shared by all readers, so the same page doesn't get a system call
  // over and over.
  // recentHintPages[page % length] = page. A lost or stale entry only costs one extra or one missing hint.
  private final long[] recentHintPages = new long[1 << 16];
  private long fileSize = 0;
  private Arena readArena;
  private MemorySegment file;
  private volatile boolean initialized = false;
  private final Object growFileLock = new Object();

  ArrayLongLongMapMmap(Path path, boolean madvise) {
    this(path, DEFAULT_WINDOW_KEYS, madvise);
  }

  ArrayLongLongMapMmap(Path path, int maxKeysPerWindow, boolean madvise) {
    this.path = path;
    this.madvise = madvise;
    this.maxKeysPerWindow = maxKeysPerWindow;
    Arrays.fill(recentHintPages, -1);
    try {
      writeChannel = FileChannel.open(path, WRITE, CREATE);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Override
  public LongLongMap.Writer newWriter() {
    return new Writer();
  }

  private void initOnce() {
    if (!initialized) {
      synchronized (this) {
        if (!initialized) {
          try {
            writeChannel.close();
            readArena = Arena.ofShared();
            file = FileUtils.mapReadOnly(path, readArena);
          } catch (IOException e) {
            throw new UncheckedIOException(e);
          }
          if (madvise) {
            Madvise.advise(file, Madvise.Advice.RANDOM);
          }
          initialized = true;
        }
      }
    }
  }

  @Override
  public long get(long key) {
    initOnce();
    return get(file, key);
  }

  @Override
  public boolean prefetches() {
    return madvise && Madvise.pageSize() > 0;
  }

  @Override
  public Reader newReader() {
    initOnce();
    return new MmapReader(file);
  }

  private static long get(MemorySegment file, long key) {
    long byteOffset = key << 3;
    if (byteOffset >= file.byteSize()) {
      return LongLongMap.MISSING_VALUE;
    }
    long result = file.get(LONG, byteOffset);
    return result == 0 ? LongLongMap.MISSING_VALUE : result;
  }

  @Override
  public long diskUsageBytes() {
    return FileUtils.size(path);
  }

  @Override
  public synchronized void close() throws IOException {
    if (readArena != null) {
      readArena.close();
      readArena = null;
    }
    writeChannel.close();
    FileUtils.delete(path);
  }

  private class MmapReader implements Reader {
    private final MemorySegment mapped;
    private final long pageBytes = Madvise.pageSize();
    private long[] pages = new long[0];

    MmapReader(MemorySegment mapped) {
      this.mapped = mapped;
    }

    @Override
    public long get(long key) {
      return ArrayLongLongMapMmap.get(mapped, key);
    }

    @Override
    public void willNeed(LongArrayList keys) {
      if (!prefetches()) {
        return;
      }
      if (pages.length < keys.size()) {
        pages = new long[keys.size()];
      }
      long numPages = Math.ceilDiv(mapped.byteSize(), pageBytes);
      int numHintPages = 0;
      long prev = -1;
      for (int i = 0; i < keys.size(); i++) {
        long page = (keys.get(i) << 3) / pageBytes;
        if (page != prev && page < numPages) {
          pages[numHintPages++] = prev = page;
        }
      }
      Arrays.sort(pages, 0, numHintPages);
      long runStart = -1;
      long runEnd = -1;
      for (int i = 0; i < numHintPages; i++) {
        long page = pages[i];
        if (page >= runEnd && !checkIfRecentlyHinted(page)) {
          if (page != runEnd) {
            // end of a run of pages we'll need, make the hint now
            hint(runStart, runEnd);
            runStart = page;
          }
          runEnd = page + 1;
        }
      }
      hint(runStart, runEnd);
    }

    // Also records the page as hinted.
    private boolean checkIfRecentlyHinted(long page) {
      int hash = (int) page & (recentHintPages.length - 1);
      if (recentHintPages[hash] == page) {
        return true;
      }
      recentHintPages[hash] = page;
      return false;
    }

    private void hint(long startPage, long endPage) {
      if (startPage >= 0) {
        long offset = startPage * pageBytes;
        long length = Math.min(mapped.byteSize(), endPage * pageBytes) - offset;
        Madvise.advise(mapped.asSlice(offset, length), Madvise.Advice.WILLNEED);
      }
    }
  }

  // Holds the window buffer, reused by each block this thread writes.
  private class Writer implements LongLongMap.Writer {
    private Arena windowArena;
    private MemorySegment window;
    private Block openBlock;
    private boolean closed = false;

    @Override
    public BlockWriter newBlock() {
      // The window is shared, so an open block must be flushed before the next one uses it.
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
      // Pass 1 closes each writer twice (when its worker finishes nodes, then at the end), and an arena only once.
      if (windowArena != null) {
        windowArena.close();
        windowArena = null;
        window = null;
      }
    }

    // Fills the writer's window with values starting at windowStartKey, and writes the touched part to the file when
    // the next key is past the window and when the block ends.
    private final class Block implements BlockWriter {
      private long windowStartKey = -1;
      private long lastKey = -1;

      @Override
      public void put(long key, long value) {
        if (closed) {
          throw new IllegalStateException("Cannot write to a block after its writer was closed");
        }
        if (key <= lastKey) {
          throw new IllegalArgumentException("Keys must be ascending, " + key + " came after " + lastKey);
        }
        if (window == null) {
          // Allocated on the first key, so threads that get no nodes cost nothing. Off-heap, so FileChannel.write
          // doesn't copy it into a temporary direct buffer. Confined, since a writer is used and closed by one thread.
          windowArena = Arena.ofConfined();
          window = windowArena.allocate((long) maxKeysPerWindow << 3);
        }
        if (windowStartKey < 0 || key - windowStartKey >= maxKeysPerWindow) {
          flush();
          windowStartKey = key;
        }
        window.set(LONG, (key - windowStartKey) << 3, value);
        lastKey = key;
      }

      @Override
      public void close() {
        flush();
      }

      private void flush() {
        if (windowStartKey < 0) {
          return;
        }
        long length = (lastKey - windowStartKey + 1) << 3;
        MemorySegment touched = window.asSlice(0, length);
        long positionInFile = windowStartKey << 3;
        try {
          growFileTo(positionInFile + length);
          FileUtils.writeFully(writeChannel, positionInFile, touched.asByteBuffer());
        } catch (IOException e) {
          throw new UncheckedIOException(e);
        }
        touched.fill((byte) 0);
        windowStartKey = -1;
      }

      // One lock for all writers, so two writers never both extend the file and one's 1-byte write can't land on
      // values another already wrote.
      private void growFileTo(long end) throws IOException {
        synchronized (growFileLock) {
          if (end > fileSize) {
            long newSize = (end / FILE_GROWTH_BYTES + 1) * FILE_GROWTH_BYTES;
            writeChannel.write(ByteBuffer.allocate(1), newSize - 1);
            fileSize = newSize;
          }
        }
      }
    }
  }
}
