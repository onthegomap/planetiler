package com.onthegomap.planetiler.collection;

import com.onthegomap.planetiler.util.FileUtils;
import com.onthegomap.planetiler.util.Madvise;
import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * An array of primitives backed by memory-mapped file.
 */
abstract class AppendStoreMmap implements AppendStore {

  // Match DataOutputStream which writes big-endian.
  private static final ValueLayout.OfInt INT = ValueLayout.JAVA_INT_UNALIGNED.withOrder(ByteOrder.BIG_ENDIAN);
  private static final ValueLayout.OfLong LONG = ValueLayout.JAVA_LONG_UNALIGNED.withOrder(ByteOrder.BIG_ENDIAN);

  // writes are done using a BufferedOutputStream
  final DataOutputStream outputStream;
  private final Path path;
  private final boolean madvise;
  long outIdx = 0;
  @SuppressWarnings("java:S3077")
  private volatile MemorySegment file;
  private Arena arena;

  AppendStoreMmap(Path path, boolean madvise) {
    FileUtils.createParentDirectories(path);
    this.madvise = madvise;
    this.path = path;
    try {
      this.outputStream = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(path), 50_000));
    } catch (IOException e) {
      throw new IllegalStateException("Could not create SequentialWriteRandomReadFile output stream", e);
    }
  }

  MemorySegment file() {
    if (file == null) {
      synchronized (this) {
        if (file == null) {
          try {
            // prepare the memory mapped file: stop writing, start reading
            outputStream.close();
            arena = Arena.ofShared();
            var mapped = FileUtils.mapReadOnly(path, arena);
            if (madvise) {
              Madvise.advise(mapped, Madvise.Advice.RANDOM);
            }
            file = mapped;
          } catch (IOException e) {
            throw new UncheckedIOException(e);
          }
        }
      }
    }
    return file;
  }

  @Override
  public void close() throws IOException {
    outputStream.close();
    synchronized (this) {
      if (arena != null) {
        arena.close();
        arena = null;
      }
    }
  }

  @Override
  public long diskUsageBytes() {
    return FileUtils.size(path);
  }

  static class Ints extends AppendStoreMmap implements AppendStore.Ints {

    Ints(Storage.Params params) {
      this(params.path(), params.madvise());
    }

    Ints(Path path, boolean madvise) {
      super(path, madvise);
    }

    @Override
    public void appendInt(int value) {
      try {
        outputStream.writeInt(value);
        outIdx += 4;
      } catch (IOException e) {
        throw new IllegalStateException("Error writing int", e);
      }
    }

    @Override
    public int getInt(long index) {
      checkIndexInBounds(index);
      return file().get(INT, index << 2);
    }

    @Override
    public long size() {
      return outIdx >>> 2;
    }
  }

  static class Longs extends AppendStoreMmap implements AppendStore.Longs {

    Longs(Storage.Params params) {
      this(params.path(), params.madvise());
    }

    Longs(Path path, boolean madvise) {
      super(path, madvise);
    }

    @Override
    public void appendLong(long value) {
      try {
        outputStream.writeLong(value);
        outIdx += 8;
      } catch (IOException e) {
        throw new IllegalStateException("Error writing long", e);
      }
    }

    @Override
    public long getLong(long index) {
      checkIndexInBounds(index);
      return file().get(LONG, index << 3);
    }

    @Override
    public long size() {
      return outIdx >>> 3;
    }
  }
}
