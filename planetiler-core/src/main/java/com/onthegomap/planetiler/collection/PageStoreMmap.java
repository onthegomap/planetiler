package com.onthegomap.planetiler.collection;

import com.onthegomap.planetiler.util.FileUtils;
import com.onthegomap.planetiler.util.Madvise;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

/** Pages in a temporary file, memory-mapped once for reading. */
final class PageStoreMmap implements PageStore {
  // Layout: one file with the pages back to back in the order put() stored them, not by page number, so writers
  // never wait for each other. locations lists each page's offset and length by page number, and pages() maps the
  // whole file once and slices it.

  private record Location(long offset, int length) {}

  private final Path path;
  private final boolean madvise;
  private final FileChannel channel;
  private final List<Location> locations = new ArrayList<>();
  private long fileSize = 0;
  private Arena arena;

  PageStoreMmap(Path path, boolean madvise) {
    this.path = path;
    this.madvise = madvise;
    FileUtils.createParentDirectories(path);
    try {
      channel = FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Override
  public void put(int pageNumber, byte[] page, int length) {
    long offset;
    synchronized (this) {
      offset = fileSize;
      fileSize += length;
      while (locations.size() <= pageNumber) {
        locations.add(null);
      }
      locations.set(pageNumber, new Location(offset, length));
    }
    // Positional writes are thread safe, so threads write their pages in parallel outside the lock.
    try {
      FileUtils.writeFully(channel, offset, page, 0, length);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Override
  public synchronized MemorySegment[] pages() {
    try {
      channel.close();
      MemorySegment[] result = new MemorySegment[locations.size()];
      if (fileSize > 0) {
        arena = Arena.ofShared();
        var file = FileUtils.mapReadOnly(path, arena);
        if (madvise) {
          Madvise.advise(file, Madvise.Advice.RANDOM);
        }
        for (int i = 0; i < result.length; i++) {
          var location = locations.get(i);
          if (location != null) {
            result[i] = file.asSlice(location.offset, location.length);
          }
        }
      }
      return result;
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Override
  public long diskUsageBytes() {
    return FileUtils.size(path);
  }

  @Override
  public synchronized void close() throws IOException {
    channel.close();
    if (arena != null) {
      arena.close();
      arena = null;
    }
    FileUtils.delete(path);
  }
}
