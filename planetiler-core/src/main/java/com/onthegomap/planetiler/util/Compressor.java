package com.onthegomap.planetiler.util;

import com.onthegomap.planetiler.archive.TileCompression;
import java.io.Closeable;
import java.io.IOException;
import net.jcip.annotations.NotThreadSafe;

/**
 * A reusable compressor that compresses a {@code byte[]} to another {@code byte[]}. Not thread-safe: each thread needs
 * its own instance, and closes it when done.
 */
@NotThreadSafe
public interface Compressor extends Closeable {

  /** Returns the compressed contents of {@code in}. */
  byte[] compress(byte[] in) throws IOException;

  /**
   * Returns a new compressor for {@code compression}, which returns its input as is for {@link TileCompression#NONE}.
   *
   * @throws IllegalArgumentException if {@code compression} is {@link TileCompression#UNKNOWN}
   */
  static Compressor create(TileCompression compression) {
    return switch (compression) {
      case GZIP -> Gzip.createGzipCompressor();
      case NONE -> in -> in;
      case UNKNOWN -> throw new IllegalArgumentException("cannot compress \"UNKNOWN\"");
    };
  }

  @Override
  default void close() throws IOException {
    // do nothing by default
  }
}
