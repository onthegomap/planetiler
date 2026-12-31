package com.onthegomap.planetiler.util;

import com.fulcrumgenomics.jlibdeflate.LibdeflateCompressor;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.zip.CRC32;
import java.util.zip.Deflater;
import java.util.zip.GZIPInputStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Utilities for compressing and decompressing gzip data in memory. */
public class Gzip {

  private static final Logger LOGGER = LoggerFactory.getLogger(Gzip.class);
  private static final int LEVEL = 6;
  @SuppressWarnings("java:S5164") // no need to call remove(), native memory is freed after the thread exits
  private static final ThreadLocal<Compressor> COMPRESSOR = ThreadLocal.withInitial(Gzip::createGzipCompressor);

  private Gzip() {}

  /**
   * Returns {@code in} compressed with gzip.
   * <p>
   * The same input always gives the same bytes on one machine, but platforms that libdeflate doesn't support compress
   * it to different bytes than the ones it does.
   */
  @SuppressWarnings({"java:S1130", "RedundantThrows"}) // callers may already catch the exception
  public static byte[] gzip(byte[] in) throws IOException {
    return COMPRESSOR.get().compress(in);
  }

  /** Returns the decompressed contents of {@code zipped}. */
  public static byte[] gunzip(byte[] zipped) throws IOException {
    try (var is = new GZIPInputStream(new ByteArrayInputStream(zipped))) {
      return is.readAllBytes();
    }
  }

  /** Returns a new libdeflate compressor, or a {@link JdkCompressor} if libdeflate doesn't work on this machine. */
  static Compressor createGzipCompressor() {
    return Libdeflate.WORKS ? new Libdeflate() : new JdkCompressor();
  }

  /** Uses {@link LibdeflateCompressor libdeflate} to compress inputs. */
  static class Libdeflate implements Compressor {

    private static final boolean WORKS = checkWorks();

    private final LibdeflateCompressor compressor = new LibdeflateCompressor(LEVEL);

    private static boolean checkWorks() {
      try (var compressor = new LibdeflateCompressor(LEVEL)) {
        compressor.gzipCompress(new byte[16]);
        return true;
      } catch (RuntimeException | LinkageError e) {
        LOGGER.warn("Using slower gzip compression because libdeflate does not work on this machine: {}",
          e.getMessage());
        return false;
      }
    }

    @Override
    public byte[] compress(byte[] in) {
      return compressor.gzipCompress(in);
    }

    @Override
    public void close() {
      compressor.close();
    }
  }

  /** Produces the same bytes as {@link java.util.zip.GZIPOutputStream} but reuses the {@link Deflater}. */
  static class JdkCompressor implements Compressor {

    private static final int HEADER_BYTES = 10;
    private static final int TRAILER_BYTES = 8;

    private final Deflater deflater = new Deflater(LEVEL, true);
    private final CRC32 crc = new CRC32();
    private byte[] buffer = new byte[1 << 16];

    @Override
    public byte[] compress(byte[] in) {
      deflater.reset();
      deflater.setInput(in);
      deflater.finish();
      int end = HEADER_BYTES;
      while (!deflater.finished()) {
        if (end + TRAILER_BYTES >= buffer.length) {
          buffer = Arrays.copyOf(buffer, buffer.length * 2);
        }
        end += deflater.deflate(buffer, end, buffer.length - end - TRAILER_BYTES);
      }
      crc.reset();
      crc.update(in);
      ByteBuffer.wrap(buffer).order(ByteOrder.LITTLE_ENDIAN)
        // magic number, deflate method, no flags, no modified time, unknown operating system
        .putInt(0x00088b1f).putInt(0).putShort((short) 0xff00)
        .position(end)
        .putInt((int) crc.getValue()).putInt(in.length);
      return Arrays.copyOf(buffer, end + TRAILER_BYTES);
    }

    @Override
    public void close() {
      deflater.close();
    }
  }
}
