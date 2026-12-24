package com.onthegomap.planetiler.reader.parquet;

import com.github.luben.zstd.Zstd;
import com.github.luben.zstd.ZstdException;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.zip.GZIPInputStream;
import net.jpountz.lz4.LZ4Exception;
import net.jpountz.lz4.LZ4Factory;
import net.jpountz.lz4.LZ4SafeDecompressor;
import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.compression.CompressionCodecFactory;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.xerial.snappy.Snappy;

/**
 * Decompresses parquet pages without parquet's default Hadoop-based codec factory.
 * <p>
 * Supports every codec except LZO and BROTLI.
 */
final class ParquetCodecs implements CompressionCodecFactory {

  static final ParquetCodecs INSTANCE = new ParquetCodecs();
  private static final LZ4SafeDecompressor LZ4 = LZ4Factory.fastestInstance().safeDecompressor();

  private ParquetCodecs() {}

  @Override
  public BytesInputDecompressor getDecompressor(CompressionCodecName codec) {
    return switch (codec) {
      case UNCOMPRESSED -> new PageDecompressor(ParquetCodecs::uncompressed);
      case SNAPPY -> new PageDecompressor(ParquetCodecs::snappy);
      case ZSTD -> new PageDecompressor(ParquetCodecs::zstd);
      case LZ4_RAW -> new PageDecompressor(ParquetCodecs::lz4Raw);
      case LZ4 -> new PageDecompressor(ParquetCodecs::lz4Hadoop);
      case GZIP -> new PageDecompressor(ParquetCodecs::gzip);
      case LZO, BROTLI -> throw new UnsupportedOperationException("Unsupported parquet compression codec: " + codec);
    };
  }

  @Override
  public BytesInputCompressor getCompressor(CompressionCodecName codec) {
    throw new UnsupportedOperationException("Planetiler does not write parquet files");
  }

  @Override
  public void release() {
    // Parquet calls this when closing each reader, and this instance is shared, so it must not release anything.
  }

  private interface PageDecoder {
    byte[] decode(byte[] input, int inputOffset, int compressedSize, int uncompressedSize) throws IOException;
  }

  private static byte[] uncompressed(byte[] input, int inputOffset, int compressedSize, int uncompressedSize)
    throws IOException {
    checkLength(compressedSize, uncompressedSize);
    return Arrays.copyOfRange(input, inputOffset, inputOffset + compressedSize);
  }

  private static byte[] snappy(byte[] input, int inputOffset, int compressedSize, int uncompressedSize)
    throws IOException {
    byte[] result = new byte[uncompressedSize];
    checkLength(Snappy.uncompress(input, inputOffset, compressedSize, result, 0), uncompressedSize);
    return result;
  }

  private static byte[] zstd(byte[] input, int inputOffset, int compressedSize, int uncompressedSize)
    throws IOException {
    byte[] result = new byte[uncompressedSize];
    try {
      checkLength(Zstd.decompressByteArray(result, 0, uncompressedSize, input, inputOffset, compressedSize),
        uncompressedSize);
    } catch (ZstdException e) {
      throw new IOException("Failed to decompress zstd parquet page", e);
    }
    return result;
  }

  private static byte[] lz4Raw(byte[] input, int inputOffset, int compressedSize, int uncompressedSize)
    throws IOException {
    byte[] result = new byte[uncompressedSize];
    try {
      checkLength(LZ4.decompress(input, inputOffset, compressedSize, result, 0, uncompressedSize), uncompressedSize);
    } catch (LZ4Exception e) {
      throw new IOException("Failed to decompress lz4 parquet page", e);
    }
    return result;
  }

  // The deprecated LZ4 codec uses Hadoop's block framing: each block is its big-endian uncompressed length, followed by
  // chunks of big-endian compressed length + raw LZ4 data until the block is filled. Even an empty block has a chunk.
  private static byte[] lz4Hadoop(byte[] input, int inputOffset, int compressedSize, int uncompressedSize)
    throws IOException {
    byte[] result = new byte[uncompressedSize];
    var in = ByteBuffer.wrap(input, inputOffset, compressedSize);
    int resultOffset = 0;
    try {
      while (in.hasRemaining()) {
        int blockEnd = resultOffset + in.getInt();
        if (blockEnd < resultOffset || blockEnd > uncompressedSize) {
          throw new IOException("Invalid lz4 block length in parquet page");
        }
        do {
          int chunkSize = in.getInt();
          if (chunkSize < 0 || chunkSize > in.remaining()) {
            throw new IOException("Invalid lz4 chunk length in parquet page");
          }
          resultOffset += LZ4.decompress(input, in.position(), chunkSize, result, resultOffset, blockEnd - resultOffset);
          in.position(in.position() + chunkSize);
        } while (resultOffset < blockEnd);
      }
    } catch (BufferUnderflowException | LZ4Exception e) {
      throw new IOException("Failed to decompress lz4 parquet page", e);
    }
    checkLength(resultOffset, uncompressedSize);
    return result;
  }

  private static byte[] gzip(byte[] input, int inputOffset, int compressedSize, int uncompressedSize)
    throws IOException {
    try (var in = new GZIPInputStream(new ByteArrayInputStream(input, inputOffset, compressedSize))) {
      byte[] result = new byte[uncompressedSize];
      checkLength(in.readNBytes(result, 0, uncompressedSize), uncompressedSize);
      return result;
    }
  }

  private static void checkLength(long actualSize, int expectedSize) throws IOException {
    if (actualSize != expectedSize) {
      throw new IOException("Parquet page decompressed to " + actualSize + " bytes, expected " + expectedSize);
    }
  }

  private record PageDecompressor(PageDecoder decoder) implements BytesInputDecompressor {

    @Override
    public BytesInput decompress(BytesInput bytes, int uncompressedSize) throws IOException {
      ByteBuffer input = bytes.toByteBuffer();
      return BytesInput.from(decode(input, input.remaining(), uncompressedSize));
    }

    @Override
    public void decompress(ByteBuffer input, int compressedSize, ByteBuffer output, int uncompressedSize)
      throws IOException {
      output.put(decode(input, compressedSize, uncompressedSize));
    }

    // Parquet hands over pages as slices of the heap buffer holding the whole column chunk, so decode straight from
    // its backing array instead of copying each compressed page out first.
    private byte[] decode(ByteBuffer input, int compressedSize, int uncompressedSize) throws IOException {
      if (input.hasArray()) {
        return decoder.decode(input.array(), input.arrayOffset() + input.position(), compressedSize, uncompressedSize);
      }
      byte[] compressed = new byte[compressedSize];
      input.get(input.position(), compressed);
      return decoder.decode(compressed, 0, compressedSize, uncompressedSize);
    }

    @Override
    public void release() {
      // Each page gets its own arrays and the native decoders hold no state, so there is nothing to release.
    }
  }
}
