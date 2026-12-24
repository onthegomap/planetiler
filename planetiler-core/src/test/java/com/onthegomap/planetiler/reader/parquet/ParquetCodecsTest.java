package com.onthegomap.planetiler.reader.parquet;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.github.luben.zstd.Zstd;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.zip.GZIPOutputStream;
import net.jpountz.lz4.LZ4Factory;
import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.xerial.snappy.Snappy;

class ParquetCodecsTest {

  private static final byte[] DATA = "hello hello hello hello, compress me please".repeat(100)
    .getBytes(StandardCharsets.UTF_8);

  @ParameterizedTest
  @EnumSource(value = CompressionCodecName.class, names = {"LZO", "BROTLI"})
  void testUnsupportedCodec(CompressionCodecName codec) {
    assertThrows(UnsupportedOperationException.class, () -> ParquetCodecs.INSTANCE.getDecompressor(codec));
  }

  @ParameterizedTest
  @EnumSource(value = CompressionCodecName.class, names = {"LZO", "BROTLI"}, mode = EnumSource.Mode.EXCLUDE)
  void testDecompressBytesInput(CompressionCodecName codec) throws IOException {
    var decompressor = ParquetCodecs.INSTANCE.getDecompressor(codec);
    var compressed = BytesInput.from(compress(codec, DATA));
    assertArrayEquals(DATA, decompressor.decompress(compressed, DATA.length).toByteArray());
  }

  @ParameterizedTest
  @EnumSource(value = CompressionCodecName.class, names = {"LZO", "BROTLI"}, mode = EnumSource.Mode.EXCLUDE)
  void testDecompressByteBuffer(CompressionCodecName codec) throws IOException {
    var decompressor = ParquetCodecs.INSTANCE.getDecompressor(codec);
    byte[] compressed = compress(codec, DATA);
    // Surround the page with other bytes to check that only the requested range is read and written.
    var input = ByteBuffer.allocate(compressed.length + 10).position(3).put(compressed).position(3);
    var output = ByteBuffer.allocate(DATA.length + 10).position(5);
    decompressor.decompress(input, compressed.length, output, DATA.length);
    assertEquals(5 + DATA.length, output.position());
    assertArrayEquals(DATA, Arrays.copyOfRange(output.array(), 5, 5 + DATA.length));
  }

  @ParameterizedTest
  @EnumSource(value = CompressionCodecName.class, names = {"LZO", "BROTLI"}, mode = EnumSource.Mode.EXCLUDE)
  void testWrongUncompressedSize(CompressionCodecName codec) throws IOException {
    var decompressor = ParquetCodecs.INSTANCE.getDecompressor(codec);
    var compressed = BytesInput.from(compress(codec, DATA));
    int wrongSize = DATA.length + 1;
    assertThrows(IOException.class, () -> decompressor.decompress(compressed, wrongSize));
  }

  @Test
  void testLz4HadoopWithSeveralBlocksAndChunks() throws IOException {
    byte[] first = Arrays.copyOfRange(DATA, 0, 1000);
    byte[] second = Arrays.copyOfRange(DATA, 1000, 1500);
    byte[] third = Arrays.copyOfRange(DATA, 1500, DATA.length);
    var framed = ByteBuffer.allocate(DATA.length * 2);
    framed.putInt(first.length + second.length);
    putChunk(framed, first);
    putChunk(framed, second);
    framed.putInt(third.length);
    putChunk(framed, third);
    var compressed = BytesInput.from(Arrays.copyOf(framed.array(), framed.position()));

    var decompressor = ParquetCodecs.INSTANCE.getDecompressor(CompressionCodecName.LZ4);
    assertArrayEquals(DATA, decompressor.decompress(compressed, DATA.length).toByteArray());
  }

  @ParameterizedTest
  @EnumSource(value = CompressionCodecName.class, names = {"SNAPPY", "ZSTD", "LZ4_RAW", "GZIP", "LZ4"})
  void testTruncatedInput(CompressionCodecName codec) throws IOException {
    var decompressor = ParquetCodecs.INSTANCE.getDecompressor(codec);
    byte[] compressed = compress(codec, DATA);
    var truncated = BytesInput.from(Arrays.copyOf(compressed, compressed.length / 2));
    assertThrows(IOException.class, () -> decompressor.decompress(truncated, DATA.length));
  }

  private static void putChunk(ByteBuffer framed, byte[] data) {
    byte[] chunk = lz4(data);
    framed.putInt(chunk.length).put(chunk);
  }

  private static byte[] lz4(byte[] data) {
    return LZ4Factory.fastestInstance().fastCompressor().compress(data);
  }

  private static byte[] compress(CompressionCodecName codec, byte[] data) throws IOException {
    return switch (codec) {
      case UNCOMPRESSED -> data;
      case SNAPPY -> Snappy.compress(data);
      case ZSTD -> Zstd.compress(data);
      case LZ4_RAW -> lz4(data);
      case GZIP -> {
        var result = new ByteArrayOutputStream();
        try (var out = new GZIPOutputStream(result)) {
          out.write(data);
        }
        yield result.toByteArray();
      }
      case LZ4 -> {
        var framed = ByteBuffer.allocate(data.length * 2).putInt(data.length);
        putChunk(framed, data);
        yield Arrays.copyOf(framed.array(), framed.position());
      }
      case LZO, BROTLI -> throw new IllegalArgumentException(codec.name());
    };
  }
}
