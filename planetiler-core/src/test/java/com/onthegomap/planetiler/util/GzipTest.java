package com.onthegomap.planetiler.util;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.stream.IntStream;
import java.util.zip.GZIPOutputStream;
import org.junit.jupiter.api.Test;

class GzipTest {

  private static final List<byte[]> INPUTS = IntStream.of(1_000_000, 65_536, 65_535, 1_000, 1, 0)
    .boxed()
    .flatMap(size -> {
      byte[] random = new byte[size];
      new Random(size).nextBytes(random);
      byte[] text = "tile ".repeat(size / 5 + 1).substring(0, size).getBytes(UTF_8);
      return List.of(random, text, new byte[size]).stream();
    }).toList();

  @Test
  void testRoundTrip() throws IOException {
    String string = "abcdef";
    byte[] small = Gzip.gzip(string.getBytes(UTF_8));
    byte[] big = Gzip.gunzip(small);
    assertEquals(string, new String(big, UTF_8));
    assertFalse(Arrays.equals(small, big));
  }

  @Test
  void testReusedCompressorRoundTrips() throws IOException {
    var compressor = Gzip.createGzipCompressor();
    for (byte[] input : INPUTS) {
      byte[] compressed = Gzip.gzip(input);
      assertArrayEquals(input, Gzip.gunzip(compressed));
      assertArrayEquals(compressor.compress(input), compressed);
    }
  }

  @Test
  void testJdkCompressorMatchesGzipOutputStream() throws IOException {
    var compressor = new Gzip.JdkCompressor();
    for (byte[] input : INPUTS) {
      var expected = new ByteArrayOutputStream();
      try (var out = new GZIPOutputStream(expected)) {
        out.write(input);
      }
      assertArrayEquals(expected.toByteArray(), compressor.compress(input));
    }
  }
}
