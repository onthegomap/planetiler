package com.onthegomap.planetiler.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class MadviseTest {
  @TempDir
  Path dir;

  @ParameterizedTest
  @EnumSource(Madvise.Advice.class)
  @EnabledOnOs({OS.LINUX, OS.MAC})
  void testAdviseMappedFile(Madvise.Advice advice) throws IOException {
    assertTrue(Madvise.isAvailable());
    Path file = dir.resolve("file");
    Files.writeString(file, "test");
    try (var arena = Arena.ofShared()) {
      var mapped = FileUtils.mapReadOnly(file, arena);
      assertTrue(Madvise.advise(mapped, advice));
      // an unaligned slice gets extended back to the start of its page
      assertTrue(Madvise.advise(mapped.asSlice(1, 2), advice));
      assertEquals("test", new String(mapped.toArray(ValueLayout.JAVA_BYTE), StandardCharsets.UTF_8));
    }
  }

  @Test
  @EnabledOnOs(OS.WINDOWS)
  void testAdviseIsNoOpOnWindows() throws IOException {
    assertFalse(Madvise.isAvailable());
    Path file = dir.resolve("file");
    Files.writeString(file, "test");
    try (var arena = Arena.ofShared()) {
      assertFalse(Madvise.advise(FileUtils.mapReadOnly(file, arena), Madvise.Advice.RANDOM));
    }
  }

  @Test
  void testAdviseEmptySegment() {
    assertFalse(Madvise.advise(MemorySegment.NULL, Madvise.Advice.RANDOM));
  }
}
