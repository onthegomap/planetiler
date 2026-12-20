package com.onthegomap.planetiler.util;

import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;

class AnonymousMemoryTest {

  @Test
  @EnabledOnOs(OS.LINUX)
  void reservesZeroFilledMemoryOnlyBackedWhereWritten() {
    // far more than the test JVM's heap or a CI machine's RAM, fine as long as only a few pages get written
    long size = 1L << 40;
    var region = AnonymousMemory.reserve(size);
    try {
      assertEquals(size, region.byteSize());
      assertEquals(0, region.get(JAVA_LONG, 0));
      region.set(JAVA_LONG, 0, 1);
      region.set(JAVA_LONG, size - 8, 2);
      assertEquals(1, region.get(JAVA_LONG, 0));
      assertEquals(2, region.get(JAVA_LONG, size - 8));
      assertEquals(0, region.get(JAVA_LONG, size / 2));
    } finally {
      AnonymousMemory.release(region);
    }
  }

  @Test
  @EnabledOnOs(OS.LINUX)
  void failsWhenTheSystemRefusesTheReservation() {
    // more address space than any 64-bit system has
    long size = Long.MAX_VALUE & -4096L;
    assertThrows(IllegalStateException.class, () -> AnonymousMemory.reserve(size));
  }

  @Test
  @EnabledOnOs(OS.LINUX)
  void availableOnLinux() {
    assertTrue(AnonymousMemory.isAvailable());
  }

  @Test
  void availabilityWorksOnAllPlatforms() {
    AnonymousMemory.isAvailable();
  }
}
