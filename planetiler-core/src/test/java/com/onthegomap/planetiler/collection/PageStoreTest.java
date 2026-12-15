package com.onthegomap.planetiler.collection;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

abstract class PageStoreTest {

  @TempDir
  Path tempDir;

  protected abstract Storage storage();

  private PageStore create() {
    return PageStore.create(storage(), new Storage.Params(tempDir.resolve("pages"), true));
  }

  private static byte[] bytes(int length, int seed) {
    byte[] result = new byte[length + 5];
    for (int i = 0; i < result.length; i++) {
      result[i] = (byte) (seed + i);
    }
    return result;
  }

  @Test
  void pagesInAnyOrder() throws IOException {
    try (var store = create()) {
      store.put(2, bytes(3, 20), 3);
      store.put(0, bytes(100, 0), 100);
      store.put(4, bytes(1, 40), 1);
      MemorySegment[] pages = store.pages();
      assertEquals(5, pages.length);
      assertArrayEquals(Arrays.copyOf(bytes(100, 0), 100), pages[0].toArray(ValueLayout.JAVA_BYTE));
      assertNull(pages[1]);
      assertArrayEquals(Arrays.copyOf(bytes(3, 20), 3), pages[2].toArray(ValueLayout.JAVA_BYTE));
      assertNull(pages[3]);
      assertArrayEquals(new byte[]{40}, pages[4].toArray(ValueLayout.JAVA_BYTE));
      assertEquals(storage() == Storage.MMAP ? 104 : 0, store.diskUsageBytes());
    }
  }

  @Test
  void empty() throws IOException {
    try (var store = create()) {
      assertEquals(0, store.pages().length);
    }
  }

  @Test
  void closeDeletesFile() throws IOException {
    var store = create();
    store.put(0, bytes(10, 0), 10);
    store.pages();
    store.close();
    assertFalse(Files.exists(tempDir.resolve("pages")));
  }

  static class RamTest extends PageStoreTest {
    @Override
    protected Storage storage() {
      return Storage.RAM;
    }
  }

  static class DirectTest extends PageStoreTest {
    @Override
    protected Storage storage() {
      return Storage.DIRECT;
    }
  }

  static class MmapTest extends PageStoreTest {
    @Override
    protected Storage storage() {
      return Storage.MMAP;
    }
  }
}
