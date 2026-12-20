package com.onthegomap.planetiler.util;

import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.invoke.MethodHandle;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Large sparse zero-filled memory regions outside the JVM heap, backed by transparent huge pages, only if platform
 * supports it (linux).
 * <p>
 * Unlike {@link java.nio.ByteBuffer#allocateDirect(int)} or an {@link java.lang.foreign.Arena}, the kernel only backs
 * the pages that get written, so a region can be reserved much larger than it will end up using, at no cost for the
 * untouched part. It doesn't count against {@code -XX:MaxDirectMemorySize}.
 * <p>
 * Only available on Linux when the JVM allows native access ({@code --enable-native-access=ALL-UNNAMED}, set in the
 * planetiler jar's manifest). Check {@link #isAvailable()} first.
 *
 * @see <a href="https://man7.org/linux/man-pages/man2/mmap.2.html">mmap(2)</a>
 */
public final class AnonymousMemory {
  private static final Logger LOGGER = LoggerFactory.getLogger(AnonymousMemory.class);
  private static final int PROT_READ_WRITE = 0x1 | 0x2;
  private static final int MAP_PRIVATE_ANONYMOUS_NORESERVE = 0x02 | 0x20 | 0x4000;
  private static final int MADV_HUGEPAGE = 14;
  private static final Native NATIVE = Native.load();

  private AnonymousMemory() {}

  private record Native(MethodHandle mmap, MethodHandle munmap, MethodHandle madvise) {
    static Native load() {
      try {
        var linker = Linker.nativeLinker();
        var libc = linker.defaultLookup();
        var result = new Native(
          linker.downcallHandle(
            libc.findOrThrow("mmap"),
            FunctionDescriptor.of(ADDRESS, ADDRESS, JAVA_LONG, JAVA_INT, JAVA_INT, JAVA_INT, JAVA_LONG)),
          linker.downcallHandle(
            libc.findOrThrow("munmap"),
            FunctionDescriptor.of(JAVA_INT, ADDRESS, JAVA_LONG)),
          linker.downcallHandle(
            libc.findOrThrow("madvise"),
            FunctionDescriptor.of(JAVA_INT, ADDRESS, JAVA_LONG, JAVA_INT)));
        result.release(result.reserve(1 << 20));
        return result;
      } catch (Throwable e) { // NOSONAR - no mmap (Windows), not Linux, or native access denied
        LOGGER.debug("Anonymous memory not available", e);
        return null;
      }
    }

    MemorySegment reserve(long bytes) throws Throwable {
      var address = (MemorySegment) mmap.invokeExact(
        MemorySegment.NULL,
        bytes,
        PROT_READ_WRITE,
        MAP_PRIVATE_ANONYMOUS_NORESERVE,
        -1,
        0L);
      if (address.address() == -1L) {
        throw new IllegalStateException("Failed to reserve " + Format.defaultInstance().storage(bytes) + " of memory");
      }
      var region = address.reinterpret(bytes);
      if ((int) madvise.invokeExact(region, bytes, MADV_HUGEPAGE) != 0) {
        LOGGER.debug("madvise(MADV_HUGEPAGE) failed, using regular pages");
      }
      return region;
    }

    void release(MemorySegment region) throws Throwable {
      if ((int) munmap.invokeExact(region, region.byteSize()) != 0 && LOGGER.isWarnEnabled()) {
        LOGGER.warn("Failed to release {} of memory", Format.defaultInstance().storage(region.byteSize()));
      }
    }
  }

  /** Returns {@code true} if {@link #reserve(long)} can be used on this system. */
  public static boolean isAvailable() {
    return NATIVE != null;
  }

  /**
   * Reserves {@code bytes} of zero-filled memory that the kernel only backs once it gets written, in transparent huge
   * pages where the system allows them.
   *
   * @return the region, which must be released with {@link #release(MemorySegment)}
   * @throws IllegalStateException if this system doesn't support it ({@link #isAvailable()}) or the reservation fails
   */
  public static MemorySegment reserve(long bytes) {
    if (NATIVE == null) {
      throw new IllegalStateException("Anonymous memory is only available on Linux");
    }
    try {
      return NATIVE.reserve(bytes);
    } catch (RuntimeException e) {
      throw e;
    } catch (Throwable e) { // NOSONAR - invokeExact declares Throwable
      throw new IllegalStateException("Failed to reserve memory", e);
    }
  }

  /** Returns a region from {@link #reserve(long)} to the kernel. */
  public static void release(MemorySegment region) {
    try {
      NATIVE.release(region);
    } catch (Throwable e) { // NOSONAR - invokeExact declares Throwable, freeing memory must not fail a run
      LOGGER.warn("Failed to release memory", e);
    }
  }
}
