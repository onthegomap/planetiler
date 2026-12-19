package com.onthegomap.planetiler.util;

import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.invoke.MethodHandle;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Hints to the operating system about how memory-mapped files will be read, through {@code posix_madvise}.
 * <p>
 * Calls into the C library, so it only does something on systems that have {@code posix_madvise} (Linux and macOS, not
 * Windows) and when the JVM allows native access ({@code --enable-native-access=ALL-UNNAMED}, set in the planetiler
 * jar's manifest). Elsewhere every call is a no-op.
 *
 * @see <a href="https://man7.org/linux/man-pages/man3/posix_madvise.3.html">posix_madvise(3)</a>
 */
public final class Madvise {

  private static final Logger LOGGER = LoggerFactory.getLogger(Madvise.class);
  private static final long PAGE_SIZE;
  private static final MethodHandle POSIX_MADVISE;

  static {
    long pageSize = 0;
    MethodHandle posixMadvise = null;
    try {
      var linker = Linker.nativeLinker();
      var libc = linker.defaultLookup();
      var getPageSizeAddress = libc.find("getpagesize");
      var posixMadviseAddress = libc.find("posix_madvise");
      if (getPageSizeAddress.isPresent() && posixMadviseAddress.isPresent()) {
        pageSize = (int) linker.downcallHandle(getPageSizeAddress.get(), FunctionDescriptor.of(JAVA_INT)).invokeExact();
        posixMadvise = linker.downcallHandle(
          posixMadviseAddress.get(),
          FunctionDescriptor.of(JAVA_INT, JAVA_LONG, JAVA_LONG, JAVA_INT));
      }
    } catch (Throwable e) { // NOSONAR - IllegalCallerException when native access is denied, or a failed downcall
      LOGGER.debug("posix_madvise not available", e);
    }
    PAGE_SIZE = pageSize;
    POSIX_MADVISE = Long.bitCount(pageSize) == 1 ? posixMadvise : null;
    if (POSIX_MADVISE == null) {
      LOGGER.debug("posix_madvise not available on this system, memory-mapped reads may be slower");
    }
  }

  private Madvise() {}

  /** Access patterns from {@code posix_madvise(3)}, with the values Linux and macOS both use. */
  public enum Advice {
    NORMAL(0),
    RANDOM(1),
    SEQUENTIAL(2),
    WILLNEED(3),
    DONTNEED(4);

    private final int value;

    Advice(int value) {
      this.value = value;
    }
  }

  /** Returns the operating system's memory page size in bytes, or 0 if {@code posix_madvise} isn't available. */
  public static long pageSize() {
    return POSIX_MADVISE == null ? 0 : PAGE_SIZE;
  }

  /**
   * Tells the operating system that {@code segment}, a memory-mapped file, will be read following {@code advice}.
   *
   * @return {@code true} if the operating system accepted the advice, {@code false} if it failed or isn't available
   */
  public static boolean advise(MemorySegment segment, Advice advice) {
    if (POSIX_MADVISE == null || segment.byteSize() == 0) {
      return false;
    }
    // posix_madvise needs a page-aligned address, so extend the range back to the start of its first page.
    long start = segment.address() & -PAGE_SIZE;
    long length = segment.address() + segment.byteSize() - start;
    try {
      int error = (int) POSIX_MADVISE.invokeExact(start, length, advice.value);
      if (error != 0) {
        LOGGER.debug("posix_madvise {} failed with error {}", advice, error);
      }
      return error == 0;
    } catch (Throwable e) { // NOSONAR - invokeExact declares Throwable, a hint must never fail the run
      LOGGER.debug("posix_madvise {} failed", advice, e);
      return false;
    }
  }
}
