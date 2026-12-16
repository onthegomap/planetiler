package com.onthegomap.planetiler.util;

import static org.junit.jupiter.api.Assertions.*;

import com.onthegomap.planetiler.TestUtils;
import java.io.ByteArrayInputStream;
import java.io.Closeable;
import java.io.EOFException;
import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.ValueLayout;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FileUtilsTest {

  @TempDir
  Path tmpDir;

  @Test
  void testCreateAndDeleteFileInNestedDirectory() throws IOException {
    Path parent = tmpDir.resolve(Path.of("a", "b", "c"));
    Path file = parent.resolve("file.txt");
    FileUtils.createDirectory(parent);
    Files.write(file, new byte[]{1, 2, 3});
    assertEquals(3, FileUtils.size(file));
    assertEquals(3, FileUtils.size(parent));
    assertTrue(FileUtils.hasExtension(file, "txt"));
    assertFalse(FileUtils.hasExtension(file, "png"));

    FileUtils.delete(tmpDir.resolve("a"));
    assertFalse(Files.exists(file));
    assertFalse(Files.exists(parent));
    assertFalse(Files.exists(tmpDir.resolve("a")));
    assertEquals(0, FileUtils.size(file));
    assertEquals(0, FileUtils.size(parent));
    assertEquals(0, FileUtils.size(tmpDir));
  }

  @Test
  void testGetFileStore() throws IOException {
    var filestore = Files.getFileStore(tmpDir);
    assertEquals(filestore, FileUtils.getFileStore(tmpDir.resolve("nonexistant_file")));
    assertEquals(filestore, FileUtils.getFileStore(tmpDir.resolve("subdir").resolve("nonexistant_file")));
    var nested = tmpDir.resolve("subdir").resolve("nonexistant_file");
    FileUtils.createParentDirectories(nested);
    assertEquals(filestore, FileUtils.getFileStore(nested));
  }

  @Test
  void testUnzip() throws IOException {
    var dest = tmpDir.resolve("unzipped");
    FileUtils.unzipResource("/shapefile.zip", dest);
    try (var walkStream = Files.walk(dest)) {
      var all = walkStream.toList();
      var directories = all.stream()
        .filter(Files::isDirectory)
        .map(tmpDir::relativize)
        .collect(Collectors.toSet());
      var files = all.stream()
        .filter(Files::isRegularFile)
        .map(tmpDir::relativize)
        .collect(Collectors.toSet());
      assertEquals(Set.of(
        Path.of("unzipped"),
        Path.of("unzipped", "shapefile")
      ), directories);
      assertEquals(Set.of(
        Path.of("unzipped", "shapefile", "stations.shx"),
        Path.of("unzipped", "shapefile", "stations.cpg"),
        Path.of("unzipped", "shapefile", "stations.shp"),
        Path.of("unzipped", "shapefile", "stations.dbf"),
        Path.of("unzipped", "shapefile", "stations.prj")
      ), files);
    }
    assertEquals(
      """
        GEOGCS["GCS_WGS_1984",DATUM["D_WGS_1984",SPHEROID["WGS_1984",6378137,298.257223563]],PRIMEM["Greenwich",0],UNIT["Degree",0.017453292519943295]]
        """
        .strip(),
      Files.readString(dest.resolve("shapefile").resolve("stations.prj"))
    );
    assertEquals(
      "UTF8",
      Files.readString(dest.resolve("shapefile").resolve("stations.cpg"))
    );
  }

  @Test
  void testSafeCopy() throws IOException {
    var dest = tmpDir.resolve("unzipped");
    String input = "a1".repeat(1200);
    FileUtils.safeCopy(new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8)), dest);
    assertEquals(input, Files.readString(dest));
  }

  @Test
  void testWalkPathWithPatternDirectory() throws IOException {
    Path parent = tmpDir.resolve(Path.of("a", "b", "c"));
    FileUtils.createDirectory(parent);

    List<Path> txtFiles = Stream.of("1.txt", "2.txt").map(parent::resolve).toList();

    for (var file : txtFiles) {
      Files.write(file, new byte[]{});
    }

    Files.write(parent.resolve("something-that-doesnt-match.blah"), new byte[]{});

    var matchingPaths = FileUtils.walkPathWithPattern(parent, "*.txt");

    assertEquals(
      txtFiles.stream().sorted().toList(),
      matchingPaths.stream().sorted().toList()
    );

    matchingPaths = Glob.of(parent).resolve("*.txt").find();

    assertEquals(
      txtFiles.stream().sorted().toList(),
      matchingPaths.stream().sorted().toList()
    );
  }

  @Test
  void testWalkPathWithPatternDirectoryZip() throws IOException {
    Path parent = tmpDir.resolve(Path.of("a", "b", "c"));
    FileUtils.createDirectory(parent);

    Path zipFile = parent.resolve("fake-zip-file.zip");

    Files.write(zipFile, new byte[]{});
    Files.write(parent.resolve("something-that-doesnt-match.blah"), new byte[]{});

    Function<Path, List<Path>> mockWalkZipFile = zipPath -> List.of(zipPath.resolve("inner.txt"));

    // When we don't provide a callback to recurse into zip files, the path to the zip
    // itself should be returned.
    assertEquals(List.of(zipFile), FileUtils.walkPathWithPattern(parent, "*.zip"));

    // Otherwise, the files inside the zip should be returned.
    assertEquals(List.of(zipFile.resolve("inner.txt")),
      FileUtils.walkPathWithPattern(parent, "*.zip", mockWalkZipFile));


    assertEquals(List.of(zipFile), Glob.of(parent).resolve("*.zip").find());
  }

  @Test
  void testWalkPathWithPatternSingleZip() {
    Path zipPath = TestUtils.pathToResource("shapefile.zip");

    var matchingPaths = FileUtils.walkPathWithPattern(zipPath, "stations.sh[px]");

    assertEquals(
      List.of("/shapefile/stations.shp", "/shapefile/stations.shx"),
      matchingPaths.stream().map(Path::toString).sorted().toList());

    matchingPaths = Glob.of(zipPath).resolve("stations.sh[px]").find();

    assertEquals(
      List.of("/shapefile/stations.shp", "/shapefile/stations.shx"),
      matchingPaths.stream().map(Path::toString).sorted().toList());
  }

  @Test
  void testExpandFile() throws IOException {
    Path path = tmpDir.resolve("toExpand");
    FileUtils.setLength(path, 1000);
    assertEquals(1000, Files.size(path));
  }

  @Test
  void testReadFully() throws IOException {
    Path path = tmpDir.resolve("file");
    Files.write(path, new byte[]{1, 2, 3, 4, 5});
    try (var channel = FileChannel.open(path)) {
      assertArrayEquals(new byte[]{2, 3, 4}, FileUtils.readFully(channel, 1, 3));
      assertArrayEquals(new byte[0], FileUtils.readFully(channel, 5, 0));
      assertThrows(EOFException.class, () -> FileUtils.readFully(channel, 3, 3));
    }
  }

  @Test
  void testWriteFully(@TempDir Path dir) throws IOException {
    Path path = dir.resolve("file");
    try (var channel = FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.WRITE)) {
      FileUtils.writeFully(channel, 2, new byte[]{9, 1, 2, 9}, 1, 2);
      FileUtils.writeFully(channel, 0, new byte[]{3}, 0, 1);
    }
    assertArrayEquals(new byte[]{3, 0, 1, 2}, Files.readAllBytes(path));
  }

  @Test
  void testCloseAllClosesTheOthersWhenOneFails() {
    List<String> closed = new ArrayList<>();
    Closeable a = () -> {
      closed.add("a");
      throw new IOException("failed to close a");
    };
    Closeable b = () -> closed.add("b");

    FileUtils.closeAll(List.of(a, b));

    assertEquals(List.of("a", "b"), closed);
  }

  @Test
  void testDisplayPath(@TempDir Path tempDir) {
    String relative = Path.of("data", "output.pmtiles").toString();
    assertEquals(relative, FileUtils.displayPath(Path.of("data", "output.pmtiles")));
    assertEquals(relative, FileUtils.displayPath(Path.of("data", "..", "data", "output.pmtiles").toAbsolutePath()));
    Path outside = tempDir.resolve("output.pmtiles").toAbsolutePath();
    assertEquals(outside.toString(), FileUtils.displayPath(outside));
  }

  @Test
  void testClosestExistingDirectory() throws IOException {
    Path file = tmpDir.resolve("file.txt");
    Files.writeString(file, "x");
    assertEquals(tmpDir, FileUtils.closestExistingDirectory(tmpDir));
    assertEquals(tmpDir, FileUtils.closestExistingDirectory(file));
    assertEquals(tmpDir, FileUtils.closestExistingDirectory(tmpDir.resolve(Path.of("a", "b", "c.pmtiles"))));
    assertNull(FileUtils.closestExistingDirectory(Path.of("nonexistent-dir", "output.pmtiles")));
  }

  @Test
  void testMapReadOnly() throws IOException {
    Path file = tmpDir.resolve("file");
    Files.writeString(file, "test");
    try (var arena = Arena.ofShared()) {
      var mapped = FileUtils.mapReadOnly(file, arena);
      assertEquals("test", new String(mapped.toArray(ValueLayout.JAVA_BYTE), StandardCharsets.UTF_8));
    }
    // fails on Windows if the mapping is still open
    Files.delete(file);
  }

  @Test
  void testMapReadOnlyEmptyFile() throws IOException {
    Path file = tmpDir.resolve("file");
    Files.writeString(file, "");
    try (var arena = Arena.ofShared()) {
      assertEquals(0, FileUtils.mapReadOnly(file, arena).byteSize());
    }
  }
}
