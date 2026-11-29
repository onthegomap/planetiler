package com.onthegomap.planetiler.util;

import static com.google.common.net.HttpHeaders.CONTENT_RANGE;
import static com.google.common.net.HttpHeaders.RETRY_AFTER;
import static org.junit.jupiter.api.Assertions.*;

import com.onthegomap.planetiler.config.Arguments;
import com.onthegomap.planetiler.config.PlanetilerConfig;
import com.onthegomap.planetiler.reader.remote.CachedRangeFile;
import java.io.IOException;
import java.net.ConnectException;
import java.net.UnknownHostException;
import java.nio.channels.UnresolvedAddressException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class DownloaderTest {

  @TempDir
  Path path;
  private final PlanetilerConfig config = PlanetilerConfig.defaults();

  private static final byte[] RANGE_BYTES = "0123456789".getBytes(StandardCharsets.UTF_8);

  private static String string(Downloader.RangeResponse response) {
    return new String(response.bytes(), StandardCharsets.UTF_8);
  }

  private static byte[] bytes(String string) {
    return string.getBytes(StandardCharsets.UTF_8);
  }

  private static void download(Downloader downloader, String url, Path dest) throws Exception {
    downloader.downloadIfNecessary(new Downloader.ResourceToDownload("resource", url, dest)).get();
  }

  private static List<String> ranges(StubDownloader downloader) {
    return downloader.requests().stream().map(StubDownloader.Request::range).toList();
  }

  @ParameterizedTest
  @CsvSource({
    "true,0",
    "true,1",
    "true,4",
    "false,0",
    "false,2",
  })
  void testDownload(boolean supportsRanges, int redirects) throws Exception {
    Path dest = path.resolve("out");
    String url = "http://url";
    String initialUrl = url + (redirects > 0 ? "#" + redirects : "");
    var downloader = new StubDownloader(config);
    for (int i = redirects; i > 0; i--) {
      downloader.redirect(url + "#" + i, i == 1 ? url : url + "#" + (i - 1));
    }
    if (!supportsRanges) {
      downloader.ignoreRanges();
    }

    // fails if no data
    var resource1 = new Downloader.ResourceToDownload("resource", initialUrl, dest);
    assertThrows(ExecutionException.class, () -> downloader.downloadIfNecessary(resource1).get());
    assertFalse(Files.exists(dest));

    // succeeds with data
    downloader.put(url, bytes("0123456789"));
    downloader.downloadIfNecessary(new Downloader.ResourceToDownload("resource", initialUrl, dest)).get();
    assertEquals("0123456789", Files.readString(dest));
    assertFalse(CachedRangeFile.isPartial(dest));

    // does not download again if the remote file is the same
    downloader.clearRequests();
    downloader.downloadIfNecessary(new Downloader.ResourceToDownload("resource", initialUrl, dest)).get();
    assertEquals("0123456789", Files.readString(dest));
    if (supportsRanges) {
      // only the request that checks the remote file's version, through each redirect
      assertEquals(Collections.nCopies(redirects + 1, "bytes=0-0"), ranges(downloader));
    } else {
      // the whole file comes back for the requests that check its version, but none downloads it
      assertFalse(ranges(downloader).contains(null), ranges(downloader).toString());
    }

    // downloads again if the remote file changes
    downloader.put(url, bytes("54321"));
    downloader.downloadIfNecessary(new Downloader.ResourceToDownload("resource", initialUrl, dest)).get();
    assertEquals("54321", Files.readString(dest));
  }

  @ParameterizedTest
  @CsvSource({
    "5, true",
    "6, false"
  })
  void testRetry5xOK(int failures, boolean ok) throws Exception {
    String url = "http://url";
    Path dest = path.resolve("out");
    var downloader = new StubDownloader(config).put(url, bytes("abc")).failNext(failures, 503);
    var future = downloader.downloadIfNecessary(new Downloader.ResourceToDownload("resource", url, dest));
    if (ok) {
      future.get();
      assertEquals("abc", Files.readString(dest));
    } else {
      var exception = assertThrows(ExecutionException.class, future::get);
      assertInstanceOf(IOException.class, ExceptionUtils.getRootCause(exception));
      assertFalse(Files.exists(dest));
    }
  }

  @Test
  void testDownloadFailsIfTooBig() {
    // a server that reports a huge length for the file
    var downloader = new StubDownloader(config) {
      @Override
      Response sendOverNetwork(Downloader.Request request) {
        return response(request, 206, Map.of(CONTENT_RANGE, "bytes 0-0/" + (Long.MAX_VALUE / 2)), new byte[1]);
      }
    };
    Path dest = path.resolve("out");

    var resource = new Downloader.ResourceToDownload("resource", "http://url", dest);
    var exception = assertThrows(ExecutionException.class, () -> downloader.downloadIfNecessary(resource).get());
    assertInstanceOf(InsufficientResourcesException.class, exception.getCause());
    assertTrue(exception.getMessage().contains("Not enough disk space"), exception.getMessage());
  }

  @Test
  void testFetchTailAndRange() throws Exception {
    var downloader = new StubDownloader(config).put("http://url", RANGE_BYTES, "\"v1\"", "date1");

    var tail = downloader.fetchTail("http://url", 3);
    assertEquals("789", string(tail));
    assertEquals(7, tail.offset());
    assertEquals(new Downloader.RemoteVersion(10, "\"v1\"", "date1"), tail.version());

    byte[] result = new byte[4];
    fetch(downloader, tail.version(), 2, result);
    assertEquals("2345", new String(result, StandardCharsets.UTF_8));
  }

  private static void fetch(Downloader downloader, Downloader.RemoteVersion version, long offset, byte[] result)
    throws Exception {
    downloader.fetch("http://url", version, new Downloader.ByteRange(offset, result.length),
      (position, buffer, from, length) -> System.arraycopy(buffer, from, result, (int) (position - offset), length));
  }

  @Test
  void testFetchRangeFollowsRedirects() throws Exception {
    var downloader = new StubDownloader(config)
      .redirect("http://a", "/b")
      .put("http://a/b", RANGE_BYTES);
    var response = downloader.fetchTail("http://a", 2);
    assertEquals("http://a/b", response.url());
    assertEquals("89", string(response));
  }

  @Test
  void testFetchRangeSendsPreconditions() throws Exception {
    var downloader = new StubDownloader(config).put("http://url", RANGE_BYTES, "W/\"weak\"", "date1");
    var version = downloader.fetchTail("http://url", 1).version();
    fetch(downloader, version, 0, new byte[1]);
    var changed = new Downloader.RemoteVersion(10, "\"strong\"", "date1");
    assertThrows(Downloader.RemoteFileChangedException.class, () -> fetch(downloader, changed, 0, new byte[1]));

    var requests = downloader.requests();
    // If-Match only works with strong ETags, so a weak one falls back to Last-Modified
    assertEquals(new StubDownloader.Request("http://url", "bytes=0-0", null, "date1"), requests.get(1));
    assertEquals(new StubDownloader.Request("http://url", "bytes=0-0", "\"strong\"", null), requests.get(2));
  }

  @Test
  void testFetchRangeFailsWhenFileChanged() throws Exception {
    var downloader = new StubDownloader(config).put("http://url", RANGE_BYTES, "\"v1\"", null);
    var version = downloader.fetchTail("http://url", 1).version();
    downloader.put("http://url", RANGE_BYTES, "\"v2\"", null);

    var exception =
      assertThrows(Downloader.RemoteFileChangedException.class, () -> fetch(downloader, version, 0, new byte[1]));
    assertTrue(exception.getMessage().contains("--download-fail-if-changed=false"), exception.getMessage());
  }

  @Test
  void testFetchRangeRetriesServerErrors() throws Exception {
    var downloader = new StubDownloader(config).put("http://url", RANGE_BYTES).failNext(2, 503);
    assertEquals("9", string(downloader.fetchTail("http://url", 1)));
    assertEquals(3, downloader.requests().size());

    downloader.failNext(config.httpRetries() + 1, 429);
    assertThrows(IOException.class, () -> downloader.fetchTail("http://url", 1));
  }

  @Test
  void testFetchRangeFailsWithoutRangeSupport() {
    var downloader = new StubDownloader(config).put("http://url", RANGE_BYTES).ignoreRanges();
    var exception =
      assertThrows(Downloader.RangesNotSupportedException.class, () -> downloader.fetchTail("http://url", 1));
    assertTrue(exception.getMessage().contains("does not support range requests"), exception.getMessage());
  }

  @Test
  void testRemoteVersionMatchesOnlyValidatorsBothHave() {
    var version = new Downloader.RemoteVersion(10, "\"a\"", "date1");
    assertTrue(version.matches(new Downloader.RemoteVersion(10, "\"a\"", "date1")));
    assertTrue(version.matches(new Downloader.RemoteVersion(10, null, null)));
    assertFalse(version.matches(new Downloader.RemoteVersion(11, "\"a\"", "date1")));
    assertFalse(version.matches(new Downloader.RemoteVersion(10, "\"b\"", "date1")));
    assertFalse(version.matches(new Downloader.RemoteVersion(10, null, "date2")));
  }

  @ParameterizedTest
  @CsvSource({"true", "false"})
  void testFetchTailWithoutSuffixRangeSupport(boolean rejects) throws Exception {
    var downloader = new StubDownloader(config).put("http://url", RANGE_BYTES);
    if (rejects) {
      downloader.rejectSuffixRanges();
    } else {
      downloader.ignoreSuffixRanges();
    }

    var tail = downloader.fetchTail("http://url", 3);
    assertEquals("789", string(tail));
    assertEquals(7, tail.offset());
    assertEquals(10, tail.version().length());
    assertEquals(List.of("bytes=-3", "bytes=0-0", "bytes=7-9"), ranges(downloader));
  }

  @Test
  void testFetchResumesAfterDroppedConnection() throws Exception {
    var downloader = new StubDownloader(config).put("http://url", RANGE_BYTES);
    var version = downloader.fetchTail("http://url", 1).version();
    downloader.clearRequests();
    downloader.truncateNext(1, 3);

    byte[] result = new byte[8];
    fetch(downloader, version, 1, result);
    assertEquals("12345678", new String(result, StandardCharsets.UTF_8));
    assertEquals(List.of("bytes=1-8", "bytes=4-8"), ranges(downloader));
  }

  @Test
  void testFetchContinuesRightAwayWhileMakingProgress() throws Exception {
    // a streaming read can wait mid-body long enough for the server to close the connection as idle, which is no
    // reason to wait or give up
    var downloader = new StubDownloader(PlanetilerConfig.from(Arguments.of(Map.of("http_retries", "1"))))
      .put("http://url", RANGE_BYTES);
    var version = downloader.fetchTail("http://url", 1).version();
    downloader.clearRequests();
    downloader.truncateNext(3, 2);

    byte[] result = new byte[8];
    fetch(downloader, version, 1, result);
    assertEquals("12345678", new String(result, StandardCharsets.UTF_8));
    assertEquals(List.of("bytes=1-8", "bytes=3-8", "bytes=5-8", "bytes=7-8"), ranges(downloader));
    assertEquals(List.of(), downloader.retryWaits());
  }

  @Test
  void testDownloadResumesPartialFile() throws Exception {
    byte[] contents = new byte[3_000_000];
    for (int i = 0; i < contents.length; i++) {
      contents[i] = (byte) i;
    }
    var downloader = new StubDownloader(config).put("http://url", contents);
    Path dest = path.resolve("out");
    // a cached read (or an interrupted download) fetched part of the file, and its tail when it got opened
    try (var partial = CachedRangeFile.open(dest, "http://url", 1 << 20, downloader)) {
      partial.read(0, 1000);
    }
    assertTrue(CachedRangeFile.isPartial(dest));
    downloader.clearRequests();

    var resource = new Downloader.ResourceToDownload("out", "http://url", dest);
    downloader.downloadIfNecessary(resource).get();

    assertFalse(CachedRangeFile.isPartial(dest));
    assertArrayEquals(contents, Files.readAllBytes(dest));
    long tailStart = contents.length - (1 << 20);
    assertEquals(List.of("bytes=0-0", "bytes=1000-" + (tailStart - 1)), ranges(downloader));
    // progress counts only the bytes this run fetches, not the ones fetched before
    assertEquals(contents.length, resource.length().get());
    long fetchedNow = tailStart - 1000;
    assertEquals(fetchedNow, resource.bytesToFetch().get());
    assertEquals(fetchedNow, resource.bytesDownloaded());
  }

  @Test
  void testDownloadStartsOverWhenRemoteFileChanged() throws Exception {
    var downloader = new StubDownloader(config).put("http://url", RANGE_BYTES);
    Path dest = path.resolve("out");
    download(downloader, "http://url", dest);
    downloader.put("http://url", bytes("abcdefghij"));

    download(downloader, "http://url", dest);

    assertEquals("abcdefghij", Files.readString(dest));
  }

  @Test
  void testDownloadWithoutRangeSupport() throws Exception {
    var downloader = new StubDownloader(config).put("http://url", RANGE_BYTES).ignoreRanges();
    Path dest = path.resolve("out");

    download(downloader, "http://url", dest);

    assertEquals("0123456789", Files.readString(dest));
    assertFalse(CachedRangeFile.isPartial(dest));
    assertNull(downloader.requests().getLast().range());
  }

  @Test
  void testCompleteFileWithoutVersionComparesLength() throws Exception {
    var downloader = new StubDownloader(config).put("http://url", RANGE_BYTES);
    Path dest = path.resolve("out");
    // left by an older version of planetiler that didn't save the remote file's version
    Files.writeString(dest, "same size!");

    download(downloader, "http://url", dest);

    assertEquals("same size!", Files.readString(dest));
  }

  @Test
  void testOpenStream() throws Exception {
    var downloader = new StubDownloader(config).redirect("http://a", "http://b").put("http://b", RANGE_BYTES);
    try (var in = downloader.openStream("http://a")) {
      assertArrayEquals(RANGE_BYTES, in.readAllBytes());
    }
    assertThrows(IOException.class, () -> downloader.openStream("http://missing"));
    assertEquals(1, downloader.requests().stream().filter(r -> r.url().equals("http://missing")).count(),
      "a 404 doesn't get retried");
  }

  @Test
  void testPartialDownloadCompletedByServerWithoutRangeSupport() throws Exception {
    var downloader = new StubDownloader(config).put("http://url", RANGE_BYTES);
    Path dest = path.resolve("out");
    try (var partial = CachedRangeFile.open(dest, "http://url", 0, downloader)) {
      partial.read(0, 2);
    }
    downloader.ignoreRanges();

    download(downloader, "http://url", dest);

    assertEquals("0123456789", Files.readString(dest));
    assertFalse(CachedRangeFile.isPartial(dest));
  }

  @Test
  void testRetryWaitsAsLongAsTheServerAsks() throws Exception {
    var downloader = new StubDownloader(config).put("http://url", RANGE_BYTES)
      .failNext(1, 429, Map.of(RETRY_AFTER, "120"));
    assertEquals("9", string(downloader.fetchTail("http://url", 1)));
    assertEquals(List.of(Duration.ofMinutes(2)), downloader.retryWaits());

    // a shorter wait than http_retry_wait doesn't make it retry sooner
    downloader.failNext(1, 503, Map.of(RETRY_AFTER, "0"));
    downloader.fetchTail("http://url", 1);
    assertEquals(config.httpRetryWait(), downloader.retryWaits().getLast());
  }

  @Test
  void testCapsWaitAtMaxWait() throws Exception {
    var downloader = new StubDownloader(config).put("http://url", RANGE_BYTES)
      .failNext(1, 429, Map.of(RETRY_AFTER, "3600"));
    assertEquals("9", string(downloader.fetchTail("http://url", 1)));
    assertEquals(List.of(config.httpRetryMaxWait()), downloader.retryWaits());
  }

  @Test
  void testParseRetryAfter() {
    Instant now = Instant.ofEpochSecond(1);
    assertEquals(Duration.ofSeconds(120), Downloader.parseRetryAfter("120", now));
    assertEquals(Duration.ofSeconds(30), Downloader.parseRetryAfter("Thu, 01 Jan 1970 00:00:31 GMT", now));
    assertEquals(Duration.ZERO, Downloader.parseRetryAfter("Thu, 01 Jan 1970 00:00:00 GMT", now));
    assertNull(Downloader.parseRetryAfter("soon", now));
    assertNull(Downloader.parseRetryAfter("-5", now));
    assertNull(Downloader.parseRetryAfter("", now));
  }

  @Test
  void testSendWithRetriesReadsBodyAndDoesNotRetryClientErrors() throws Exception {
    var downloader = new StubDownloader(config) {
      @Override
      Response sendOverNetwork(Downloader.Request request) throws IOException {
        super.sendOverNetwork(request);
        return request.body().equals("bad") ?
          response(request, 400, Map.of(), bytes("Query is malformed:\n line 1")) :
          response(request, 200, Map.of(), bytes("result of " + request.body()));
      }
    };
    var request = new Downloader.Request("http://url", Map.of(), "query");
    downloader.failNext(1, 503);
    assertEquals("result of query",
      downloader.sendWithRetries(request, body -> new String(body.readAllBytes(), StandardCharsets.UTF_8)));

    downloader.clearRequests();
    var badRequest = new Downloader.Request("http://url", Map.of(), "bad");
    var exception = assertThrows(IOException.class, () -> downloader.sendWithRetries(badRequest, _ -> null));
    assertTrue(exception.getMessage().contains("400 Query is malformed: line 1"), exception.getMessage());
    assertEquals(1, downloader.requests().size(), "a 400 doesn't get retried");
  }

  @Test
  void testHeaderNamesDifferingInCaseGetMerged() {
    Map<String, List<String>> fields = new HashMap<>();
    fields.put(null, List.of("HTTP/1.1 200 OK"));
    fields.put("Vary", List.of("Accept"));
    fields.put("vary", List.of("Origin"));
    var headers = Downloader.toHttpHeaders(fields);
    assertEquals(1, headers.map().size());
    assertEquals(Set.of("Accept", "Origin"), Set.copyOf(headers.allValues("vary")));
  }

  @Test
  void testOpenStreamReadsFileUrls() throws Exception {
    Path file = path.resolve("file.txt");
    Files.writeString(file, "local");
    var downloader = new StubDownloader(config);
    try (var in = downloader.openStream(file.toUri().toString())) {
      assertEquals("local", new String(in.readAllBytes(), StandardCharsets.UTF_8));
    }
    assertEquals(List.of(), downloader.requests());
  }

  @Test
  void testDownloadWithoutRangeSupportOrLength() throws Exception {
    var downloader = new StubDownloader(config).put("http://url", RANGE_BYTES).ignoreRanges().omitContentLength();
    Path dest = path.resolve("out");

    download(downloader, "http://url", dest);

    assertEquals("0123456789", Files.readString(dest));
    assertFalse(CachedRangeFile.isPartial(dest));
    assertTrue(Files.readString(CachedRangeFile.metaPath(dest)).contains("\"length\":10"));
  }

  @Test
  void testInterruptedDownloadWithoutRangeSupportStartsOver() throws Exception {
    var noRetries = PlanetilerConfig.from(Arguments.of(Map.of("http_retries", "0")));
    var downloader = new StubDownloader(noRetries).put("http://url", RANGE_BYTES).ignoreRanges();
    Path dest = path.resolve("out");
    downloader.truncateNext(3, 4);

    assertThrows(ExecutionException.class, () -> download(downloader, "http://url", dest));
    assertTrue(CachedRangeFile.isPartial(dest));

    download(downloader, "http://url", dest);
    assertEquals("0123456789", Files.readString(dest));
    assertFalse(CachedRangeFile.isPartial(dest));
  }

  @Test
  void testDownloadEmptyFileWithoutRangeSupport() throws Exception {
    var downloader = new StubDownloader(config).put("http://url", new byte[0]).ignoreRanges();
    Path dest = path.resolve("out");

    download(downloader, "http://url", dest);

    assertEquals(0, Files.size(dest));
    assertFalse(CachedRangeFile.isPartial(dest));
  }

  @Test
  void testStartAllCountsOnlyWhatIsMissing() throws Exception {
    var downloader = new StubDownloader(config).put("http://a", bytes("0123456789")).put("http://b", bytes("abcde"));
    Path a = path.resolve("a");
    Path b = path.resolve("b");
    download(downloader, "http://b", b);

    var downloads = downloader.startAll("id", Map.of("http://a", a, "http://b", b));
    CompletableFuture.allOf(downloads.stream().map(Downloader.Download::done).toArray(CompletableFuture[]::new)).get();

    var byPath = downloads.stream().collect(Collectors.toMap(Downloader.Download::output, download -> download));
    assertEquals(0, byPath.get(b).bytesToFetch());
    // opening a file fetches its first byte to learn its length, so 9 are left to fetch
    assertEquals(9, byPath.get(a).bytesToFetch());
    assertEquals(9, byPath.get(a).bytesDownloaded());
    assertArrayEquals(bytes("0123456789"), Files.readAllBytes(a));
    assertArrayEquals(bytes("abcde"), Files.readAllBytes(b));
  }

  @Test
  void testFailedDownloadSaysWhereToGetTheFile() {
    Path dest = path.resolve("out");
    var downloader = new StubDownloader(config);
    var resource = new Downloader.ResourceToDownload("resource", "http://host/file.zip", dest);
    var future = downloader.downloadIfNecessary(resource);

    var exception = assertThrows(ExecutionException.class, future::get);
    assertEquals("Downloading file.zip failed: host returned HTTP 404. Try again later, or download " +
      "http://host/file.zip manually to " + FileUtils.displayPath(dest) + ".",
      ExceptionUtils.throwableOfType(exception, Downloader.RequestFailedException.class).getMessage());
  }

  @Test
  void testFailedDownloadSaysHowManyRetries() {
    var downloader = new StubDownloader(config).put("http://host/file.zip", bytes("abc"))
      .failNext(config.httpRetries() + 1, 503);
    var resource = new Downloader.ResourceToDownload("resource", "http://host/file.zip", path.resolve("out"));
    var future = downloader.downloadIfNecessary(resource);

    var exception = assertThrows(ExecutionException.class, future::get);
    assertTrue(ExceptionUtils.throwableOfType(exception, Downloader.RequestFailedException.class).getMessage()
      .startsWith("Downloading file.zip failed: host returned HTTP 503 after 5 retries. Try again later"),
      ExceptionUtils.throwableOfType(exception, Downloader.RequestFailedException.class).getMessage());
  }

  @Test
  void testUnreachableHost() {
    var retries = new AtomicInteger();
    var downloader = new Downloader(config, 1000) {
      @Override
      Response sendOverNetwork(Downloader.Request request) throws IOException {
        throw new UnknownHostException("host");
      }

      @Override
      protected void retrySleep(Duration wait) {
        retries.incrementAndGet();
      }
    };

    var exception =
      assertThrows(Downloader.RequestFailedException.class, () -> downloader.fetchTail("http://host/x", 1));
    assertEquals("Can't reach host (no network connection?). Try again later.", exception.getMessage());
    assertEquals(0, retries.get());
  }

  @Test
  void testUnresolvedHostFailsRightAway() {
    var downloader = new StubDownloader(config) {
      @Override
      Response sendOverNetwork(Downloader.Request request) throws IOException {
        // what the JDK's HttpClient throws when the host name doesn't resolve, e.g. without a network connection
        var unresolved = new ConnectException();
        unresolved.initCause(new UnresolvedAddressException());
        throw unresolved;
      }
    };

    assertThrows(Downloader.RequestFailedException.class, () -> downloader.fetchTail("http://host/x", 1));
    assertEquals(List.of(), downloader.retryWaits());
  }

  @Test
  void testRefusedConnectionGetsRetried() {
    var downloader = new StubDownloader(config) {
      @Override
      Response sendOverNetwork(Downloader.Request request) throws IOException {
        throw new ConnectException("Connection refused");
      }
    };

    assertThrows(Downloader.RequestFailedException.class, () -> downloader.fetchTail("http://host/x", 1));
    assertEquals(config.httpRetries(), downloader.retryWaits().size());
  }

  @Test
  void testUnreachableHostGetsRetriedOnceTheNetworkWorked() throws IOException {
    var downloader = new StubDownloader(config) {
      boolean offline = false;

      @Override
      Response sendOverNetwork(Downloader.Request request) throws IOException {
        if (offline) {
          throw new UnknownHostException("host");
        }
        return super.sendOverNetwork(request);
      }
    };
    downloader.put("http://host/x", bytes("abc"));
    downloader.fetchTail("http://host/x", 1);
    downloader.offline = true;

    assertThrows(Downloader.RequestFailedException.class, () -> downloader.fetchTail("http://host/x", 1));
    assertEquals(config.httpRetries(), downloader.retryWaits().size());
  }

  @Test
  void testOnlyLongRetryWaitsGetLoggedByDefault() {
    assertFalse(Downloader.isLongRetryWait(Duration.ofSeconds(5)));
    assertTrue(Downloader.isLongRetryWait(Duration.ofSeconds(30)));
    assertTrue(Downloader.isLongRetryWait(Duration.ofMinutes(5)));
  }
}
