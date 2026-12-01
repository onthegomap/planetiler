package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func TestSweepOldInstalls(t *testing.T) {
	parent := t.TempDir()
	dayAgo := time.Now().Add(-25 * time.Hour)
	cache := makeTestDir(t, parent, "pt-aaaaaaaaaaaa", dayAgo, "planetiler.jar")

	oldPayload := makeTestDir(t, parent, "pt-bbbbbbbbbbbb", dayAgo, "planetiler.jar")
	legacy := makeTestDir(t, parent, "cccccccccccc", dayAgo, "planetiler.jar")
	oldUnbundled := makeTestDir(t, parent, "pt-dddddddddddd", dayAgo, "jvm-x.aot")
	interrupted := makeTestDir(t, parent, "pt-eeeeeeeeeeee.tmp-123", dayAgo)
	staleLock := makeTestDir(t, parent, "pt-ffffffffffff", dayAgo, "planetiler.jar", "running-1.lock")
	os.Chtimes(filepath.Join(staleLock, "running-1.lock"), dayAgo, dayAgo)

	recent := makeTestDir(t, parent, "pt-111111111111", time.Now(), "planetiler.jar")
	locked := makeTestDir(t, parent, "pt-222222222222", dayAgo, "planetiler.jar")
	writeTestFile(t, locked, "running-2.lock", "")
	os.Chtimes(locked, dayAgo, dayAgo)
	notOursByName := makeTestDir(t, parent, "photos", dayAgo, "planetiler.jar")
	notOursByContents := makeTestDir(t, parent, "pt-333333333333", dayAgo, "notes.txt")
	notADir := writeTestFile(t, parent, "pt-444444444444", "")
	os.Chtimes(notADir, dayAgo, dayAgo)

	staleLockInCache := writeTestFile(t, cache, "running-3.lock", "")
	os.Chtimes(staleLockInCache, dayAgo, dayAgo)
	liveLockInCache := writeTestFile(t, cache, "running-4.lock", "")
	oldTraining := writeTestFile(t, cache, "jvm-x.aot.tmp-5", "")
	os.Chtimes(oldTraining, dayAgo, dayAgo)
	activeTraining := writeTestFile(t, cache, "jvm-x.aot.tmp-6", "")
	aotCache := writeTestFile(t, cache, "jvm-x.aot", "")

	sweepOldInstalls(cache)

	for _, removed := range []string{oldPayload, legacy, oldUnbundled, interrupted, staleLock, staleLockInCache, oldTraining} {
		assertMissing(t, removed)
	}
	for _, kept := range []string{cache, recent, locked, notOursByName, notOursByContents, notADir, liveLockInCache,
		activeTraining, aotCache} {
		assertExists(t, kept)
	}
}

func TestExtract(t *testing.T) {
	modTime := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	setTestPayload(t, []tarEntry{
		{name: "./"},
		{name: "planetiler.jar", body: "jar", modTime: modTime},
		{name: "runtime/", typeflag: tar.TypeDir},
		{name: "runtime/bin/java", body: "java", mode: 0o755},
		{name: "runtime/lib/link", typeflag: tar.TypeSymlink, linkname: "../bin/java"},
	})
	dst := t.TempDir()

	if err := extract(dst, nil); err != nil {
		t.Fatal(err)
	}
	jar := filepath.Join(dst, "planetiler.jar")
	assertContent(t, jar, "jar")
	// the warm-up AOT cache only works with the jar's original modification time
	if info, _ := os.Stat(jar); !info.ModTime().Equal(modTime) {
		t.Errorf("jar modification time %v, want %v", info.ModTime(), modTime)
	}
	java := filepath.Join(dst, "runtime", "bin", "java")
	assertContent(t, java, "java")
	if info, _ := os.Stat(java); runtime.GOOS != "windows" && info.Mode().Perm() != 0o755 {
		t.Errorf("java permissions %v, want 0755", info.Mode().Perm())
	}
	if runtime.GOOS != "windows" {
		assertContent(t, filepath.Join(dst, "runtime", "lib", "link"), "java")
	}
}

func TestExtractOnlyKeptFiles(t *testing.T) {
	setTestPayload(t, []tarEntry{
		{name: "runtime/bin/java", body: "java"},
		{name: "planetiler.jar", body: "jar"},
		{name: "training/monaco.osm.pbf", body: "pbf"},
	})
	dst := t.TempDir()

	if err := extract(dst, func(name string) bool { return name == "planetiler.jar" }); err != nil {
		t.Fatal(err)
	}
	assertContent(t, filepath.Join(dst, "planetiler.jar"), "jar")
	assertMissing(t, filepath.Join(dst, "runtime"))
	assertMissing(t, filepath.Join(dst, "training"))
}

func TestExtractRejectsBadEntries(t *testing.T) {
	for name, entry := range map[string]tarEntry{
		"parent dir":    {name: "../escaped", body: "x"},
		"nested parent": {name: "runtime/../../escaped", body: "x"},
		"absolute":      {name: "/escaped", body: "x"},
		"device":        {name: "dev", typeflag: tar.TypeChar},
	} {
		t.Run(name, func(t *testing.T) {
			setTestPayload(t, []tarEntry{entry})
			dst := filepath.Join(t.TempDir(), "dst")

			if err := extract(dst, nil); err == nil {
				t.Error("extract should fail")
			}
			assertMissing(t, filepath.Join(filepath.Dir(dst), "escaped"))
		})
	}
}

func TestEnsureInstalled(t *testing.T) {
	setTestPayload(t, []tarEntry{{name: "planetiler.jar", body: "jar"}, {name: "training/a", body: "a"}})
	parent := t.TempDir()
	cache := filepath.Join(parent, "pt-aaaaaaaaaaaa")

	if err := ensureInstalled(cache); err != nil {
		t.Fatal(err)
	}
	assertContent(t, filepath.Join(cache, "planetiler.jar"), "jar")
	assertContent(t, filepath.Join(cache, "training", "a"), "a")
	assertOnlyEntry(t, parent, "pt-aaaaaaaaaaaa")

	// installed already: no unpack, so even a broken payload doesn't matter
	payload = []byte("not a tar.gz")
	if err := ensureInstalled(cache); err != nil {
		t.Fatal(err)
	}
}

func TestEnsureInstalledReplacesPartialInstall(t *testing.T) {
	setTestPayload(t, []tarEntry{{name: "planetiler.jar", body: "jar"}})
	parent := t.TempDir()
	cache := makeTestDir(t, parent, "pt-aaaaaaaaaaaa", time.Now(), "runtime/bin/java")

	if err := ensureInstalled(cache); err != nil {
		t.Fatal(err)
	}
	assertContent(t, filepath.Join(cache, "planetiler.jar"), "jar")
	assertMissing(t, filepath.Join(cache, "runtime"))
	assertOnlyEntry(t, parent, "pt-aaaaaaaaaaaa")
}

func TestEnsureInstalledBrokenPayload(t *testing.T) {
	payload = []byte("not a tar.gz")
	t.Cleanup(func() { payload = nil })
	parent := t.TempDir()
	cache := filepath.Join(parent, "pt-aaaaaaaaaaaa")

	if err := ensureInstalled(cache); err == nil {
		t.Fatal("ensureInstalled should fail")
	}
	assertOnlyEntry(t, parent)
}

type tarEntry struct {
	name, body, linkname string
	typeflag             byte
	mode                 int64
	modTime              time.Time
}

// setTestPayload sets the payload to a tar.gz of entries for one test.
func setTestPayload(t *testing.T, entries []tarEntry) {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	for _, e := range entries {
		h := &tar.Header{Name: e.name, Typeflag: e.typeflag, Linkname: e.linkname, Mode: e.mode, ModTime: e.modTime}
		if h.Typeflag == 0 {
			h.Typeflag = tar.TypeReg
			if e.name == "./" {
				h.Typeflag = tar.TypeDir
			}
		}
		if h.Mode == 0 {
			h.Mode = 0o644
		}
		if h.Typeflag == tar.TypeReg {
			h.Size = int64(len(e.body))
		}
		if err := tw.WriteHeader(h); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write([]byte(e.body)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	payload = buf.Bytes()
	t.Cleanup(func() { payload = nil })
}

// makeTestDir creates parent/name with empty files, then sets the directory's modification time.
func makeTestDir(t *testing.T, parent, name string, modTime time.Time, files ...string) string {
	t.Helper()
	dir := filepath.Join(parent, name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		writeTestFile(t, dir, f, "")
	}
	if err := os.Chtimes(dir, modTime, modTime); err != nil {
		t.Fatal(err)
	}
	return dir
}

func assertOnlyEntry(t *testing.T, dir string, want ...string) {
	t.Helper()
	entries, _ := os.ReadDir(dir)
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	if len(names) != len(want) || (len(want) == 1 && names[0] != want[0]) {
		t.Errorf("%s contains %q, want %q", dir, names, want)
	}
}
