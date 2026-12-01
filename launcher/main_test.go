package main

import (
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
)

// testMachine has short paths, so the expected command lines below read like real ones.
var testMachine = machine{
	home:     "/home",
	cache:    "/cache",
	javaHome: "/java",
	javaID:   "jvm-1",
	name:     "planetiler",
	pid:      7,
}

func TestRunPlanetiler(t *testing.T) {
	cmd := parse(t, testMachine, "--area=monaco", "x.pmtiles")
	assertJava(t, cmd, "/java/bin/java", "--sun-misc-unsafe-memory-access=allow", "-Dplanetiler.launcher=planetiler",
		"-jar", "/home/planetiler.jar", "--area=monaco", "x.pmtiles")
	if cmd.setup || cmd.verbose || cmd.extractJar || cmd.trainingOutput != "" {
		t.Errorf("unexpected command %+v", cmd)
	}
}

func TestJvmOptions(t *testing.T) {
	m := testMachine
	m.javaOpts = " -Xss1m  -Dfrom=env "
	cmd := parse(t, m, "--jvm-args=-Da=b -Dc=d", "--area=monaco", "--memory", "4g", "--jvm_args", "'-De=f'")
	// later JVM flags win: JAVA_OPTS < --memory < --jvm-args
	assertJava(t, cmd, "/java/bin/java", "--sun-misc-unsafe-memory-access=allow", "-Xss1m", "-Dfrom=env", "-Xmx4g",
		"-Da=b", "-Dc=d", "-De=f", "-Dplanetiler.launcher=planetiler", "-jar", "/home/planetiler.jar", "--area=monaco")
}

func TestOptionSpellings(t *testing.T) {
	for _, cmdline := range [][]string{
		{"--memory=4g"},
		{"--memory", "4g"},
		{"--MEMORY=4g"},
		{"-memory=4g"},
		{"memory=4g"},
		{`--memory="4g"`},
	} {
		assertJava(t, parse(t, testMachine, cmdline...), "/java/bin/java", "--sun-misc-unsafe-memory-access=allow",
			"-Xmx4g", "-Dplanetiler.launcher=planetiler", "-jar", "/home/planetiler.jar")
	}
}

func TestWordsThatOnlyLookLikeOptions(t *testing.T) {
	assertJava(t, parse(t, testMachine, "memory", "data/memory=1/a.pmtiles"), "/java/bin/java",
		"--sun-misc-unsafe-memory-access=allow", "-Dplanetiler.launcher=planetiler", "-jar", "/home/planetiler.jar",
		"memory", "data/memory=1/a.pmtiles")
}

func TestEverythingAfterDoubleDashGoesToPlanetiler(t *testing.T) {
	assertJava(t, parse(t, testMachine, "--area=x", "--", "--memory=4g", "--aot=train"), "/java/bin/java",
		"--sun-misc-unsafe-memory-access=allow", "-Dplanetiler.launcher=planetiler", "-jar", "/home/planetiler.jar",
		"--area=x", "--", "--memory=4g", "--aot=train")
}

func TestVerbose(t *testing.T) {
	for _, args := range [][]string{
		{"--verbose"},
		{"-v"},
		{"-V"},
		{"-v=true"},
		{"--verbose=yes"},
		{"--Verbose=TRUE"},
		{"--verbose", "on"},
		{"--verbose", "x.pmtiles"},
	} {
		cmd := parse(t, testMachine, args...)
		if !cmd.verbose {
			t.Errorf("%q should make the launcher verbose", args)
		}
		// planetiler gets them too
		want := []string{"/java/bin/java", "--sun-misc-unsafe-memory-access=allow", "-Dplanetiler.launcher=planetiler",
			"-showversion", "-jar", "/home/planetiler.jar"}
		assertJava(t, cmd, append(want, args...)...)
	}
	for _, args := range [][]string{{"--verbose=false"}, {"--verbose", "false"}, {"-v=no"}, {"--verbose=maybe"}} {
		if parse(t, testMachine, args...).verbose {
			t.Errorf("%q made the launcher verbose", args)
		}
	}
}

func TestUseWarmUpCache(t *testing.T) {
	m := testMachine
	m.cache = t.TempDir()
	aotCache := writeTestFile(t, m.cache, "jvm-1.aot", "")

	assertJava(t, parse(t, m, "--area=monaco"), "/java/bin/java", "--sun-misc-unsafe-memory-access=allow",
		"-Dplanetiler.launcher=planetiler", "-XX:AOTCache="+aotCache, "-jar", "/home/planetiler.jar", "--area=monaco")
	assertJava(t, parse(t, m, "--aot=off", "--area=monaco"), "/java/bin/java", "--sun-misc-unsafe-memory-access=allow",
		"-Dplanetiler.launcher=planetiler", "-jar", "/home/planetiler.jar", "--area=monaco")
}

func TestTrainWarmUpCache(t *testing.T) {
	cmd := parse(t, testMachine, "--aot", "train", "--area=monaco")
	assertJava(t, cmd, "/java/bin/java", "--sun-misc-unsafe-memory-access=allow", "-Dplanetiler.launcher=planetiler",
		"-Xlog:aot=error", "-XX:AOTCacheOutput=/cache/jvm-1.aot.tmp-7", "-jar", "/home/planetiler.jar", "--area=monaco")
	assertEqual(t, "trainingOutput", cmd.trainingOutput, "/cache/jvm-1.aot.tmp-7")
	assertEqual(t, "aotCache", cmd.aotCache, "/cache/jvm-1.aot")
	assertEqual(t, "javaID", cmd.javaID, "jvm-1")
	if cmd.setup {
		t.Error("--aot=train is not setup")
	}
}

func TestSetup(t *testing.T) {
	cmd := parse(t, testMachine, "setup")
	assertJava(t, cmd, "/java/bin/java", "--sun-misc-unsafe-memory-access=allow", "-Dplanetiler.launcher=planetiler",
		"-Xlog:aot=error", "-XX:AOTCacheOutput=/cache/jvm-1.aot.tmp-7", "-jar", "/home/planetiler.jar",
		"--osm_path=/home/training/monaco-latest.osm.pbf",
		"--water_polygons_path=/home/training/water_polygons.parquet",
		"--lake_centerlines_path=/home/training/lake_centerline.parquet",
		"--natural_earth_path=/home/training/natural_earth_shapefiles.zip",
		"--output=monaco.pmtiles",
		"--tmpdir=tmp")
	if !cmd.setup {
		t.Error("not setup")
	}
	assertEqual(t, "trainingOutput", cmd.trainingOutput, "/cache/jvm-1.aot.tmp-7")
	assertEqual(t, "aotCache", cmd.aotCache, "/cache/jvm-1.aot")
}

func TestJavaProfile(t *testing.T) {
	m := testMachine
	m.classpath = "/libs/a.jar"
	cmd := parse(t, m, "Profile.java", "--area=monaco")
	// the jar manifest's native access only applies to -jar
	assertJava(t, cmd, "/java/bin/java", "--sun-misc-unsafe-memory-access=allow", "-Dplanetiler.launcher=planetiler",
		"--enable-native-access=ALL-UNNAMED", "-cp", "/home/planetiler.jar:/libs/a.jar", "Profile.java", "--area=monaco")
	assertEqual(t, "aotCache", cmd.aotCache, "/cache/jvm-1-java.aot")
}

func TestExtractJar(t *testing.T) {
	noJava := testMachine
	noJava.javaHome = ""
	for _, cmdline := range [][]string{{"extract-jar"}, {"--extract-jar"}, {"--extract_jar", "--area=x"}} {
		if cmd := parse(t, noJava, cmdline...); !cmd.extractJar || cmd.java != nil {
			t.Errorf("%q: got %+v, want only extractJar", cmdline, cmd)
		}
	}
}

func TestParseArgsErrors(t *testing.T) {
	noJava := testMachine
	noJava.javaHome = ""
	for _, tt := range []struct {
		m       machine
		cmdline []string
	}{
		{testMachine, []string{"--memory"}},
		{testMachine, []string{"--area=monaco", "--jvm-args"}},
		{testMachine, []string{"--aot"}},
		{testMachine, []string{"--aot=sometimes"}},
		{noJava, []string{"--area=monaco"}},
	} {
		if _, err := parseArgs(tt.cmdline, tt.m); err == nil {
			t.Errorf("parseArgs(%q) should fail", tt.cmdline)
		}
	}
}

func TestOptionName(t *testing.T) {
	for _, tt := range []struct {
		arg, name, value string
		hasValue         bool
	}{
		{"--jvm-args=x", "jvm_args", "x", true},
		{"--JVM-Args=x", "jvm_args", "x", true},
		{"-jvm_args=x", "jvm_args", "x", true},
		{"--jvm.args=a=b", "jvm_args", "a=b", true},
		{" --memory ", "memory", "", false},
		{"memory=4g", "memory", "4g", true},
		{"memory", "", "", false},
		{"setup", "", "", false},
	} {
		name, value, hasValue := optionName(tt.arg)
		if name != tt.name || value != tt.value || hasValue != tt.hasValue {
			t.Errorf("optionName(%q) = %q, %q, %v, want %q, %q, %v",
				tt.arg, name, value, hasValue, tt.name, tt.value, tt.hasValue)
		}
	}
}

func parse(t *testing.T, m machine, cmdline ...string) command {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("the expected command lines use Unix paths")
	}
	cmd, err := parseArgs(cmdline, m)
	if err != nil {
		t.Fatal(err)
	}
	return cmd
}

func assertJava(t *testing.T, cmd command, want ...string) {
	t.Helper()
	if !slices.Equal(cmd.java, want) {
		t.Errorf("java command line\n got: %s\nwant: %s", strings.Join(cmd.java, " "), strings.Join(want, " "))
	}
}

func assertEqual(t *testing.T, what, got, want string) {
	t.Helper()
	if got != want {
		t.Errorf("%s = %q, want %q", what, got, want)
	}
}

func TestDontSaveAotCacheAfterFailedRun(t *testing.T) {
	dir := t.TempDir()
	trainingOutput := writeTestFile(t, dir, "jvm-a.aot.tmp-1", "partial")
	previous := writeTestFile(t, dir, "jvm-a.aot", "previous")

	if saveAotCache(1, trainingOutput, previous, "jvm-a") {
		t.Error("saved a cache from a failed run")
	}
	assertMissing(t, trainingOutput)
	assertContent(t, previous, "previous")
}

func TestSaveAotCacheReplacesOtherJavasCaches(t *testing.T) {
	dir := t.TempDir()
	trainingOutput := writeTestFile(t, dir, "jvm-new.aot.tmp-1", "trained")
	aotCache := filepath.Join(dir, "jvm-new.aot")
	sourceModeCache := writeTestFile(t, dir, "jvm-new-java.aot", "source mode")
	otherJava := writeTestFile(t, dir, "jvm-old.aot", "old java")
	otherJavaSourceMode := writeTestFile(t, dir, "jvm-old-java.aot", "old java")
	otherTraining := writeTestFile(t, dir, "jvm-old.aot.tmp-2", "another trainer")

	if !saveAotCache(0, trainingOutput, aotCache, "jvm-new") {
		t.Fatal("didn't save the cache")
	}
	assertContent(t, aotCache, "trained")
	assertMissing(t, trainingOutput)
	assertContent(t, sourceModeCache, "source mode")
	assertMissing(t, otherJava)
	assertMissing(t, otherJavaSourceMode)
	// a training run in progress elsewhere is left for the sweep
	assertContent(t, otherTraining, "another trainer")
}

func TestJavaBuildID(t *testing.T) {
	javaHome := t.TempDir()
	release := writeTestFile(t, javaHome, "release", `JAVA_VERSION="27"`)
	id := javaBuildID(javaHome)
	if !strings.HasPrefix(id, "jvm-") {
		t.Errorf("javaBuildID = %q, want a jvm- prefix", id)
	}
	if again := javaBuildID(javaHome); again != id {
		t.Errorf("javaBuildID changed without a Java change: %q then %q", id, again)
	}
	writeTestFile(t, javaHome, "release", `JAVA_VERSION="27.0.1"`)
	upgraded := javaBuildID(javaHome)
	if upgraded == id {
		t.Error("javaBuildID didn't change when the release file did")
	}

	// without a release file, the Java home path identifies it
	os.Remove(release)
	if javaBuildID(javaHome) == javaBuildID(t.TempDir()) {
		t.Error("javaBuildID is the same for two Java homes without a release file")
	}
}

func TestCopyFile(t *testing.T) {
	dir := t.TempDir()
	src := writeTestFile(t, dir, "planetiler.jar", "jar contents")
	dst := filepath.Join(dir, "copy", "planetiler.jar")
	os.Mkdir(filepath.Dir(dst), 0o755)

	if err := copyFile(src, dst); err != nil {
		t.Fatal(err)
	}
	assertContent(t, dst, "jar contents")
}

func TestCopyFileOntoItself(t *testing.T) {
	dir := t.TempDir()
	src := writeTestFile(t, dir, "planetiler.jar", "jar contents")
	t.Chdir(dir)

	if err := copyFile(src, "planetiler.jar"); err != nil {
		t.Fatal(err)
	}
	assertContent(t, src, "jar contents")
}

func writeTestFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func assertContent(t *testing.T, path, want string) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil {
		t.Errorf("%s: %v", path, err)
	} else if string(got) != want {
		t.Errorf("%s contains %q, want %q", path, got, want)
	}
}

func assertMissing(t *testing.T, path string) {
	t.Helper()
	if exists(path) {
		t.Errorf("%s should not exist", path)
	}
}

func assertExists(t *testing.T, path string) {
	t.Helper()
	if !exists(path) {
		t.Errorf("%s should exist", path)
	}
}
