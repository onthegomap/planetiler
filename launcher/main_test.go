package main

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestParseArgs(t *testing.T) {
	tests := []struct {
		name     string
		cmdline  []string
		wantOpts launcherOptions
		wantRest []string
	}{
		{"no args", nil, launcherOptions{aot: "auto"}, nil},
		{"planetiler args pass through", []string{"--area=monaco", "setup", "x.pmtiles"},
			launcherOptions{aot: "auto"}, []string{"--area=monaco", "setup", "x.pmtiles"}},
		{"memory with =", []string{"--memory=4g", "--area=monaco"},
			launcherOptions{memory: "4g", aot: "auto"}, []string{"--area=monaco"}},
		{"memory as next word", []string{"--memory", "4g", "--area=monaco"},
			launcherOptions{memory: "4g", aot: "auto"}, []string{"--area=monaco"}},
		{"memory quoted", []string{`--memory="2g"`}, launcherOptions{memory: "2g", aot: "auto"}, nil},
		{"memory without dashes", []string{"memory=4g"}, launcherOptions{memory: "4g", aot: "auto"}, nil},
		{"option names match like planetiler's", []string{"--MEMORY=1g", "-jvm_args=-Da=b", "--extract_jar"},
			launcherOptions{memory: "1g", jvmArgs: []string{"-Da=b"}, aot: "auto", extractJar: true}, nil},
		{"jvm args split and accumulate", []string{"--jvm-args=-Xss1m -Dx=y", "--jvm-args", "'-Da=b'"},
			launcherOptions{jvmArgs: []string{"-Xss1m", "-Dx=y", "-Da=b"}, aot: "auto"}, nil},
		{"aot", []string{"--aot=off"}, launcherOptions{aot: "off"}, nil},
		{"aot as next word", []string{"--aot", "train", "x"}, launcherOptions{aot: "train"}, []string{"x"}},
		{"extract-jar", []string{"--extract-jar"}, launcherOptions{aot: "auto", extractJar: true}, nil},
		{"verbose reaches planetiler too", []string{"--verbose", "--area=monaco"},
			launcherOptions{aot: "auto", verbose: true}, []string{"--verbose", "--area=monaco"}},
		{"verbose=true", []string{"--verbose=true"}, launcherOptions{aot: "auto", verbose: true}, []string{"--verbose=true"}},
		{"verbose=yes", []string{"--verbose=yes"}, launcherOptions{aot: "auto", verbose: true}, []string{"--verbose=yes"}},
		{"-v", []string{"-v"}, launcherOptions{aot: "auto", verbose: true}, []string{"-v"}},
		{"verbose=false", []string{"--verbose=false"}, launcherOptions{aot: "auto"}, []string{"--verbose=false"}},
		{"everything after -- goes to planetiler", []string{"--area=x", "--", "--memory=4g"},
			launcherOptions{aot: "auto"}, []string{"--area=x", "--", "--memory=4g"}},
		{"words that only look like options", []string{"memory", "data/memory=1/a.pmtiles"},
			launcherOptions{aot: "auto"}, []string{"memory", "data/memory=1/a.pmtiles"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts, rest, err := parseArgs(tt.cmdline)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(opts, tt.wantOpts) {
				t.Errorf("opts = %+v, want %+v", opts, tt.wantOpts)
			}
			if !reflect.DeepEqual(rest, tt.wantRest) {
				t.Errorf("rest = %q, want %q", rest, tt.wantRest)
			}
		})
	}
}

func TestParseArgsErrors(t *testing.T) {
	for _, cmdline := range [][]string{
		{"--memory"},
		{"--area=monaco", "--jvm-args"},
		{"--aot"},
		{"--aot=sometimes"},
		{"--aot", "sometimes"},
	} {
		if _, _, err := parseArgs(cmdline); err == nil {
			t.Errorf("parseArgs(%q) should fail", cmdline)
		}
	}
}

func TestOptionName(t *testing.T) {
	tests := []struct {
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
	}
	for _, tt := range tests {
		name, value, hasValue := optionName(tt.arg)
		if name != tt.name || value != tt.value || hasValue != tt.hasValue {
			t.Errorf("optionName(%q) = %q, %q, %v, want %q, %q, %v",
				tt.arg, name, value, hasValue, tt.name, tt.value, tt.hasValue)
		}
	}
}

func TestSaveAotCacheAfterFailedRun(t *testing.T) {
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
