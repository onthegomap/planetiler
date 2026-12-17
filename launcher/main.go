package main

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
)

// `payload` (gzipped tar) and `payloadID` come from the generated
// payload_<goos>_<goarch>.go file, or unbundled.go for builds without one.

func main() {
	home, cache := install()
	cmd, err := parseArgs(os.Args[1:], thisMachine(home, cache))
	check(err)

	if cmd.extractJar {
		check(copyFile(filepath.Join(home, "planetiler.jar"), "planetiler.jar"))
		if payload == nil {
			// Unbundled builds install the release jar as is, with the native libraries for every platform.
			fmt.Println("wrote planetiler.jar")
		} else {
			fmt.Println("wrote planetiler.jar, which only includes the native libraries for " + runtime.GOOS + "/" +
				runtime.GOARCH + " (download release planetiler.jar for all platform support)")
		}
		return
	}

	sweepOldInstalls(cache)
	unlock := lock(cache)
	if cmd.setup && payload != nil {
		fmt.Fprintln(os.Stderr, "planetiler is unpacked in", cache)
	}
	if cmd.trainingOutput != "" {
		fmt.Fprintln(os.Stderr, "Training the warm-up AOT cache...")
	}
	if cmd.verbose {
		fmt.Fprintln(os.Stderr, strings.Join(cmd.java, " "))
	}
	java := exec.Command(cmd.java[0], cmd.java[1:]...)
	var setupLog bytes.Buffer
	workDir := ""
	if cmd.setup {
		// A new private directory, so the run's files don't end up next to the user's or in another run's directory
		workDir, err = os.MkdirTemp("", "planetiler-setup-")
		check(err)
		// The training run's own logs only matter when it fails.
		java.Dir, java.Stdout, java.Stderr = workDir, &setupLog, &setupLog
	} else {
		java.Stdin, java.Stdout, java.Stderr = os.Stdin, os.Stdout, os.Stderr
	}
	code := run(java)

	// Saving the cache is all `setup` is for, so it fails without one. A real run with --aot=train keeps its own result.
	if cmd.trainingOutput != "" && !saveAotCache(code, cmd.trainingOutput, cmd.aotCache, cmd.javaID) && cmd.setup &&
		code == 0 {
		code = 1
	}
	if cmd.setup {
		os.RemoveAll(workDir)
		if code != 0 {
			os.Stderr.Write(setupLog.Bytes())
		}
	}
	unlock()
	os.Exit(code)
}

// machine is what the launcher found on this computer, which together with the command line decides what it runs.
type machine struct {
	home      string // planetiler.jar, training/ and maybe runtime/
	cache     string // warm-up AOT caches
	javaHome  string // empty if there's no Java to run
	javaID    string
	javaOpts  string // JAVA_OPTS
	classpath string // PLANETILER_CLASSPATH, for .java profiles
	name      string // the launcher's file name, for planetiler's help
	pid       int
}

func thisMachine(home, cache string) machine {
	javaHome := findJava(home)
	return machine{
		home:      home,
		cache:     cache,
		javaHome:  javaHome,
		javaID:    javaBuildID(javaHome),
		javaOpts:  os.Getenv("JAVA_OPTS"),
		classpath: os.Getenv("PLANETILER_CLASSPATH"),
		name:      filepath.Base(os.Args[0]),
		pid:       os.Getpid(),
	}
}

// command is what the launcher runs.
type command struct {
	extractJar bool     // write planetiler.jar to the working directory instead of running anything
	java       []string // the java command line, starting with the java executable
	verbose    bool     // also print the java command line
	// `planetiler setup` runs quietly in a new empty working directory, shows its output only if it fails, and fails if
	// it didn't save a warm-up AOT cache.
	setup bool
	// aotCache is where this run's warm-up AOT cache is (or will be), for the Java build javaID. When the run trains
	// one, the JVM writes it to trainingOutput and the launcher moves it to aotCache if the run succeeds.
	aotCache       string
	javaID         string
	trainingOutput string
}

// parseArgs returns what the launcher runs for a command line on a machine. Launcher options are intercepted anywhere
// and never reach planetiler, except --verbose, which both use. They are matched like planetiler matches its options,
// so no spelling of one reaches planetiler as an unknown option.
func parseArgs(cmdline []string, m machine) (command, error) {
	var cmd command
	var memory string
	var jvmArgs, rest []string
	aot := "auto"
	for i := 0; i < len(cmdline); i++ {
		if cmdline[i] == "--" {
			rest = append(rest, cmdline[i:]...)
			break
		}
		name, value, hasValue := optionName(cmdline[i])
		takesValue := name == "memory" || name == "jvm_args" || name == "aot"
		if takesValue && !hasValue {
			if i+1 == len(cmdline) {
				return cmd, fmt.Errorf("%s needs a value", cmdline[i])
			}
			i++
			value = cmdline[i]
		}
		switch name {
		case "extract_jar":
			cmd.extractJar = true
		case "memory":
			memory = unquote(value)
		case "jvm_args":
			jvmArgs = append(jvmArgs, strings.Fields(unquote(value))...)
		case "aot":
			aot = value
		default:
			if name == "verbose" || (name == "v" && !strings.HasPrefix(cmdline[i], "--")) {
				cmd.verbose = verbose(value, hasValue, cmdline[i+1:])
			}
			rest = append(rest, cmdline[i])
		}
	}
	if aot != "auto" && aot != "off" && aot != "train" {
		return cmd, fmt.Errorf("--aot must be auto, off or train, got %q", aot)
	}
	// `planetiler extract-jar` or `--extract-jar` both work
	if cmd.extractJar || (len(rest) > 0 && rest[0] == "extract-jar") {
		return command{extractJar: true}, nil
	}
	if m.javaHome == "" {
		return cmd, fmt.Errorf("planetiler needs Java 25 or later: set JAVA_HOME or PLANETILER_JAVA_HOME")
	}

	java := filepath.Join(m.javaHome, "bin", "java")
	if runtime.GOOS == "windows" {
		java += ".exe"
	}
	jar := filepath.Join(m.home, "planetiler.jar")
	launch := []string{"-jar", jar}
	// The JVM only uses a warm-up AOT cache with the Java build that trained it, so each Java gets its own. After a Java
	// upgrade, runs go without one (and planetiler suggests `planetiler setup`) instead of warning about a stale one.
	cmd.javaID = m.javaID
	cmd.aotCache = filepath.Join(m.cache, m.javaID+".aot")
	if len(rest) > 0 && strings.HasSuffix(rest[0], ".java") {
		// Java source mode: compile and run the profile with planetiler on the classpath.
		cp := jar
		if m.classpath != "" {
			cp += string(os.PathListSeparator) + m.classpath
		}
		// The jar manifest's Enable-Native-Access only applies to -jar.
		launch = []string{"--enable-native-access=ALL-UNNAMED", "-cp", cp}
		// The JVM rejects a cache trained with -jar in source mode, so these runs share their own. It holds the JDK,
		// compiler and planetiler classes but not the profile's, so training on one profile speeds up all of them.
		cmd.aotCache = filepath.Join(m.cache, m.javaID+"-java.aot")
	}

	// Later flags win in the JVM: this default < JAVA_OPTS < --memory < --jvm-args.
	// Some dependencies (lz4 compression, parquet's hashing) still use sun.misc.Unsafe memory access, which makes Java
	// print a deprecation warning when they are used.
	args := []string{java, "--sun-misc-unsafe-memory-access=allow"}
	args = append(args, strings.Fields(m.javaOpts)...)
	if memory != "" {
		args = append(args, "-Xmx"+memory)
	}
	args = append(args, jvmArgs...)
	// Tells planetiler it runs under the launcher, and the name to show in help (`planetiler ...` instead of
	// `java -jar ...`).
	args = append(args, "-Dplanetiler.launcher="+m.name)
	if cmd.verbose {
		args = append(args, "-showversion")
	}

	// `planetiler setup` trains the warm-up AOT cache on the Monaco test data bundled in the launcher, with no network
	// access, so later runs start faster. Rerunning it trains a new one.
	if len(rest) > 0 && rest[0] == "setup" {
		cmd.setup = true
		data := filepath.Join(m.home, "training")
		rest = []string{
			"--osm_path=" + filepath.Join(data, "monaco-latest.osm.pbf"),
			"--water_polygons_path=" + filepath.Join(data, "water_polygons.parquet"),
			"--lake_centerlines_path=" + filepath.Join(data, "lake_centerline.parquet"),
			"--natural_earth_path=" + filepath.Join(data, "natural_earth_shapefiles.zip"),
			// relative to the run's new working directory
			"--output=monaco.pmtiles",
			"--tmpdir=tmp",
		}
		aot = "train"
	}

	switch {
	case aot == "train":
		// Concurrent trainers each write their own file and rename it into place, so no JVM ever sees a partial cache.
		cmd.trainingOutput = fmt.Sprintf("%s.tmp-%d", cmd.aotCache, m.pid)
		// Hides the JVM's dozens of warnings about classes it leaves out of the cache (e.g. log4j's optional features).
		args = append(args, "-Xlog:aot=error", "-XX:AOTCacheOutput="+cmd.trainingOutput)
	case aot == "auto" && exists(cmd.aotCache):
		args = append(args, "-XX:AOTCache="+cmd.aotCache)
	}
	cmd.java = append(append(args, launch...), rest...)
	return cmd, nil
}

// verbose returns whether planetiler reads --verbose / -v with this value as on, so the launcher prints its java command
// exactly when planetiler logs verbosely: --verbose=<true|yes|on|1>, or no value, unless the next word is a true / false
// value (`--verbose false`).
func verbose(value string, hasValue bool, next []string) bool {
	if !hasValue && len(next) > 0 {
		if on, isBoolean := booleans[strings.ToLower(next[0])]; isBoolean {
			return on
		}
	}
	return !hasValue || booleans[strings.ToLower(value)]
}

// booleans are the true / false values planetiler accepts.
var booleans = map[string]bool{
	"true": true, "yes": true, "on": true, "1": true,
	"false": false, "no": false, "off": false, "0": false,
}

// saveAotCache keeps a trained warm-up AOT cache only if the training run succeeded, since the JVM writes one even
// when the run fails early, trained on next to nothing. Returns whether it saved one.
func saveAotCache(exitCode int, trainingOutput, aotCache, javaID string) bool {
	if exitCode != 0 {
		os.Remove(trainingOutput)
		fmt.Fprintln(os.Stderr, "The run failed, so the warm-up AOT cache was not saved")
		return false
	}
	// On Windows the rename fails while another JVM has the old cache open. That one stays in use then.
	if err := os.Rename(trainingOutput, aotCache); err != nil {
		os.Remove(trainingOutput)
		fmt.Fprintln(os.Stderr, "Could not save the warm-up AOT cache:", err)
		return false
	}
	fmt.Fprintln(os.Stderr, "Saved the warm-up AOT cache to", aotCache)
	// Caches for other Java builds (from before a Java upgrade) are unlikely to be used again.
	others, _ := filepath.Glob(filepath.Join(filepath.Dir(aotCache), "*.aot"))
	for _, f := range others {
		if !strings.HasPrefix(filepath.Base(f), javaID) {
			os.Remove(f)
		}
	}
	return true
}

// findJava returns the home directory of the Java to run: PLANETILER_JAVA_HOME, else the bundled runtime, else (in
// unbundled builds) JAVA_HOME, which the Homebrew formula sets to its openjdk, or "" if none is set. The bundled runtime
// wins over JAVA_HOME because JAVA_HOME often points at an older Java.
func findJava(home string) string {
	if dir := os.Getenv("PLANETILER_JAVA_HOME"); dir != "" {
		return dir
	}
	if bundled := filepath.Join(home, "runtime"); exists(bundled) {
		return bundled
	}
	return os.Getenv("JAVA_HOME")
}

// javaBuildID identifies the Java build in javaHome by its release file, which names the exact version and vendor.
func javaBuildID(javaHome string) string {
	release, err := os.ReadFile(filepath.Join(javaHome, "release"))
	if err != nil {
		return "jvm-" + shortHash(javaHome)
	}
	return "jvm-" + shortHash(string(release))
}

// run runs cmd as a child process and returns its exit code. The launcher stays the parent instead of exec-ing the JVM
// so it can save a trained warm-up AOT cache and remove its lock file once the JVM exits.
func run(cmd *exec.Cmd) int {
	if err := cmd.Start(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	// Send termination signals to the JVM
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP, syscall.SIGQUIT)
	go func() {
		for s := range signals {
			if s != syscall.SIGQUIT {
				cmd.Process.Signal(s)
			}
		}
	}()
	cmd.Wait() // a failed run shows up in the exit code
	// Like a shell, report a JVM killed by a signal as 128 + the signal number.
	if status, ok := cmd.ProcessState.Sys().(syscall.WaitStatus); ok && status.Signaled() {
		return 128 + int(status.Signal())
	}
	return cmd.ProcessState.ExitCode()
}

// optionName returns the option an argument sets, normalized like planetiler's option names ("--JVM-Args=x" and
// "-jvm_args=x" are both "jvm_args"), and its value when written with '='. Words without leading dashes only count as
// options with a value ("memory=4g"), like in planetiler.
func optionName(arg string) (name, value string, hasValue bool) {
	key, value, hasValue := strings.Cut(strings.TrimSpace(arg), "=")
	if !hasValue && !strings.HasPrefix(key, "-") {
		return "", "", false
	}
	name = strings.NewReplacer("-", "_", ".", "_").Replace(strings.TrimLeft(key, "-"))
	return strings.ToLower(name), value, hasValue
}

func unquote(s string) string { return strings.Trim(s, "\"'") }

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// copyFile copies src to dst, unless they are the same file (which writing would truncate).
func copyFile(src, dst string) error {
	if srcInfo, dstInfo := statOrNil(src), statOrNil(dst); srcInfo != nil && dstInfo != nil && os.SameFile(srcInfo, dstInfo) {
		return nil
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	return writeFile(dst, in, 0o644)
}

func statOrNil(path string) os.FileInfo {
	info, _ := os.Stat(path)
	return info
}

func executableDir() (string, error) {
	exe, err := os.Executable()
	if err != nil {
		return "", err
	}
	// Package managers often link to the executable from their bin directory.
	exe, err = filepath.EvalSymlinks(exe)
	return filepath.Dir(exe), err
}

func must[T any](value T, err error) T {
	check(err)
	return value
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
