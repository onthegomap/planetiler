package main

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"syscall"
)

// `payload` (gzipped tar) and `payloadID` come from the generated
// payload_<goos>_<goarch>.go file, or unbundled.go for builds without one.

func main() {
	opts, rest, err := parseArgs(os.Args[1:])
	check(err)
	aot := opts.aot

	// `planetiler extract-jar` or `--extract-jar` both work
	if opts.extractJar || (len(rest) > 0 && rest[0] == "extract-jar") {
		if payload == nil {
			// Unbundled builds install the release jar as is, with the native libraries for every platform.
			check(copyFile(filepath.Join(must(executableDir()), "planetiler.jar"), "planetiler.jar"))
			fmt.Println("wrote planetiler.jar")
			return
		}
		check(extract(".", func(name string) bool { return name == "planetiler.jar" }))
		fmt.Println("wrote planetiler.jar, which only includes the native libraries for " + runtime.GOOS + "/" +
			runtime.GOARCH + " (download release planetiler.jar for all platform support)")
		return
	}

	home, cache := install()
	javaHome := findJava(home)
	java := filepath.Join(javaHome, "bin", "java")
	if runtime.GOOS == "windows" {
		java += ".exe"
	}
	sweepOldInstalls(cache)
	unlock := lock(cache)
	jar := filepath.Join(home, "planetiler.jar")
	launch := []string{"-jar", jar}
	// The JVM only uses a warm-up AOT cache with the Java build that trained it, so each Java gets its own. After a Java
	// upgrade, runs go without one (and planetiler suggests `planetiler setup`) instead of warning about a stale one.
	javaID := javaBuildID(javaHome)
	aotCache := filepath.Join(cache, javaID+".aot")
	if len(rest) > 0 && strings.HasSuffix(rest[0], ".java") {
		// Java source mode: compile and run the profile with planetiler on the classpath.
		cp := jar
		if extra := os.Getenv("PLANETILER_CLASSPATH"); extra != "" {
			cp += string(os.PathListSeparator) + extra
		}
		// The jar manifest's Enable-Native-Access only applies to -jar.
		launch = []string{"--enable-native-access=ALL-UNNAMED", "-cp", cp}
		// The JVM rejects a cache trained with -jar in source mode, so these runs share their own. It holds the JDK,
		// compiler and planetiler classes but not the profile's, so training on one profile speeds up all of them.
		aotCache = filepath.Join(cache, javaID+"-java.aot")
	}
	// Concurrent trainers each write their own file and rename it into place, so no JVM ever sees a partial cache.
	trainingOutput := fmt.Sprintf("%s.tmp-%d", aotCache, os.Getpid())

	// Later flags win in the JVM: this default < JAVA_OPTS < --memory < --jvm-args.
	// msgpack still uses sun.misc.Unsafe memory access, which makes Java print a deprecation warning on every run.
	args := []string{java, "--sun-misc-unsafe-memory-access=allow"}
	args = append(args, strings.Fields(os.Getenv("JAVA_OPTS"))...)
	if opts.memory != "" {
		args = append(args, "-Xmx"+opts.memory)
	}
	args = append(args, opts.jvmArgs...)
	// Tells planetiler it runs under the launcher, and the name to show in help (`planetiler ...` instead of
	// `java -jar ...`).
	args = append(args, "-Dplanetiler.launcher="+filepath.Base(os.Args[0]))
	if opts.verbose {
		args = append(args, "-showversion")
	}

	// `planetiler setup` trains the warm-up AOT cache on the Monaco test data bundled in the launcher, with no network
	// access, so later runs start faster. Rerunning it trains a new one.
	setup := len(rest) > 0 && rest[0] == "setup"
	workDir := ""
	if setup {
		if payload != nil {
			fmt.Fprintln(os.Stderr, "planetiler is unpacked in", cache)
		}
		// An empty working directory, so files the run writes relative to it don't end up next to the user's files
		var err error
		workDir, err = os.MkdirTemp("", "planetiler-setup-")
		check(err)
		data := filepath.Join(home, "training")
		rest = []string{
			"--osm_path=" + filepath.Join(data, "monaco-latest.osm.pbf"),
			"--water_polygons_path=" + filepath.Join(data, "water_polygons.parquet"),
			"--lake_centerlines_path=" + filepath.Join(data, "lake_centerline.parquet"),
			"--natural_earth_path=" + filepath.Join(data, "natural_earth_shapefiles.zip"),
			"--output=" + filepath.Join(workDir, "monaco.pmtiles"),
			"--tmpdir=" + filepath.Join(workDir, "tmp"),
		}
		aot = "train"
	}

	switch {
	case aot == "train":
		fmt.Fprintln(os.Stderr, "Training the warm-up AOT cache...")
		// Hides the JVM's dozens of warnings about classes it leaves out of the cache (e.g. log4j's optional features).
		args = append(args, "-Xlog:aot=error", "-XX:AOTCacheOutput="+trainingOutput)
	case aot == "auto" && exists(aotCache):
		args = append(args, "-XX:AOTCache="+aotCache)
	}
	args = append(args, launch...)
	args = append(args, rest...)

	if opts.verbose {
		fmt.Fprintln(os.Stderr, strings.Join(args, " "))
	}
	cmd := exec.Command(args[0], args[1:]...)
	var setupLog bytes.Buffer
	if setup {
		// The training run's own logs only matter when it fails.
		cmd.Dir, cmd.Stdout, cmd.Stderr = workDir, &setupLog, &setupLog
	} else {
		cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	}
	code := run(cmd)

	// Saving the cache is all `setup` is for, so it fails without one. A real run with --aot=train keeps its own result.
	if aot == "train" && !saveAotCache(code, trainingOutput, aotCache, javaID) && setup && code == 0 {
		code = 1
	}
	if setup {
		os.RemoveAll(workDir)
		if code != 0 {
			os.Stderr.Write(setupLog.Bytes())
		}
	}
	unlock()
	os.Exit(code)
}

// launcherOptions are the options the launcher handles itself.
type launcherOptions struct {
	memory     string
	jvmArgs    []string
	aot        string
	extractJar bool
	verbose    bool
}

// parseArgs splits the command line into the launcher's options and the arguments to pass to planetiler. Launcher
// options are intercepted anywhere and never reach planetiler, except --verbose, which both use. They are matched like
// planetiler matches its options, so no spelling of one reaches planetiler as an unknown option.
func parseArgs(cmdline []string) (opts launcherOptions, rest []string, err error) {
	opts.aot = "auto"
	for i := 0; i < len(cmdline); i++ {
		if cmdline[i] == "--" {
			rest = append(rest, cmdline[i:]...)
			break
		}
		name, value, hasValue := optionName(cmdline[i])
		takesValue := name == "memory" || name == "jvm_args" || name == "aot"
		if takesValue && !hasValue {
			if i+1 == len(cmdline) {
				return opts, nil, fmt.Errorf("%s needs a value", cmdline[i])
			}
			i++
			value = cmdline[i]
		}
		switch name {
		case "extract_jar":
			opts.extractJar = true
		case "memory":
			opts.memory = unquote(value)
		case "jvm_args":
			opts.jvmArgs = append(opts.jvmArgs, strings.Fields(unquote(value))...)
		case "aot":
			opts.aot = value
		default:
			// planetiler reads --verbose, -v and their true values the same way
			if name == "verbose" || cmdline[i] == "-v" {
				opts.verbose = !hasValue || slices.Contains([]string{"true", "yes", "on", "1"}, strings.ToLower(value))
			}
			rest = append(rest, cmdline[i])
		}
	}
	if opts.aot != "auto" && opts.aot != "off" && opts.aot != "train" {
		return opts, nil, fmt.Errorf("--aot must be auto, off or train, got %q", opts.aot)
	}
	return opts, rest, nil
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
// unbundled builds) JAVA_HOME, which the Homebrew formula sets to its openjdk. The bundled runtime wins over JAVA_HOME
// because JAVA_HOME often points at an older Java.
func findJava(home string) string {
	if dir := os.Getenv("PLANETILER_JAVA_HOME"); dir != "" {
		return dir
	}
	if bundled := filepath.Join(home, "runtime"); exists(bundled) {
		return bundled
	}
	dir := os.Getenv("JAVA_HOME")
	if dir == "" {
		check(fmt.Errorf("planetiler needs Java 25 or later: set JAVA_HOME or PLANETILER_JAVA_HOME"))
	}
	return dir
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
