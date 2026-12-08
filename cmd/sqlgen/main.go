package main

import (
	"bytes"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime/debug"

	"github.com/CAFxX/sqlgen/internal/gen"
)

var exitFunc = os.Exit

func main() {
	exitFunc(run(os.Args[1:], "", os.Stdout, os.Stderr))
}

// versionString reports the module version the binary was built from ("go install ...@v0.3.1"), or
// "(devel)" for local builds and when no build information is available.
func versionString(info *debug.BuildInfo) string {
	if info == nil || info.Main.Version == "" {
		return "sqlgen (devel)"
	}
	return "sqlgen " + info.Main.Version
}

// run is the command: relative -config and -out paths are resolved against dir (empty: the working
// directory of the process).
func run(args []string, dir string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("sqlgen", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var (
		cfgPath     string
		outPath     string
		toStdout    bool
		checkMode   bool
		showVersion bool
	)

	fs.StringVar(&cfgPath, "config", "sqlgen.yaml", "path to sqlgen YAML configuration file")
	fs.StringVar(&outPath, "out", "", "optional override for generated Go output file path")
	fs.BoolVar(&toStdout, "stdout", false, "write generated Go code to stdout instead of disk")
	fs.BoolVar(&checkMode, "check", false, "CI verification mode: compare generated code against disk without writing")
	fs.BoolVar(&showVersion, "version", false, "print sqlgen version and exit")

	if err := fs.Parse(args); err != nil {
		return 2
	}

	if showVersion {
		info, _ := debug.ReadBuildInfo()
		_, _ = fmt.Fprintln(stdout, versionString(info))
		return 0
	}

	if fs.NArg() > 0 {
		_, _ = fmt.Fprintf(stderr, "sqlgen: unexpected argument %q (the configuration file is given with -config)\n", fs.Arg(0))
		return 2
	}

	if toStdout && checkMode {
		_, _ = fmt.Fprintf(stderr, "sqlgen: -stdout and -check are mutually exclusive\n")
		return 2
	}

	cfgPath, outPath = within(dir, cfgPath), within(dir, outPath)

	if !toStdout && !checkMode {
		if err := gen.GenerateFromYAMLFile(cfgPath, outPath); err != nil {
			reportErr(stderr, err)
			return 1
		}
		return 0
	}

	cfg, err := gen.ParseYAMLFile(cfgPath)
	if err != nil {
		reportErr(stderr, err)
		return 1
	}

	src, err := gen.Generate(cfg)
	if err != nil {
		reportErr(stderr, err)
		return 1
	}

	if toStdout {
		if _, err := stdout.Write(src); err != nil {
			_, _ = fmt.Fprintf(stderr, "sqlgen: write stdout: %v\n", err)
			return 1
		}
		return 0
	}

	targetOut, err := gen.OutputPath(cfgPath, cfg, outPath)
	if err != nil {
		reportErr(stderr, err)
		return 1
	}
	existing, err := os.ReadFile(targetOut)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "sqlgen: -check failed: cannot read %s: %v (run sqlgen -config %s to regenerate)\n", targetOut, err, cfgPath)
		return 2
	}
	if !bytes.Equal(existing, src) {
		_, _ = fmt.Fprintf(stderr, "sqlgen: -check failed: %s is out of date with %s (run sqlgen -config %s to regenerate)\n", targetOut, cfgPath, cfgPath)
		return 2
	}
	return 0
}

// within resolves a path given on the command line against dir.
func within(dir, path string) string {
	if dir == "" || path == "" || filepath.IsAbs(path) {
		return path
	}
	return filepath.Join(dir, path)
}

// reportErr prints a library error, which says what it is about: "file:line: message" for the
// configuration, else prefixed with "sqlgen: ".
func reportErr(w io.Writer, err error) {
	_, _ = fmt.Fprintln(w, err)
}
