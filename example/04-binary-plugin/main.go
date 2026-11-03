// Discovers a compiled plugin by probing it with a describe flag.
//
// Run:
//
//	go run ./example/04-binary-plugin
//
// The plugin's source is right next to this file, in plugin/main.go. It is built
// into a temp directory first, because the thing being demonstrated is a
// *compiled* executable — not a checked-in blob.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"time"

	pepper "github.com/agberohq/pepper"
)

func main() {
	// Build the plugin: go run ./example/04-binary-plugin/plugin is a main
	// package, so this drops a real binary where Attach can find it.
	binDir, err := os.MkdirTemp("", "pepper-plugin-")
	if err != nil {
		log.Fatalf("temp dir: %v", err)
	}
	defer func() { _ = os.RemoveAll(binDir) }()

	bin := filepath.Join(binDir, "wordcount")
	build := exec.Command("go", "build", "-o", bin, filepath.Join(dir(), "plugin"))
	build.Stdout, build.Stderr = os.Stderr, os.Stderr
	if err := build.Run(); err != nil {
		log.Fatalf("build plugin: %v", err)
	}
	fmt.Printf("built plugin: %s\n", bin)

	pp, err := pepper.New()
	if err != nil {
		log.Fatalf("new: %v", err)
	}
	defer func() { _ = pp.Stop() }()

	// Probe() tries the describe flags on everything executable it finds.
	// Files that do not answer are skipped, not treated as errors.
	if err := pp.Register(pepper.Attach(binDir).Probe()); err != nil {
		log.Fatalf("attach: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := pp.Start(ctx); err != nil {
		log.Fatalf("start: %v", err)
	}

	for _, s := range pp.Capabilities(ctx) {
		fmt.Printf("%-18s runtime=%-4s %s\n", s.Name, s.Runtime, s.Description)
	}

	// The CLI runtime parses the plugin's JSON output, so numbers arrive as
	// float64 — decode into a map instead of a struct with an int field.
	out, err := pepper.Call[map[string]any]{
		Cap:   "text.wordcount",
		Input: map[string]any{"text": "one two three four"},
	}.Bind(pp).Do(ctx)
	if err != nil {
		log.Fatalf("call: %v", err)
	}
	fmt.Printf("text.wordcount → %v words\n", out["words"])
}

func dir() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Dir(file)
}
