// Discovers a compiled-style plugin by probing it with a describe flag.
//
// Run:
//
//	go run ./example/04-binary-plugin
//
// Needs: nothing. plugins/bin/wordcount is a POSIX shell script standing in for
// a compiled binary — same protocol, no build step.
package main

import (
	"context"
	"fmt"
	"log"
	"path/filepath"
	"runtime"
	"time"

	pepper "github.com/agberohq/pepper"
)

func main() {
	plugins := filepath.Join(dir(), "plugins")

	pp, err := pepper.New()
	if err != nil {
		log.Fatalf("new: %v", err)
	}
	defer func() { _ = pp.Stop() }()

	// Probe() tries the describe flags on everything executable it finds.
	// Files that do not answer are skipped, not treated as errors.
	if err := pp.Register(pepper.Attach(plugins).Probe()); err != nil {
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
