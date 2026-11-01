// Discovers a Python capability from its pepper: header and calls it.
//
// Run:
//
//	go run ./example/03-scripts
//
// Needs: python3 with msgpack (pip install msgpack). The example checks first
// and exits cleanly if it is missing.
package main

import (
	"context"
	"fmt"
	"log"
	"os/exec"
	"path/filepath"
	"runtime"
	"time"

	pepper "github.com/agberohq/pepper"
)

func main() {
	if err := exec.Command("python3", "-c", "import msgpack").Run(); err != nil {
		log.Printf("skipping: python3 with msgpack is required (%v)", err)
		return
	}

	// Paths are resolved from this file, so the example works from any cwd.
	capsDir := filepath.Join(dir(), "caps")

	// Script runtimes speak msgpack, so that has to be the codec. They also need
	// at least one worker configured — without WithWorkers there is no Python
	// worker to load the capability, and Start just waits until it times out.
	pp, err := pepper.New(
		pepper.WithCodec(pepper.CodecMsgPack),
		pepper.WithWorkers(pepper.NewWorker("w-scripts").Groups("default")),
	)
	if err != nil {
		log.Fatalf("new: %v", err)
	}
	defer func() { _ = pp.Stop() }()

	// Attach reads the pepper: header at the top of each script.
	if err := pp.Register(pepper.Attach(capsDir)); err != nil {
		log.Fatalf("attach: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := pp.Start(ctx); err != nil {
		log.Fatalf("start: %v", err)
	}

	for _, s := range pp.Capabilities(ctx) {
		fmt.Printf("found %-16s runtime=%-7s %s\n", s.Name, s.Runtime, s.Description)
	}

	out, err := pepper.Call[reply]{
		Cap:   "text.greet",
		Input: map[string]any{"who": "pepper"},
	}.Bind(pp).Do(ctx)
	if err != nil {
		log.Fatalf("call: %v", err)
	}
	fmt.Printf("text.greet → %q\n", out.Text)
}

type reply struct {
	Text string `json:"text" msgpack:"text"`
}

// dir returns the directory this file lives in.
func dir() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Dir(file)
}
