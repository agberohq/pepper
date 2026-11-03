// Starts a host with the wire tap enabled, so the CLI has something to talk to.
//
// Run this in one terminal:
//
//	go run ./example/08-inspector
//
// and then, in another:
//
//	go run ./cmd/pepper plugins   --socket /tmp/pepper-tap.sock
//	go run ./cmd/pepper status    --socket /tmp/pepper-tap.sock
//	go run ./cmd/pepper process list --socket /tmp/pepper-tap.sock
//	go run ./cmd/pepper schema text.reverse --socket /tmp/pepper-tap.sock
//
// The tap speaks the shared inspector grammar, so TCP works too — useful when
// the CLI is in another terminal, container, or behind an ssh -L tunnel:
//
//	PEPPER_TAP=tcp://127.0.0.1:9100 go run ./example/08-inspector
//	go run ./cmd/pepper plugins --socket tcp://127.0.0.1:9100
//
// Set PEPPER_MESH to announce the tap on a coordination backend, which is what
// lets `--socket mesh` find it from another machine:
//
//	PEPPER_MESH=redis://127.0.0.1:6379 go run ./example/08-inspector
//	go run ./cmd/pepper plugins --socket mesh
//
// Needs: nothing but Go (plus Redis or NATS for the mesh part). Ctrl-C stops it,
// removes the socket and withdraws the announcement.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	pepper "github.com/agberohq/pepper"
)

const socketPath = "/tmp/pepper-tap.sock"

type text struct {
	Text string `json:"text" msgpack:"text"`
}

func main() {
	// Override the path if /tmp is unsuitable on your platform.
	sock := os.Getenv("PEPPER_TAP")
	if sock == "" {
		sock = socketPath
	}

	opts := []pepper.Option{
		// This is the option the CLI assumes exists. Without it nothing creates
		// the socket, and every `pepper ... --socket` command fails to connect.
		pepper.WithInspector(sock),
		pepper.WithTracking(true),
	}

	// PEPPER_MESH turns on distributed mode: the tap announces itself to the
	// coordination backend, so `pepper plugins --socket mesh` can find it from
	// another machine — no socket path to pass around.
	if mesh := os.Getenv("PEPPER_MESH"); mesh != "" {
		opts = append(opts, pepper.WithCoordDSN(mesh))
		fmt.Printf("announcing to %s\n", mesh)
	}

	pp, err := pepper.New(opts...)
	if err != nil {
		log.Fatalf("new: %v", err)
	}
	defer func() { _ = pp.Stop() }()

	register := func(cap string, fn func(string) string) {
		if err := pp.Register(pepper.Func(cap,
			func(ctx context.Context, in text) (text, error) {
				return text{Text: fn(in.Text)}, nil
			},
		)); err != nil {
			log.Fatalf("register %s: %v", cap, err)
		}
	}
	register("text.upper", strings.ToUpper)
	register("text.reverse", func(s string) string {
		r := []rune(s)
		for i, j := 0, len(r)-1; i < j; i, j = i+1, j-1 {
			r[i], r[j] = r[j], r[i]
		}
		return string(r)
	})

	if err := pp.Compose("text.slow",
		pepper.Pipe("text.upper"),
		pepper.Transform(func(in map[string]any) (map[string]any, error) {
			time.Sleep(1500 * time.Millisecond) // so `process list` has something in flight
			return in, nil
		}),
		pepper.Pipe("text.reverse"),
	); err != nil {
		log.Fatalf("compose: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	if err := pp.Start(ctx); err != nil {
		log.Fatalf("start: %v", err)
	}

	fmt.Printf("listening on %s\n", sock)
	fmt.Printf("try: go run ./cmd/pepper plugins --socket %s\n", sock)

	// Keep a pipeline running so process list/show show real data.
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(3 * time.Second):
				_, _ = pepper.Call[text]{
					Cap:   "text.slow",
					Input: text{Text: "tick"},
				}.Bind(pp).Execute(ctx)
			}
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop
	fmt.Println("\nstopping")
}
