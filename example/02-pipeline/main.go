// Composes capabilities into a pipeline and watches it run stage by stage.
//
// Run:
//
//	go run ./example/02-pipeline
//
// Needs: nothing but Go.
package main

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"

	pepper "github.com/agberohq/pepper"
)

// text is the payload shape used by every stage. Both tags matter: msgpack is
// the default codec and ignores json tags, so a json-only struct would travel
// as "Text" and the transform below would not find in["text"].
type text struct {
	Text string `json:"text" msgpack:"text"`
}

func main() {
	pp, err := pepper.New(pepper.WithTracking(true))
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

	// A pipeline is just capabilities plus inline steps, in order.
	err = pp.Compose("text.pipeline",
		pepper.Pipe("text.upper"),
		pepper.Transform(func(in map[string]any) (map[string]any, error) {
			s, _ := in["text"].(string)
			return map[string]any{"text": "~" + s + "~"}, nil
		}),
		pepper.Pipe("text.reverse"),
	)
	if err != nil {
		log.Fatalf("compose: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := pp.Start(ctx); err != nil {
		log.Fatalf("start: %v", err)
	}

	// Execute returns a handle you can watch, wait on, and inspect afterwards.
	proc, err := pepper.Call[text]{
		Cap:   "text.pipeline",
		Input: text{Text: "hello"},
	}.Bind(pp).Execute(ctx)
	if err != nil {
		log.Fatalf("execute: %v", err)
	}
	fmt.Printf("process %s started\n", proc.ID())

	go func() {
		for ev := range proc.Events() {
			fmt.Printf("  %-10s %-18s %dms\n", ev.Status, ev.Stage, ev.DurationMs)
		}
	}()

	result, err := proc.Wait(ctx)
	if err != nil {
		log.Fatalf("wait: %v", err)
	}
	fmt.Printf("result: %q\n", result.Text)

	state := proc.State()
	fmt.Printf("state:  %s (%d%%, %d stages)\n", state.Status, state.PercentDone, len(state.Actions))
}
