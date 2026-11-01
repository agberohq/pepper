// Registers one typed Go function and calls it.
//
// Run:
//
//	go run ./example/01-hello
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

// Input and Output are ordinary structs. Tag them for both wire codecs —
// msgpack is the default, and it does not read json tags.
type Input struct {
	Text string `json:"text" msgpack:"text"`
}

type Output struct {
	Text string `json:"text" msgpack:"text"`
}

func main() {
	pp, err := pepper.New()
	if err != nil {
		log.Fatalf("new: %v", err)
	}
	defer func() { _ = pp.Stop() }()

	// The same function runs in-process: no worker script, no subprocess.
	err = pp.Register(pepper.Func("text.upper",
		func(ctx context.Context, in Input) (Output, error) {
			return Output{Text: strings.ToUpper(in.Text)}, nil
		},
	))
	if err != nil {
		log.Fatalf("register: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := pp.Start(ctx); err != nil {
		log.Fatalf("start: %v", err)
	}

	out, err := pepper.Call[Output]{
		Cap:   "text.upper",
		Input: Input{Text: "hello world"},
	}.Bind(pp).Do(ctx)
	if err != nil {
		log.Fatalf("call: %v", err)
	}

	fmt.Printf("text.upper(%q) = %q\n", "hello world", out.Text)
}
