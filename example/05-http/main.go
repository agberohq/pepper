// Wraps an HTTP service as a capability using a built-in adapter.
//
// Run:
//
//	go run ./example/05-http
//
// Needs: nothing — the "remote" service is an httptest server in this process.
// Point it at a real endpoint by swapping srv.URL for the service's base URL.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"time"

	pepper "github.com/agberohq/pepper"
)

func main() {
	// Stand-in for an Ollama-compatible API. The Ollama adapter POSTs to
	// /api/generate and lifts "response" into "text" for us.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/generate" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"model":    "demo",
			"response": "pong",
			"done":     true,
		})
	}))
	defer srv.Close()

	pp, err := pepper.New()
	if err != nil {
		log.Fatalf("new: %v", err)
	}
	defer func() { _ = pp.Stop() }()

	// The adapter decides the request shape; Pepper handles routing, timeouts
	// and the response. No worker script, no subprocess.
	err = pp.Register(pepper.HTTP("demo.chat", srv.URL).
		With(pepper.Ollama).
		Timeout(5 * time.Second))
	if err != nil {
		log.Fatalf("register: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := pp.Start(ctx); err != nil {
		log.Fatalf("start: %v", err)
	}

	out, err := pepper.Call[map[string]any]{
		Cap:   "demo.chat",
		Input: map[string]any{"prompt": "ping"},
	}.Bind(pp).Do(ctx)
	if err != nil {
		log.Fatalf("call: %v", err)
	}
	fmt.Printf("demo.chat → %v\n", out["text"])
}
