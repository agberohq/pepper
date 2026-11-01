// Turns registered capabilities into LLM tool definitions.
//
// Run:
//
//	go run ./example/07-tools
//
// Needs: nothing but Go.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"time"

	pepper "github.com/agberohq/pepper"
)

type text struct {
	Text string `json:"text" msgpack:"text"`
}

func main() {
	pp, err := pepper.New()
	if err != nil {
		log.Fatalf("new: %v", err)
	}
	defer func() { _ = pp.Stop() }()

	upper := pepper.Func("text.upper", func(ctx context.Context, in text) (text, error) {
		return text{Text: strings.ToUpper(in.Text)}, nil
	})
	if err := pp.Register(upper); err != nil {
		log.Fatalf("register: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := pp.Start(ctx); err != nil {
		log.Fatalf("start: %v", err)
	}

	schemas := pp.Capabilities(ctx)
	// Script capabilities get an InputSchema from their run() type hints. Go
	// funcs have none, so the formatters fall back to an empty object — fill in
	// Schema.InputSchema yourself if you want typed parameters.
	for i := range schemas {
		if schemas[i].InputSchema == nil {
			schemas[i].InputSchema = map[string]any{
				"type": "object",
				"properties": map[string]any{
					"text": map[string]any{"type": "string", "description": "text to transform"},
				},
				"required": []string{"text"},
			}
		}
	}

	fmt.Println("OpenAI tool definition")
	printJSON(pepper.Tools(schemas, pepper.FormatOpenAI))

	fmt.Println("\nAnthropic tool definition")
	printJSON(pepper.Tools(schemas, pepper.FormatAnthropic))
}

func printJSON(v any) {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		log.Fatalf("marshal: %v", err)
	}
	fmt.Println(string(data))
}
