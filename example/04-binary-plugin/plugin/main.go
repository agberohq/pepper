// The plugin itself.
//
// It knows nothing about Pepper: a plugin is just a process that describes
// itself when asked and runs a capability when told to. The example builds this
// file into a temporary directory and probes the resulting binary.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
)

const describe = `{
  "protocol": 1,
  "name": "wordcount.plugin",
  "version": "1.0.0",
  "description": "Example plugin: counts words",
  "capabilities": [
    {
      "name": "text.wordcount",
      "version": "1.0.0",
      "description": "Count words in a piece of text",
      "invocation": {
        "args": ["{cap}"],
        "input": "json-stdin",
        "output": "json-stdout"
      }
    }
  ]
}`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: wordcount --pepper | wordcount text.wordcount")
		os.Exit(2)
	}

	switch os.Args[1] {
	case "--pepper", "-pepper":
		// Describe: identity + how to invoke. No side effects.
		fmt.Println(describe)

	case "text.wordcount":
		var in struct {
			Text string `json:"text"`
		}
		if err := json.NewDecoder(os.Stdin).Decode(&in); err != nil {
			fmt.Fprintf(os.Stderr, "wordcount: read input: %v\n", err)
			os.Exit(1)
		}
		out, err := json.Marshal(map[string]int{"words": len(strings.Fields(in.Text))})
		if err != nil {
			fmt.Fprintf(os.Stderr, "wordcount: encode output: %v\n", err)
			os.Exit(1)
		}
		fmt.Println(string(out))

	default:
		fmt.Fprintf(os.Stderr, "wordcount: unknown capability %q\n", os.Args[1])
		os.Exit(2)
	}
}
