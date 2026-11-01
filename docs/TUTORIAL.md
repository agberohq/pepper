# Pepper Tutorial

This tutorial walks you through using Pepper to build polyglot applications. You'll learn to register capabilities in multiple languages, discover plugins from directories, and use the CLI tool for inspection.

---

## 1. Getting Started

### 1.1. Install Pepper

```bash
go get github.com/agberohq/pepper
```

### 1.2. Prerequisites

| Component | Version | Needed for |
|---|---|---|
| Go | 1.25+ | The orchestrator |
| Python | 3.10+ with `msgpack` | Python capabilities |
| Julia | any, with `MsgPack.jl` | Julia capabilities |
| Node.js | any, with `@msgpack/msgpack` | Node.js capabilities |
| Rust | stable toolchain with `cargo` | Rust capabilities |

```bash
pip install msgpack  # only if you use Python capabilities
```

### 1.3. Your First Capability

Create a Go host that registers and calls a simple capability:

```go
package main

import (
    "context"
    "fmt"
    "log"

    "github.com/agberohq/pepper"
)

func main() {
    pp, err := pepper.New()
    if err != nil {
        log.Fatal(err)
    }

    // Register a Go function as a capability
    err = pp.Register(pepper.Func("hello", func(ctx context.Context, input map[string]any) (map[string]any, error) {
        name, _ := input["name"].(string)
        return map[string]any{
            "greeting": "Hello, " + name + "!",
        }, nil
    }))
    if err != nil {
        log.Fatal(err)
    }

    // Start the runtime
    ctx := context.Background()
    if err := pp.Start(ctx); err != nil {
        log.Fatal(err)
    }
    defer pp.Stop()

    // Call the capability
    result, err := pp.Call(ctx, "hello", map[string]any{
        "name": "World",
    })
    if err != nil {
        log.Fatal(err)
    }

    fmt.Println(result)
    // Output: map[greeting:Hello, World!]
}
```

---

## 2. Python Capabilities

### 2.1. A Simple Python Script

Create `caps/echo.py`:

```python
# pepper:name = text.echo
# pepper:description = Echo back the input text
# pepper:groups = text

def setup(config):
    pass

def run(inputs):
    return {"echo": inputs.get("text", "")}
```

Register it from Go:

```go
pp.Register(pepper.Script("text.echo", "./caps/echo.py"))
```

### 2.2. A Python Class Capability

Create `caps/summarize.py`:

```python
# pepper:name = text.summarize
# pepper:description = Summarize long text
# pepper:groups = text,ai
# pepper:timeout = 60s

class Summarizer:
    def setup(self, config):
        self.max_length = config.get("max_length", 200)

    def run(self, inputs):
        text = inputs.get("text", "")
        # Simple truncation as an example
        summary = text[:self.max_length] + "..."
        return {"summary": summary, "length": len(summary)}
```

### 2.3. Multiple Capabilities from One Directory

Instead of registering each script individually, use `Attach()`:

```go
// Discovers all scripts in ./caps and subdirectories
pp.Register(pepper.Attach("./caps"))
```

This automatically reads `pepper:` headers and registers each script with its declared name, groups, timeout, and description.

---

## 3. JavaScript / Node.js Capabilities

### 3.1. A Node.js Script

Create `caps/search.js`:

```javascript
// pepper:name = search.web
// pepper:description = Search the web
// pepper:groups = search

async function run(inputs) {
    const query = inputs.query;
    // Simulated search
    return {
        results: [
            { title: "Result 1", url: "https://example.com" },
            { title: "Result 2", url: "https://example.org" }
        ]
    };
}

module.exports = { run };
```

Register it:

```go
pp.Register(pepper.Script("search.web", "./caps/search.js"))
```

---

## 4. Rust Capabilities

### 4.1. A Rust Capability

Create `caps/wordcount.rs`:

```rust
// pepper:deps = serde, serde_json

use pepper::capability;

capability! {
    name: "text.wordcount",
    version: "1.0.0",
    description: "Count words in text",
    groups: ["text"]
}

fn run(inputs: serde_json::Value) -> serde_json::Value {
    let text = inputs["text"].as_str().unwrap_or("");
    let count = text.split_whitespace().count();
    
    serde_json::json!({
        "word_count": count,
        "text": text
    })
}
```

Rust capabilities are compiled on first use. The `capability!` macro declares the identity — not the `pepper:name` header.

---

## 5. CLI Binary Capabilities

### 5.1. Registering a CLI Tool

```go
pp.Register(pepper.CLI(
    "audio.convert",
    "ffmpeg",
    "-i", "{input}",
    "-codec:a", "libmp3lame",
    "{output}",
).With(
    cli.InputTempFile(),
    cli.OutputTempFile(),
))
```

### 5.2. Argument Placeholders

| Placeholder | Meaning |
|---|---|
| `{input}` | Path to the input temp file |
| `{output}` | Path to the output temp file |
| `{cap}` | The capability name |
| `{field_name}` | Value of `field_name` from the input |

---

## 6. Plugin Discovery with `Attach()`

### 6.1. Basic Discovery

Discover all scripts in a directory:

```go
// Static header parsing, recursive by default
pp.Register(pepper.Attach("./plugins"))
```

### 6.2. Including Executables

Enable describe-flag probing for compiled binaries:

```go
// Scripts + executable probing
pp.Register(pepper.Attach("./plugins").Probe())
```

### 6.3. Filtering

```go
// Only Python files, top-level only
pp.Register(pepper.Attach("./plugins").Flat().Glob("*.py"))

// Exclude test files
pp.Register(pepper.Attach("./plugins").Exclude("test_*.py"))

// Custom filter
pp.Register(pepper.Attach("./plugins").Filter(func(path string) bool {
    return !strings.Contains(path, "vendor")
}))

// Limit recursion depth
pp.Register(pepper.Attach("./plugins").MaxDepth(2))
```

### 6.4. Metadata Overrides

```go
// Override groups for all discovered capabilities
pp.Register(pepper.Attach("./plugins").Groups("external"))

// Prepend description
pp.Register(pepper.Attach("./plugins").Description("Auto-discovered plugin: "))
```

### 6.5. Security: Scripts Only

In restricted environments, skip executable probing:

```go
// Static parsing only — no subprocess execution
pp.Register(pepper.Attach("./plugins").ScriptsOnly())
```

---

## 7. HTTP and MCP Services

### 7.1. HTTP Adapter

```go
pp.Register(pepper.HTTP("weather.api", "http://api.weather.com/v1"))
```

### 7.2. MCP Server Auto-Registration

> **Status:** specified but **not implemented yet**. `Attach(...).MCP(url)` exists and returns an explicit "not implemented yet" error rather than registering something broken. The working options today are `pepper.MCP(name, url).Tool(toolName)` and `pp.AdaptMCP(url)` — see §7.4.

The target behaviour is to auto-discover every tool from an MCP server:

```go
// Will auto-register all tools once implemented
pp.Register(pepper.Attach("./plugins").MCP("http://localhost:3000/mcp"))
```

Each tool would then be registered as an individual capability with a derived name like `mcp.http-localhost-3000-mcp.get_weather` (the URL slug keeps the scheme: `http-localhost-3000-mcp`).

### 7.3. MCP with Custom Configuration

> **Status:** the builder methods below exist; the discovery behind them does not yet.

```go
// Custom name prefix
pp.Register(pepper.Attach("./plugins").MCP("http://localhost:3000/mcp").MCPName("my-tools"))

// With authentication headers
pp.Register(pepper.Attach("./plugins").MCP("http://localhost:3000/mcp").MCPAuth(
    map[string]string{"Authorization": "Bearer sk-..."},
))

// Filter tools and assign groups
pp.Register(pepper.Attach("./plugins").MCP("http://localhost:3000/mcp").
    Glob("search_*").
    Exclude("admin_*").
    Groups("external"),
)
```

### 7.4. Using an MCP Server Today

```go
// One capability per tool, named by you
pp.Register(pepper.MCP("weather", "http://localhost:3000/mcp").Tool("get_weather"))

// One wildcard capability for the whole server
pp.AdaptMCP("http://localhost:3000/mcp")
```

---

## 8. Calling Capabilities

### 8.1. Basic Call

```go
result, err := pp.Call(ctx, "text.echo", map[string]any{
    "text": "Hello, Pepper!",
})
```

### 8.2. Typed Call

```go
type EchoResult struct {
    Echo string `json:"echo"`
}

result, err := pepper.Call[EchoResult]{
    Cap: "text.echo",
}.Bind(pp).Do(ctx, map[string]any{
    "text": "Hello",
})
```

### 8.3. Calling with Deadline

```go
ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
defer cancel()

result, err := pp.Call(ctx, "search.web", map[string]any{
    "query": "Pepper runtime",
})
```

---

## 9. The Pepper CLI Tool

The `pepper` CLI provides inspection and monitoring capabilities.

### 9.1. Installation

```bash
go install ./cmd/pepper
```

### 9.2. Available Commands

```bash
pepper --help
```

| Command | Description |
|---|---|
| `pepper plugins` | List registered capabilities |
| `pepper status` | Show runtime health overview |
| `pepper inspect` | Stream live wire events |
| `pepper metrics` | Query metrics snapshot |
| `pepper schema <cap>` | Show capability schema |
| `pepper process list` | List running processes |
| `pepper process show <id>` | Show process details |
| `pepper version` | Show version info |

Every query command takes `--socket` (default `/tmp/pepper-tap.sock`) and
`-F/--format`:

| Format | Use |
|---|---|
| `table` (default) | Aligned, bordered table for humans |
| `plain` | Tab-separated, no borders — for `cut`, `awk`, `grep` |
| `json` | Machine-readable output for scripts and agents |

### 9.3. Listing Plugins

```bash
# List all capabilities (sorted by name)
pepper plugins

# Filter by group or runtime
pepper plugins --group search
pepper plugins --runtime python

# Sort by runtime or version instead of name
pepper plugins --sort runtime

# Script-friendly: one capability per line, tab-separated
pepper plugins --format plain | cut -f1,3

# Machine-readable
pepper plugins --format json
```

```
┌──────────────────┬─────────┬─────────┬─────────────────┬────────────────────────────┐
│       NAME       │ VERSION │ RUNTIME │     GROUPS      │           SOURCE           │
├──────────────────┼─────────┼─────────┼─────────────────┼────────────────────────────┤
│ audio.denoise    │ 2.1.0   │ python  │ audio,gpu       │ ./caps/audio/denoise.py    │
│ code.fmt         │ 1.0.0   │ cli     │ default         │ /usr/local/bin/gofmt       │
│ search.wikipedia │ 1.4.2   │ node    │ search,external │ ./caps/search/wikipedia.js │
└──────────────────┴─────────┴─────────┴─────────────────┴────────────────────────────┘
3 capabilities
```

### 9.4. Viewing Status

```bash
pepper status
```

```
┌───────────────────┬────────────────────────┐
│       FIELD       │         VALUE          │
├───────────────────┼────────────────────────┤
│ health            │ DEGRADED               │
│ detail            │ 1 of 6 workers is dead │
│ capabilities      │ 3                      │
│ workers           │ 6 (5 ready, 1 dead)    │
│ open circuits     │ 0                      │
│ inflight requests │ 3                      │
│ coordination      │ healthy (1ms)          │
│ stream dropped    │ 0                      │
└───────────────────┴────────────────────────┘
```

The first two rows are the point: a single verdict (`HEALTHY`, `DEGRADED`,
`UNHEALTHY`, `NO WORKERS`) plus the reason, before the raw counters. Use
`--format json` when something else should decide what "healthy" means.

### 9.5. Inspecting Live Traffic

```bash
# Stream all events
pepper inspect

# Filter by capability, group, runtime, message type or hop count
pepper inspect --filter cap=text.echo
pepper inspect --filter group=search
pepper inspect --filter type=call
pepper inspect --filter hop=">0"

# Raw JSON events
pepper inspect --format json
```

### 9.6. Viewing Schemas

```bash
# Show metadata, then the input/output JSON schemas
pepper schema text.echo
```

### 9.7. Processes

```bash
# List tracked processes with progress and elapsed time
pepper process list

# Full detail, including per-stage timing
pepper process show 01HQ8Z9K2N4P6R8T0V2X4Z6B8D
```

### 9.8. Version

```bash
pepper version
```

Reports the CLI version (settable with `-ldflags "-X …/cli.version=…"`), the
module version, the Go toolchain, the platform, and the VCS revision when the
binary was built inside a repository.

---

## 10. Writing a Self-Describing Executable

### 10.1. The Describe-Flag Protocol

A compiled binary plugin responds to `--pepper` with JSON:

```bash
$ ./my-plugin --pepper
{
  "protocol": 1,
  "name": "my-plugin",
  "version": "1.0.0",
  "description": "My plugin",
  "capabilities": [
    {
      "name": "my.action",
      "description": "Perform an action",
      "groups": ["my"],
      "invocation": {
        "args": ["--invoke", "{cap}"],
        "input": "json-stdin",
        "output": "json-stdout"
      }
    }
  ]
}
```

### 10.2. Example in Go

```go
package main

import (
    "encoding/json"
    "fmt"
    "os"
)

func main() {
    if len(os.Args) > 1 && (os.Args[1] == "--pepper" || os.Args[1] == "-pepper") {
        info := map[string]any{
            "protocol": 1,
            "name":     "my-plugin",
            "version":  "1.0.0",
            "capabilities": []map[string]any{
                {
                    "name":        "my.action",
                    "description": "Perform an action",
                    "groups":      []string{"my"},
                    "invocation": map[string]string{
                        "args":   []string{"--invoke", "{cap}"},
                        "input":  "json-stdin",
                        "output": "json-stdout",
                    },
                },
            },
        }
        json.NewEncoder(os.Stdout).Encode(info)
        os.Exit(0)
    }

    // Normal execution mode
    if len(os.Args) > 1 && os.Args[1] == "--invoke" {
        capName := os.Args[2]
        // Read JSON from stdin, write JSON to stdout
        var input map[string]any
        json.NewDecoder(os.Stdin).Decode(&input)
        result := map[string]any{"status": "ok", "cap": capName}
        json.NewEncoder(os.Stdout).Encode(result)
        return
    }

    fmt.Fprintln(os.Stderr, "Usage: my-plugin [--pepper|--invoke <cap>]")
    os.Exit(1)
}
```

### 10.3. Registering the Executable

```go
// Probe() enables describe-flag discovery
pp.Register(pepper.Attach("./bin").Probe())
```

---

## 11. Advanced Patterns

### 11.1. Mixed Discovery

Combine scripts, executables, and MCP services:

```go
pp, _ := pepper.New()

// Scripts from a directory
pp.Register(pepper.Attach("./plugins/scripts"))

// Executables from a bin directory
pp.Register(pepper.Attach("./plugins/bin").Probe())

// MCP: one capability per tool, hand-named (auto-registration is not implemented yet)
pp.Register(pepper.MCP("weather", "http://localhost:3000/mcp").Tool("get_weather"))

pp.Start(ctx)
```

### 11.2. Startup Discovery via Config

There is no `WithPluginAttach` option yet. Register discovery explicitly before
`Start()` — `Register` only snapshots the registry at boot, so this is the
supported shape:

```go
pp, err := pepper.New()
if err != nil {
    return err
}
if err := pp.Register(pepper.Attach("./plugins").Probe()); err != nil {
    return err
}
if err := pp.Start(ctx); err != nil {
    return err
}
```

(A `WithPluginDir`/`WithPluginAttach` startup option is specified in
`docs/SPEC.md` §3 but not implemented yet.)

### 11.3. Group-Based Routing

```go
// Register with groups
pp.Register(
    pepper.Script("search.web", "./caps/search.js"),
    pepper.Groups("search", "external"),
)

// Call only capabilities in the "search" group
schemas := pp.Schemas()
for _, s := range schemas {
    if contains(s.Groups, "search") {
        fmt.Println(s.Name, "is in the search group")
    }
}
```

### 11.4. Structured Tool Calling

Pepper's `Tools()` endpoint returns capability schemas with `name`, `description`, `inputSchema`, and `outputSchema`. Any consumer that understands structured tool definitions can use them — LLM agents, dynamic UI builders, workflow engines, etc.

```go
tools := pp.Tools()
// Pass `tools` to any tool-calling consumer
```

The schemas are populated from `pepper:` headers, describe-flag responses, or MCP `tools/list`.

---

## 12. Error Handling

### 12.1. Discovery Errors

```go
err := pp.Register(pepper.Attach("./plugins"))
if err != nil {
    log.Printf("Discovery error: %v", err)
}
```

Current semantics (see `docs/SPEC.md` §11.2): a script that fails to **parse** is
skipped and recorded; a capability that fails **validation** (bad name, bad
invocation contract) fails the whole `Register`, so a directory is all-or-nothing
at registration time. Per-plugin aggregation is specified but not implemented yet,
so the comment "valid plugins are still registered" would be wrong today.

### 12.2. Fail-Fast Mode

Not implemented yet. There is no `FailOnPluginError` option; `Register` already
fails the whole call on any validation error, which is the fail-fast behaviour.

### 12.3. Call Errors

```go
result, err := pp.Call(ctx, "text.echo", map[string]any{"text": "hello"})
if err != nil {
    // Error includes capability name, runtime, and underlying cause
    log.Printf("Call failed: %v", err)
}
```

---

## 13. Next Steps

- Read the [full specification](SPEC.md) for protocol details.
- Explore the [example directory](../example) for complete projects.
- Check the [Go reference](https://pkg.go.dev/github.com/agberohq/pepper) for API documentation.
- Look at the [runtime workers](../runtime) for language-specific implementation details.
