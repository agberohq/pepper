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

It talks to a Unix socket or a TCP port that **your application has to bind** —
the CLI is just a client:

```go
pp, err := pepper.New(pepper.WithInspector("unix:///tmp/pepper-tap.sock"))
pp, err := pepper.New(pepper.WithInspector("tcp://127.0.0.1:9100"))
```

Without that option nothing is bound, and every command fails with
`no inspector at ... Is the host running with pepper.WithInspector(...)?`
`example/08-inspector` is a host that turns it on; run it in one terminal and the
commands below in another.

`--socket` accepts the same grammar as `WithInspector`:

| Value | Meaning |
|---|---|
| `unix:///path`, `file:///path`, `/path`, `./path` | Unix socket (all spellings fold to `unix://`) |
| `tcp://127.0.0.1:9100`, `tcp://[::1]:9100` | TCP, IPv4 or bracketed IPv6 |
| `127.0.0.1:9100` | bare TCP shorthand |
| `path://tap.sock` | forces "this is a path" when there is no `/` to sniff — canonical form prints as `unix://./tap.sock` |
| `auto` (default) | resolves through the chain below |
| `name@build-worker` | one instance, by name, from the local registry |
| `mesh` | taps announced on the coordination backend |
| `redis://host:6379`, `nats://host:4222` | same, with the backend named explicitly |

### Parameters ride on the scheme

Every `://` form takes query parameters, so per-connection tuning needs no extra
flag. One key is understood by transport addresses:

| Parameter | Applies to | Meaning |
|---|---|---|
| `timeout=30s` | `unix://`, `path://`, `tcp://` | Dial and per-query deadline |

```bash
pepper plugins --socket 'tcp://127.0.0.1:9100?timeout=1s'   # give up fast
pepper metrics --socket 'unix:///tmp/tap.sock?timeout=90s'   # wait out a slow probe
```

A misspelt or unknown key is an error, not a silent default:

```
inspector address "tcp://127.0.0.1:9199?timout=1s" has unsupported parameter
"timout" — supported: timeout
```

On the server side the same parameter bounds how long a stuck client may hold a
query reply open: `pepper.WithInspector("tcp://127.0.0.1:9100?timeout=30s")`.

Coordination DSNs (`redis://`, `nats://`) take their backend's own parameters
plus `timeout`, which is the dial timeout for both. Redis spells that option
`dial_timeout`, so `?timeout=5s` is translated rather than rejected:

```bash
pepper plugins --socket 'redis://prod-redis:6379/0?timeout=2s'
pepper status  --socket 'redis://prod-redis:6379?db=2&pool_size=20'
pepper status  --socket 'nats://nats:4222?timeout=2s'
PEPPER_COORD_DSN='redis://prod-redis:6379?timeout=2s' pepper.WithCoordDSN(...)
```


`auto` is the default and resolves in order, first hit wins:

1. `PEPPER_SOCKET`, if set (operator override — always wins).
2. The local instance registry: one live instance → use it; several → list them
   and stop; none → continue.
3. Taps announced on the coordination backend, using `PEPPER_MESH` or the `coord`
   DSN stamped into a local record.
4. An error telling you to enable the inspector.

```bash
pepper plugins                        # auto: just works when one instance runs
pepper plugins --socket name@build-worker
pepper plugins --socket mesh          # across machines, via Redis or NATS
pepper status  --socket redis://prod-redis:6379
```

Every running host writes a record to
`${PEPPER_INSTANCES_DIR:-<user cache dir>/pepper/instances}/<name>.json` and
refreshes it every 30 s; a record whose process is gone is deleted on read, and
one that stops heartbeating for 60 s is reported as stale rather than dialled.
Set `pepper.WithInspectorName("build-worker")` to control the name, or leave it —
the default is `<process name>-<pid>`, unique by construction.

Enable mesh discovery by giving the host a coordination backend, which is what
makes it announce:

```go
pp, err := pepper.New(
    pepper.WithInspector("tcp://127.0.0.1:9100"),
    pepper.WithCoordDSN("redis://127.0.0.1:6379"), // also announces the tap
)
```

TCP binds loopback only; `WithInspectorPublic()` is the explicit opt-in for
anything else, because the tap has no authentication. Discovery is read-only over
the coordination backend — the CLI never writes there.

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

The tap shows the wire as you think about it: one line when a request leaves the
host (`→ req`) and one when the reply comes back (`← res`, or `← err` with the
code). `latency=` on a reply is measured from the dispatch, so it is the number
you would otherwise have to infer from two timestamps.

```
15:04:05.123 → req   01HQ8Z9K2N  text.echo            group=default  dispatch=any    hop=0
15:04:05.128 ← res   01HQ8Z9K2N  text.echo            worker=go-text_  latency=5ms hop=0
```

What reaches the tap: every dispatch the router hands to the bus, and every
inbound frame the host decodes (responses, errors, stream chunks). It is
observation only — a full buffer drops events rather than slowing a request.

Note the pipes: the inspector socket is the same one `plugins`/`status` use, so
`--socket` works here too, including `auto`, `name@`, `mesh` and `?timeout=`.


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

### 9.8. Metrics

Metrics are where the terminal earns its keep: counters, gauges and latency
percentiles in one view.

```bash
pepper metrics                               # everything, sorted by name
pepper metrics --sort value --top 10         # the ten biggest, worth a look
pepper metrics --name pepper.requests        # one family
pepper metrics --watch 2s                    # refresh in place until Ctrl-C
pepper metrics --format json                 # for a script
```

```
┌────────────────────────────┬───────────┬───────┬───────┬──────┬──────────────────────┐
│           METRIC           │   KIND    │ VALUE │ COUNT │ P95  │         TAGS         │
├────────────────────────────┼───────────┼───────┼───────┼──────┼──────────────────────┤
│ pepper.requests.inflight   │ gauge     │     1 │       │      │ cap=text.slow,group= │
│ pepper.requests.latency_ms │ histogram │  1502 │     2 │ 1502 │ cap=text.slow,group= │
│ pepper.requests.total      │ counter   │     3 │       │      │ cap=text.slow,group= │
└────────────────────────────┴───────────┴───────┴───────┴──────┴──────────────────────┘
3 metrics · 3 requests · 1 inflight · p95 1502.0ms
```

- **Counters** show a running total, **gauges** the current reading, and
  **histograms** the observation count with mean in `VALUE` and tail latency in
  `P95`. `min`, `max`, `p50` and `p99` are in `--format json`.
- What fills the table: `pepper.requests.*` (total, inflight, latency, worker
  latency, retries, hops, delivery count), `pepper.workers.*` (count, load,
  requests served, crashes, respawns, recycled), `pepper.group.size` and
  `group.dispatch_total`, `pepper.pipeline.*` (end-to-end, per-stage, errors),
  `pepper.streams.*` (active, chunks, bytes), `pepper.blobs.*` (active, bytes
  active, created, leaked), `pepper.transport.*` (bytes sent/recv, messages
  dropped, frame errors) and `pepper.callbacks.*` (total, latency, errors).
  Every constant in `internal/metrics/metrics.go` is emitted by the runtime —
  if you add one, emit it in the same change.
- `leaked_total` is the number of orphans found at **boot** (blob files a previous
  process never cleaned). It is a counter, so it stays put: a non-zero value means
  look in the blob dir, not that something is leaking right now.
- `transport.bytes_*` counts what actually crossed the wire, including frames
  between Go and workers, so it is the number to compare against the payload
  sizes you expect.
- `status` prints the same numbers as one line (`requests │ 3 total · 1 inflight ·
  p95 1502.0ms`), so health and traffic are visible together.
- With the inspector on, Pepper keeps a small in-memory sink so this works out of
  the box. Pass `pepper.WithMetrics(pepper.Noop())` to opt out, or point it at
  your own sink — an external exporter (Prometheus, for instance) is paired with
  an in-memory companion so the CLI still has numbers to show.
- Histograms keep a bounded sample window (2048 observations per metric, halved
  by decimation when full), so a long-running host does not grow without limit.

### 9.9. Version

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
