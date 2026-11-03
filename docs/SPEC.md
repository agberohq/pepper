# Pepper Specification

**Version:** 0.1.0 (pre-release)  
**Repository:** https://github.com/agberohq/pepper

---

## 1. Overview

Pepper is a polyglot capability runtime. It turns Python scripts, Rust and Julia code, Node.js modules, CLI binaries, HTTP APIs, MCP servers, and plain Go functions into one thing: a **capability you call by name**.

Use it for anything that can be expressed as a named operation: media processing (ffmpeg), data pipelines, search, ML inference, system administration, or calling external APIs. The runtime doesn't care what the capability does — it routes, retries, streams, and observes every call the same way.

Every call travels as a MsgPack envelope over a message bus, so routing, deadlines, retries, streaming, backpressure, and observability are implemented once in the router — not again in every wrapper.

### 1.1. Core Concepts

- **Capability:** A named, invocable unit of work. Capabilities are registered at startup and called by name at runtime.
- **Runtime:** The execution environment for a capability (Go, Python, Julia, Node.js, Rust, CLI, HTTP).
- **Plugin:** A self-describing unit that provides one or more capabilities. A plugin is one of three things:
  1. **A script** — metadata declared in source-file comments.
  2. **A compiled executable** — implements the describe-flag protocol.
  3. **An HTTP/MCP service** — exposes a standard discovery endpoint (`tools/list`).
- **Registry:** The in-memory store of all registered capability specifications. Snapshot-based after `Start()`.
- **Worker:** A subprocess or goroutine that executes capabilities for a given runtime.

### 1.2. Design Principles

- **No manifests.** No JSON, YAML, TOML, or sidecar plugin descriptor files.
- **No dependency manager.** No package installation, environment provisioning, or dependency resolution.
- **One internal representation.** All discovery paths produce the same `registry.Spec` values.
- **Reuse the runtime.** Discovered capabilities use existing workers — no new worker, router, or transport.
- **Host-owned registration.** Pepper owns the registry; plugins describe themselves but do not mutate the host's registry directly.
- **Deterministic discovery.** Same inputs produce the same registration result; repeated discovery of unchanged plugins is a no-op.
- **Explicit errors.** Invalid metadata, unsupported protocols, duplicate names, and failed startup are reported clearly.

---

## 2. Capability Registration

### 2.1. The `Register` API

All capabilities are registered through a single method:

```go
func (p *Pepper) Register(cap Capability, opts ...CapOption) error
```

A `Capability` is obtained via one of the constructors:

| Constructor | Purpose |
|---|---|
| `Func(name, fn)` | Go function capability |
| `Script(name, path)` | Single script file |
| `CLI(name, command, args...)` | CLI binary |
| `HTTP(name, url)` | HTTP adapter |
| `MCP(name, url)` | MCP server |
| `Attach(source)` | Discovery from directory, file, or MCP service |

### 2.2. Capability Options

`CapOption` functions modify the generated `registry.Spec` before registration:

```go
pepper.Register(
    pepper.Script("echo", "./caps/echo.py"),
    pepper.Groups("search", "tools"),
    pepper.WithTimeout(30*time.Second),
)
```

Available options: `Groups()`, `WithTimeout()`, `WithMaxConcurrent()`, and others.

### 2.3. Registration Lifecycle

1. `Register()` calls `buildSpecs()` on the capability to produce one or more `registry.Spec` values.
2. Each spec is validated (runtime codec compatibility, duplicate name check).
3. Specs are added to the registry and published to the coord store (if configured).
4. Registration must complete before `Start()` — the registry is snapshot-based after boot.

---

## 3. Plugin Discovery

Plugin discovery allows hosts to register capabilities from directories, files, or remote services without hardcoding each one. The unified discovery API is `Attach()`.

### 3.1. The `Attach()` API

`Attach(source)` is the single discovery constructor. It supports three discovery modes:

```go
// Static script discovery (header parsing only)
pepper.Attach("./plugins")

// Script + executable discovery (describe-flag probing)
pepper.Attach("./plugins").Probe()

// HTTP/MCP service discovery (specified in §6; not implemented yet — see §6.8)
pepper.Attach("./plugins").MCP("http://localhost:3000/mcp")
```

#### 3.1.1. Fluent Builder Methods

| Method | Purpose |
|---|---|
| `Probe()` | Enable dynamic probing of executables via describe-flag protocol |
| `Args(...string)` | Custom describe flags for executable probing |
| `ScriptsOnly()` | Skip binary probing; scripts only |
| `MCP(serverURL)` | Enable HTTP/MCP service discovery for that server (**not implemented yet** — see §6.8) |
| `Flat()` | Top-level directory only (no recursion) |
| `Recursive()` | Recursive traversal (default) |
| `MaxDepth(n)` | Limit directory recursion depth to `n` levels (1 = top level only) |
| `Glob(patterns...)` | Only include files matching glob patterns (e.g., `*.py`, `*.sh`) |
| `Exclude(patterns...)` | Exclude files matching patterns (e.g., `test_*.py`) |
| `Filter(fn)` | Custom predicate: `func(path string) bool` to include/exclude files |
| `Name(name)` | Override the derived name (single-file) |
| `MCPName(name)` | Name prefix for MCP-discovered capabilities (**not implemented yet**) |
| `MCPAuth(headers)` | Extra HTTP headers for MCP discovery (**not implemented yet**) |
| `Description(desc)` | Prepend a description for discovered capabilities |
| `Groups(groups...)` | Default groups for discovered capabilities |
| `Timeout(d)` | Per-candidate probe timeout for executables |

#### 3.1.2. Default Behavior

- **Recursive by default:** `Attach("./plugins")` walks all subdirectories.
- **Static by default:** Scripts are parsed statically; executables are probed only with `.Probe()`.
- **Infrastructure files skipped:** Hidden files, `__pycache__`, `node_modules`, and known infrastructure files (`runtime.py`, `cap.js`, `transport.jl`, etc.) are excluded.

---

## 4. Script Discovery

### 4.1. Header Metadata Convention

Scripts declare metadata in comments at the top of the source file. The comment style depends on the language:

| Language | Comment Style | File Extensions |
|---|---|---|
| Python | `# pepper:key = value` | `.py` |
| Julia | `# pepper:key = value` | `.jl` |
| Node.js | `// pepper:key = value` | `.js`, `.mjs` |
| Rust | `// pepper:key = value` | `.rs` |

#### 4.1.1. Python Example

```python
# pepper:name = search.wikipedia
# pepper:version = 1.0.0
# pepper:description = Search Wikipedia articles
# pepper:groups = search
# pepper:timeout = 30s

def setup(config):
    pass

def run(inputs):
    return {"results": []}
```

#### 4.1.2. JavaScript Example

```javascript
// pepper:name = search.web
// pepper:version = 1.0.0
// pepper:description = Web search
// pepper:groups = search

async function run(inputs) {
    return { results: [] };
}

module.exports = { run };
```

### 4.2. Supported Header Keys

| Key | Type | Default | Description |
|---|---|---|---|
| `name` | string | path-derived | Capability name (globally unique) |
| `version` | string | `1.0.0` | Capability version |
| `description` | string | `""` | Human-readable description |
| `groups` | comma-separated | `default` | Capability groups for routing |
| `timeout` | duration string | Pepper default | Per-call timeout (e.g., `30s`, `5m`) |
| `max_concurrent` | integer | Pepper default | Maximum concurrent calls |
| `deps` | comma-separated | `""` | Declared dependencies (forwarded, not installed) |
| `pipe_pub` | comma-separated | `""` | Pipe publish channels |
| `pipe_sub` | comma-separated | `""` | Pipe subscribe channels |

### 4.3. Parsing Rules

- **Shebang lines** (`#!`) are skipped.
- **Blank lines** and **plain comments** (without `pepper:` prefix) are skipped.
- Parsing stops at the **first non-comment code line**.
- **Last key wins:** duplicate `pepper:` keys use the last value (documented behavior, not an error).
- The reserved name `pepper:inline` is excluded from discovery.

### 4.4. Name Derivation

When `pepper:name` is present, it is the authoritative name. When absent, the name is derived from the file path:

```
audio/convert.py → audio.convert
tools/summarize.js → tools.summarize
```

### 4.5. Rust Special Case

Rust capabilities declare identity via the `capability!` macro, not via headers. Discovery parses the macro textually. A `// pepper:name` header on a Rust file would register a name the worker never declares, causing call failures.

---

## 5. Executable Discovery Protocol

### 5.1. Overview

Compiled executables implement a describe-flag protocol. Pepper probes the binary with known flags; the binary responds with JSON describing its capabilities and how to invoke them.

### 5.2. Describe-Flag Candidates

Pepper tries an ordered list of flags. The first candidate that exits 0 and emits valid JSON with a `protocol` field is accepted:

1. `--pepper` (long flag)
2. `-pepper` (short flag)
3. `pepper` (positional/subcommand)

Host-configured custom flags are tried **before** built-in candidates:

```go
pepper.Attach("./plugins").Probe().Args("--introspect")
```

### 5.3. Probing Rules

- **Stop condition:** First candidate that exits 0, emits valid JSON, and contains an integer `protocol` field.
- **Not-a-plugin verdict:** All candidates exhausted without a `protocol`-bearing response. The executable is skipped (debug-level log).
- **Failed-plugin verdict:** Binary produced a response that is structurally invalid (unknown `protocol`, missing `name`, etc.). This is a discovery error.
- **Budgets:** Per-candidate timeout (default 2s), total per-executable budget (default 5s), stdout limit (256 KiB), stderr tail (4 KiB).

### 5.4. Protocol Response (v1)

```json
{
  "protocol": 1,
  "name": "search.wiki-plugin",
  "version": "1.0.0",
  "description": "Wikipedia search integration",
  "capabilities": [
    {
      "name": "search.wikipedia",
      "version": "1.0.0",
      "description": "Search Wikipedia",
      "groups": ["search"],
      "invocation": {
        "args": ["--invoke", "{cap}"],
        "input": "json-stdin",
        "output": "json-stdout"
      },
      "timeout": "30s",
      "max_concurrent": 4,
      "input_schema": { "type": "object" },
      "output_schema": { "type": "object" }
    }
  ]
}
```

### 5.5. Invocation Contract

Each capability declares how it is executed. The invocation contract compiles into `cli.CMDSpec` and runs on the existing CLI worker.

#### 5.5.1. Default Invocation

When `invocation` is absent or a field is empty:

```
args   = ["--invoke", "{cap}"]
input  = json-stdin
output = json-stdout
```

#### 5.5.2. Supported Input/Output Modes

| Mode | Description |
|---|---|
| `json-stdin` / `json-stdout` | JSON-encoded payload on stdin/stdout |
| `temp-file` | Payload written to/read from temporary file (requires `input_glob` / `output_glob`) |

**Note:** `msgpack-stdin` and `msgpack-stdout` are reserved but not supported in protocol v1.

#### 5.5.3. Argument Placeholders

| Placeholder | Expanded To |
|---|---|
| `{cap}` | The capability name |
| `{input}` | Path to the input temp file |
| `{output}` | Path to the output temp file |
| `{field_name}` | Value of the `field_name` input key |

#### 5.5.4. Environment Variables

The following environment variable is set for each invocation:

| Variable | Value |
|---|---|
| `PEPPER_CAP_NAME` | The capability name being invoked |

#### 5.5.5. Work Directory

`WorkDir` in the invocation contract is resolved relative to the executable's directory at compile time. An empty value means the host's current working directory.

---

## 6. HTTP/MCP Service Auto-Registration

### 6.1. Overview

MCP (Model Context Protocol) servers expose a `tools/list` JSON-RPC endpoint that returns all available tools. Pepper calls this endpoint to auto-discover and register each tool as an individual capability.

### 6.2. MCP `tools/list` Protocol

**Request:**
```json
{
  "jsonrpc": "2.0",
  "id": 1,
  "method": "tools/list",
  "params": {}
}
```

**Response:**
```json
{
  "jsonrpc": "2.0",
  "id": 1,
  "result": {
    "tools": [
      {
        "name": "get_weather",
        "description": "Get current weather for a location",
        "inputSchema": {
          "type": "object",
          "properties": {
            "location": { "type": "string" }
          },
          "required": ["location"]
        }
      }
    ],
    "nextCursor": "..."
  }
}
```

### 6.3. Auto-Registration Flow

1. Call `tools/list` JSON-RPC endpoint.
2. Follow `nextCursor` pagination until absent (default page cap: 10 pages / 1000 tools).
3. For each tool, derive the capability name and build an HTTP adapter spec.
4. Register all tools as individual capabilities atomically.

### 6.4. Name Derivation

Capability names are derived from the server URL and tool name:

1. Slugify the server URL (keep `[a-z0-9]`, fold everything else to `-`, truncate at 48 bytes).
2. Prefix with `mcp.` (reconfigurable via `.MCPName()`).
3. Append the tool name.

Example: `http://localhost:3000/mcp` + tool `get_weather` → `mcp.http-localhost-3000-mcp.get_weather`.

### 6.5. API

```go
// Auto-register all tools from an MCP server. NOTE: this path is specified but
// not implemented yet — it returns an explicit error (see §6.8).
pp.Register(pepper.Attach("./plugins").MCP("http://localhost:3000/mcp"))

// With custom name prefix
pp.Register(pepper.Attach("./plugins").MCP("http://localhost:3000/mcp").MCPName("my-tools"))

// With auth headers
pp.Register(pepper.Attach("./plugins").MCP("http://localhost:3000/mcp").
    MCPAuth(map[string]string{"Authorization": "Bearer sk-..."}))

// Filtering tools reuses the file globs, which apply to names once discovery lands:
pp.Register(pepper.Attach("./plugins").MCP("http://localhost:3000/mcp").
    Glob("search_*").Exclude("admin_*").Groups("external"))

// Until then, the working alternatives for a real server are:
pp.Register(pepper.MCP("tools", "http://localhost:3000/mcp").Tool("get_weather"))
pp.AdaptMCP("http://localhost:3000/mcp") // one wildcard capability for the server
```

### 6.6. Discovery Budgets

- Per-request timeout: default 10s.
- Total per-server budget: default 30s.
- Page cap: default 10 pages / 1000 tools.
- Max discovered tools: default 128 (worker fan-out limit).

### 6.7. Schema Propagation

Each tool's `inputSchema` is stored in `registry.Spec.InputSchema` and `outputSchema` (when present) in `registry.Spec.OutputSchema`. The tool's description is stored in `registry.Spec.Description`. Both schemas surface through `pepper.Tools()` for structured tool-calling integrations (e.g., LLM agents, dynamic UI builders, workflow engines).

### 6.8. Implementation Status

This section is normative for today's behaviour; §6.1–§6.7 describe the target.

| Element | Status |
|---|---|
| `Attach(dir).MCP(url)`, `.MCPName()`, `.MCPAuth()` builder methods | Present — and the call returns an explicit "not implemented yet" error |
| `tools/list` request, `nextCursor` pagination, discovery budgets | Not implemented |
| Per-tool capability registration, tool-name filtering, schema propagation | Not implemented |

Until this lands, the supported ways to use an MCP server are `pepper.MCP(name, url).Tool(toolName)` (one hand-named capability per tool) and `pp.AdaptMCP(url)` (one wildcard capability for the whole server). The error returned by `Attach(...).MCP(...)` names both.

---

## 7. Registry

### 7.1. Capability Specification

A `registry.Spec` contains all information needed to execute a capability:

```go
type Spec struct {
    Name        string           // Globally unique capability name
    Version     string           // Capability version
    Description string           // Human-readable description
    Runtime     Runtime          // Go, Python, Julia, Node, Rust, CLI, HTTP
    Source      string           // Script path, HTTP URL, CLI command, or "" for Go workers
    Config      map[string]any   // Runtime-specific configuration
    Groups      []string         // Routing groups
    Timeout     time.Duration    // Per-call timeout
    MaxConcurrent int            // Maximum concurrent calls
    Deps        []string         // Declared dependencies
    InputSchema map[string]any   // JSON Schema for inputs
    OutputSchema map[string]any  // JSON Schema for outputs
    // ... runtime-specific fields (CMDSpec, AdapterSpec, etc.)
}
```

### 7.2. Ownership

The registry tracks which plugin owns which capabilities via an ownership index. This enables:

- **Atomic multi-capability registration:** A plugin's capabilities are registered together; on failure, all are rolled back.
- **Pre-`Start()` unregistration:** A plugin can be removed before `Start()`, removing all its capabilities.
- **Idempotency:** Repeated discovery of an unchanged plugin is a no-op (fingerprint-based).

### 7.3. Coordination Store

When a coord store (Redis, NATS) is attached, each `Add` publishes the spec to `pepper:cap:{name}`. `Remove` unpublishes via `coord.Store.Delete`.

**DSN query parameters.** A coord DSN carries its backend's configuration in the query string, in the vocabulary the client library already uses (`db`, `pool_size`, TLS settings). One alias is normalised by `coord.NewFromDSN`:

| Parameter | Backends | Meaning |
|---|---|---|
| `timeout=5s` | `redis://`, `nats://` | Dial timeout. Redis calls this option `dial_timeout`; the alias is rewritten so one spelling works everywhere. |

Other parameters are passed through untouched. An unparsable `timeout` is a startup error — a wrong timeout must not degrade into a silent default. This same DSN is what `pepper.*` and the CLI accept, so `redis://host:6379?timeout=2s` means the same thing on both sides:

```go
pp, err := pepper.New(
    pepper.WithCoordDSN("redis://prod-redis:6379?db=2&timeout=2s"),
    pepper.WithTransportURL("redis://prod-redis:6379?db=2"),
)
```


---

## 8. Runtime

### 8.1. Supported Runtimes

| Runtime | Identifier | Execution Model |
|---|---|---|
| Go | `RuntimeGo` | In-process goroutine |
| Python | `RuntimePython` | Subprocess worker, msgpack envelope |
| Julia | `RuntimeJulia` | Subprocess worker, msgpack envelope |
| Node.js | `RuntimeNode` | Subprocess worker, msgpack envelope |
| Rust | `RuntimeRust` | Compiled subprocess worker, msgpack envelope |
| CLI | `RuntimeCLI` | Process-per-request or pooled subprocess |
| HTTP | `RuntimeHTTP` | HTTP adapter worker |

### 8.2. Script Runtimes

Script runtimes (Python, Julia, Node, Rust) speak msgpack only. Registering a script capability with `CodecJSON` is refused at registration time.

### 8.3. CLI Runtime

The CLI runtime executes external commands. It supports:

- **Input modes:** `InputTempFile`, `InputJSONStdin`, `InputMsgPackStdin`
- **Output modes:** `OutputTempFile`, `OutputJSONStdout`, `OutputMsgPackOut`
- **Argument substitution:** `{input}`, `{output}`, `{cap}`, `{field_name}`
- **Working directory:** Configurable per-capability
- **Environment variables:** Host environment + `PEPPER_CAP_NAME` + configured env
- **Process pooling:** Optional warm pool for frequently-called CLI tools

---

## 9. Security

### 9.1. Executable Probing

- Only executables from configured plugin locations are probed; system `PATH` is never searched.
- Argument-vector invocation (`exec.Command`), never shell strings.
- Per-candidate timeouts and total budgets prevent hanging probes.
- Stdout/stderr are captured separately; diagnostics go to stderr only.

### 9.2. HTTP/MCP Discovery

- Only explicitly configured servers are contacted; no network scanning.
- Tool-level filtering via `.Glob()` and `.Exclude()`.
- No `tools/call` invocations during discovery.
- Credentials are stored on the adapter builder, not in spec fields or logs.

### 9.3. Trust Model

- Self-reported metadata is never treated as proof of trust.
- Subprocess isolation is not a sandbox — OS permissions determine what a plugin can access.
- The host decides which plugins to attach and which servers to trust.

---

## 10. Name Grammar

Capability names must match the following grammar:

- Lowercase alphanumeric characters, dots (`.`), hyphens (`-`) and underscores (`_`).
- Each dot-separated segment must start and end with a lowercase letter or digit.
- Underscores are allowed inside a segment (`get_weather`) because MCP tool names use them.
- Reserved name `pepper:inline` is excluded from discovery.

Example valid names: `search.wikipedia`, `face.embed`, `text.upper-case`, `mcp.get_weather`.

---

## 11. Error Handling

### 11.1. Discovery Errors

- **Parse error:** Invalid header format or malformed describe-flag response.
- **Probe failure:** Executable did not respond to any describe-flag candidate.
- **Conflict:** Duplicate capability name or plugin identity collision.
- **Budget exceeded:** Discovery timeout or page cap exceeded.
- **Validation failure:** Missing required fields, unsupported invocation mode, etc.

### 11.2. Aggregate Behavior

Current behaviour (normative for today's build):

- A file that fails to **parse** is recorded on the walker and skipped; the rest of the directory is still discovered.
- A capability that fails **validation** (invalid name, bad invocation contract) aborts the whole `Register` call — a directory attachment is all-or-nothing at registration time.
- An executable that answers with a broken describe response is recorded as a discovery error, not silently skipped.

Per-plugin aggregation (valid plugins register while failures are collected in the returned error) and a `FailOnPluginError(bool)` option are **specified but not implemented yet**.

---

## 12. Non-Goals

This specification does **not** cover:

- Manifest files (JSON/YAML/TOML sidecars).
- Plugin package repositories or marketplaces.
- Dependency installation or virtual-environment creation.
- Automatic compilation of arbitrary external binaries.
- Streaming/bidirectional executable plugins in protocol v1.
- Hot registration/removal after `Start()` (deferred to a future phase).
- A claim that subprocess isolation is a sandbox.

---

## Appendix A: Describe-Flag Protocol JSON Schema

```json
{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "title": "Pepper Plugin Describe Response",
  "type": "object",
  "required": ["protocol", "name", "capabilities"],
  "properties": {
    "protocol": { "type": "integer", "enum": [1] },
    "name": { "type": "string", "minLength": 1 },
    "version": { "type": "string" },
    "description": { "type": "string" },
    "capabilities": {
      "type": "array",
      "minItems": 1,
      "items": {
        "type": "object",
        "required": ["name"],
        "properties": {
          "name": { "type": "string", "minLength": 1 },
          "version": { "type": "string" },
          "description": { "type": "string" },
          "groups": { "type": "array", "items": { "type": "string" } },
          "invocation": { "$ref": "#/definitions/Invocation" },
          "timeout": { "type": "string" },
          "max_concurrent": { "type": "integer", "minimum": 1 },
          "input_schema": { "type": "object" },
          "output_schema": { "type": "object" },
          "deps": { "type": "array", "items": { "type": "string" } },
          "pipe_pub": { "type": "array", "items": { "type": "string" } },
          "pipe_sub": { "type": "array", "items": { "type": "string" } }
        }
      }
    }
  },
  "definitions": {
    "Invocation": {
      "type": "object",
      "properties": {
        "args": { "type": "array", "items": { "type": "string" } },
        "input": { "type": "string", "enum": ["json-stdin", "temp-file"] },
        "input_glob": { "type": "string" },
        "output": { "type": "string", "enum": ["json-stdout", "temp-file"] },
        "output_glob": { "type": "string" },
        "work_dir": { "type": "string" }
      }
    }
  }
}
```

---

## Appendix B: Wire Protocol

All capability calls travel as MsgPack envelopes over a message bus. The envelope format is:

```
{
  "cap": "<capability_name>",
  "input": { ... },
  "session": "<session_id>",
  "deadline": "<unix_timestamp>"
}
```

The response envelope is:

```
{
  "cap": "<capability_name>",
  "result": { ... },
  "error": "<error_message>"
}
```

Streaming capabilities use credit-based flow control with separate chunk and final messages.
