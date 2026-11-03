# Pepper examples

Each directory is a self-contained `main` package with what it needs to run.
They are deliberately small — one idea per example.

```bash
go run ./example/01-hello          # typed Go capability
go run ./example/02-pipeline       # pipeline + live process tracking
go run ./example/03-scripts        # Python capability from its header
go run ./example/04-binary-plugin  # compiled plugin: builds plugin/, then probes it
go run ./example/05-http           # HTTP service behind an adapter
go run ./example/06-sessions       # sessions across calls
go run ./example/07-tools          # capabilities as LLM tool definitions
go run ./example/08-inspector      # host that binds the CLI's Unix socket
```

| # | Example | Shows | Needs |
|---|---|---|---|
| 01 | `01-hello` | `pepper.Func`, typed `Call[T]` | Go |
| 02 | `02-pipeline` | `Compose`, `Execute`, `Events`, `Wait`, `State` | Go |
| 03 | `03-scripts` | `pepper:name` headers, `Attach` on a directory | python3 + `pip install msgpack` |
| 04 | `04-binary-plugin` | describe-flag probing, `{cap}` invocation, JSON stdin/stdout — plugin source is `plugin/main.go` | Go |
| 05 | `05-http` | `pepper.HTTP(...).With(adapter)`, response mapping | Go |
| 06 | `06-sessions` | `NewSession`, `.Session(sess)`, `SessionFromContext` | Go |
| 07 | `07-tools` | `Capabilities` → `Tools(..., FormatOpenAI/FormatAnthropic)` | Go |
| 08 | `08-inspector` | `WithInspector(path)` + registry/`auto`/mesh discovery for the CLI | Go; Redis or NATS for `PEPPER_MESH` |

## Things that will bite you

Worth reading once, so you do not spend an evening on them:

- **Tag structs for both codecs.** msgpack is the default and does not read `json`
  tags, so a field tagged only `json:"text"` travels as `Text`. Tag it
  `json:"text" msgpack:"text"`, or start with `pepper.WithCodec(pepper.CodecJSON)`.
- **Script runtimes are msgpack-only.** `Register` rejects a Python/Node/Julia/Rust
  capability when the codec is JSON.
- **Script capabilities need a worker.** They are spawned from `WithWorkers(...)`
  entries, so with no workers configured `Start` just waits until it times out.
- **Groups decide who loads what.** A capability in group `text` with no worker in
  `text` registers fine and never boots. Worker groups and capability groups have
  to intersect.
- **Register before `Start`.** The registry is snapshotted at boot; capabilities
  added later never reach a worker.
- **CLI plugins speak JSON.** Their output is parsed as JSON, so numbers come back
  as `float64` — decode into a map, or use a float field.
- **`.rs` identity comes from the `capability!` macro**, not from a header. The
  Rust worker rejects any `cap_load` name the macro does not declare.
- **MCP auto-registration is not implemented yet.** `Attach(...).MCP(url)` returns
  an explicit error; use `pepper.MCP(name, url).Tool(tool)` or `pp.AdaptMCP(url)`.
- **`HTTP(...).MapRequest/MapResponse` are stored but not consulted** by the built-in
  adapters. Implement a small `adapter.Adapter` if you need to reshape requests.
- **The CLI needs a socket you bind yourself.** `pepper plugins` with no arguments
  finds a *single local* instance through
  `${PEPPER_INSTANCES_DIR:-<user cache>/pepper/instances}`; the server side is
  `pepper.WithInspector(addr)` in your host (`example/08-inspector`). If nothing is
  running you get "no instances found"; if several are, the CLI lists them and you
  pick with `--socket name@<name>`.
- **Metrics are live too.** `pepper metrics` reads a snapshot over the tap
  (`--sort value --top 10`, `--watch 2s`, `--name prefix`), and `pepper status`
  folds traffic and p95 latency into one line. With the inspector on, Pepper keeps
  a small in-memory sink itself, so this works without wiring an exporter;
  `pepper.WithMetrics(pepper.Noop())` opts out.
- **`pepper inspect` streams events, but nothing emits to the tap yet**, so it
  connects and stays quiet.
- **Mesh discovery needs a coordination backend.** `--socket mesh` reads taps
  announced in Redis/NATS; the host announces only when it was given one via
  `pepper.WithCoordDSN(...)`, and withdraws on graceful shutdown. A crashed host
  lingers for the 60 s TTL — that is the intended crash-cleanliness window.

See [`docs/TUTORIAL.md`](../docs/TUTORIAL.md) for the longer walkthrough and
[`docs/SPEC.md`](../docs/SPEC.md) for the contracts.
