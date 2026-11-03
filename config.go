package pepper

import (
	"crypto/ed25519"
	"crypto/tls"
	"errors"
	"fmt"
	"time"

	"github.com/agberohq/pepper/internal/blob"
	"github.com/agberohq/pepper/internal/coord"
	"github.com/agberohq/pepper/internal/dlq"
	"github.com/agberohq/pepper/internal/metrics"
	"github.com/agberohq/pepper/internal/session"
	"github.com/olekukonko/ll"
)

// Config holds all Pepper runtime configuration.
type Config struct {
	// Wire protocol
	Codec     Codec
	Transport Transport
	// TransportURL has two roles depending on mode:
	//   single-node (no Coord): Mula TCP address, e.g. "tcp://127.0.0.1:7731"
	//                           defaults to a random free port if empty.
	//   distributed (with Coord): the coord URL, e.g. "redis://host:6379"
	//                             or "nats://host:4222". Must match the URL
	//                             passed to coord.NewRedis / coord.NewNATS.
	//                             Required when WithCoord is set.
	TransportURL string

	// Workers
	Workers       []WorkerConfig
	MaxConcurrent int
	MemoryBudget  string

	// Timeouts
	DefaultTimeout    time.Duration
	BootTimeout       time.Duration // max wait for first worker ready; 0 = use DefaultTimeout
	HeartbeatInterval time.Duration
	ShutdownTimeout   time.Duration

	// Retry & limits
	MaxRetries int
	MaxHops    uint8
	MaxCbDepth uint8

	// Blobs (zero-copy local, or remote object store in distributed mode)
	BlobDir       string
	BlobOrphanTTL time.Duration
	// BlobStore is the remote object store backend used in distributed mode.
	// When set, blobs are uploaded here so workers on other nodes can fetch
	// them. Ref.Path will be "s3://..." instead of a local filesystem path.
	// If nil in distributed mode, large file transfer falls back to the
	// router's HTTP relay (not yet implemented — set this for production).
	BlobStore blob.RemoteBackend

	// Streaming
	StreamCredits uint16

	// Poison pill
	PoisonPillThreshold int
	PoisonPillTTL       time.Duration

	// Security
	TLS *tls.Config
	// AuthKeys is the set of authorized worker Ed25519 public keys.
	// When non-empty, workers must present a valid public key in their Hello
	// message and sign a challenge-response to authenticate.
	// Auth is opt-in: leave empty for backward compatibility.
	AuthKeys []ed25519.PublicKey
	// RateLimit configures per-capability rate limiting.
	// When enabled, each capability gets its own token bucket limiter.
	RateLimit RateLimitConfig
	// CircuitBreakerThreshold opens a worker's circuit after this many
	// consecutive failures, so traffic moves to healthy workers. 0 disables it.
	CircuitBreakerThreshold int
	// CircuitBreakerTimeout is how long a worker stays open-circuited before a
	// single half-open test request is allowed through.
	CircuitBreakerTimeout time.Duration

	// Debug & observability
	Debug DebugLevel

	// InspectorAddr is the inspector tap address, in the shared grammar:
	// unix:///path, /path, tcp://host:port. Empty means "no inspector".
	InspectorAddr string

	// InspectorTimeout bounds how long the host waits while writing a query reply
	// to a client that stopped reading. A ?timeout= in InspectorAddr wins.
	InspectorTimeout time.Duration

	// InspectorPublic allows binding a non-loopback TCP address. Off by
	// default because the tap has no authentication.
	InspectorPublic bool

	// InspectorName is the instance name in the local registry and in mesh
	// announcements. Defaults to <process name>-<pid>.
	InspectorName string

	// Session backends
	Session session.Store
	DLQ     dlq.Backend
	Metrics metrics.Sink

	// Resources for Python @resource decorator
	Resources map[string]map[string]any

	// Strategy controls worker selection for DispatchAny. Default: StrategyCapAffinity.
	Strategy Strategy

	// Tracking enables the built-in ProcessTracker for Execute/Process[Out].
	Tracking bool

	// Coord is the coordination store for distributed deployments.
	//
	// When set:
	//   - capability registrations are published to all nodes
	//   - session storage uses the coord backend automatically (unless
	//     WithSession is also set, which takes precedence)
	//   - the bus uses coord pub/sub + Push/Pull instead of Mula TCP
	//   - TransportURL must be set to the same URL as the coord backend
	//
	// When nil (default): single-node in-memory mode, Mula bus.
	Coord coord.Store

	// CoordDSN is the coordination DSN the host asked for (redis:// or nats://).
	// bootRuntime opens it into Coord, so a host can enable distributed mode —
	// and therefore mesh tap discovery — without importing internal/coord.
	CoordDSN string

	// Logger
	logger *ll.Logger
}

// WorkerConfig describes a single worker process or goroutine.
type WorkerConfig struct {
	ID          string
	Groups      []string
	MaxRequests uint64        // recycle after N requests served
	MaxUptime   time.Duration // recycle after this duration
}

func defaultConfig() Config {
	return Config{
		Codec:               CodecMsgPack,
		Transport:           TransportAuto,
		MaxConcurrent:       DefaultMaxConcurrent,
		DefaultTimeout:      DefaultTimeout,
		BootTimeout:         0, // 0 = inherit DefaultTimeout at runtime
		HeartbeatInterval:   DefaultHeartbeatInterval,
		ShutdownTimeout:     DefaultShutdownTimeout,
		MaxRetries:          DefaultMaxRetries,
		MaxHops:             DefaultMaxHops,
		MaxCbDepth:          DefaultMaxCbDepth,
		BlobOrphanTTL:       DefaultBlobOrphanTTL,
		StreamCredits:       DefaultStreamCredits,
		PoisonPillThreshold: DefaultPoisonPillThreshold,
		PoisonPillTTL:       DefaultPoisonPillTTL,
		Resources:           make(map[string]map[string]any),
	}
}

// unwired rejects options that are declared but cannot take effect. Accepting
// them silently would leave a host believing TLS is on, or that a memory ceiling
// is enforced, when neither is true.
func (cfg *Config) unwired() error {
	var errs []error

	add := func(cond bool, option, missing string) {
		if cond {
			errs = append(errs, fmt.Errorf(
				"pepper: %s is not implemented yet — %s. Remove the option, or track "+
					"docs/SPEC.md for when it lands", option, missing))
		}
	}

	add(cfg.TLS != nil, "WithTLS",
		"the bus and worker transports run unencrypted and no code path reads the config")
	add(cfg.Strategy != "", "WithStrategy",
		"dispatch always takes the first ready worker of the group; no strategy is consulted")
	add(cfg.MemoryBudget != "", "WithMemoryBudget",
		"per-worker memory is not measured or enforced")
	add(cfg.StreamCredits != DefaultStreamCredits, "WithStreamCredits",
		"the credit window is chosen by each worker runtime and is not sent by the host")
	add(cfg.BlobStore != nil, "WithBlobStore",
		"blobs are staged locally; a remote backend is never consulted")

	return errors.Join(errs...)
}

// validateTransport rejects transports that are named but not built. "" and
// TransportAuto mean "pick the best available", and the only one available is TCP
// loopback, which single-node mode already uses.
func (cfg *Config) validateTransport() error {
	switch cfg.Transport {
	case "", TransportAuto, TransportTCPLoopback:
		return nil
	case TransportNanoMsg, TransportUnixSocket, TransportNamedPipe:
		return fmt.Errorf(
			"pepper: WithTransport(%q) is not implemented — %q is the only transport, "+
				"and it is what single-node mode uses already",
			cfg.Transport, TransportTCPLoopback)
	default:
		return fmt.Errorf(
			"pepper: unknown transport %q — want %q (or %q)",
			cfg.Transport, TransportTCPLoopback, TransportAuto)
	}
}

// Option is a functional configuration option for pepper.New().
type Option func(*Config)

func WithCodec(c Codec) Option           { return func(cfg *Config) { cfg.Codec = c } }
func WithTransport(t Transport) Option   { return func(cfg *Config) { cfg.Transport = t } }
func WithTransportURL(url string) Option { return func(cfg *Config) { cfg.TransportURL = url } }

// WithTLS is not wired: transports run unencrypted and nothing reads the config,
// so New() refuses it instead of accepting a setting it ignores.
func WithTLS(c *tls.Config) Option { return func(cfg *Config) { cfg.TLS = c } }

// WithAuthKeys sets the authorized worker Ed25519 public keys.
// When set, workers must authenticate via challenge-response before
// they can serve requests. Workers provide their private key via the
// PEPPER_AUTH_KEY environment variable (hex-encoded Ed25519 private key).
//
//	priv, _ := hex.DecodeString("...")
//	pub := ed25519.PublicKey(priv[32:])
//	pepper.New(pepper.WithAuthKeys(pub))
func WithAuthKeys(keys ...ed25519.PublicKey) Option {
	return func(cfg *Config) { cfg.AuthKeys = keys }
}

// WithCircuitBreaker opens a worker's circuit after `threshold` consecutive
// failures, keeping traffic on healthy workers until `openFor` elapses (then a
// single half-open test request decides whether to close it again).
//
// Disabled by default: enable it when a failed worker should be taken out of
// rotation faster than heartbeats would.
//
//	pepper.New(pepper.WithCircuitBreaker(5, 30*time.Second))
func WithCircuitBreaker(threshold int, openFor time.Duration) Option {
	return func(cfg *Config) {
		cfg.CircuitBreakerThreshold = threshold
		cfg.CircuitBreakerTimeout = openFor
	}
}

// RateLimitConfig controls per-capability rate limiting.
type RateLimitConfig struct {
	Enabled     bool    // whether rate limiting is active
	RatePerCap  float64 // sustained requests per second per capability
	BurstPerCap int     // max burst size per capability
}

// WithRateLimit enables per-capability rate limiting.
// ratePerCap is the sustained throughput; burstPerCap is the max burst.
//
//	pepper.New(pepper.WithRateLimit(true, 100, 50))
func WithRateLimit(enabled bool, ratePerCap float64, burstPerCap int) Option {
	return func(cfg *Config) {
		cfg.RateLimit = RateLimitConfig{
			Enabled:     enabled,
			RatePerCap:  ratePerCap,
			BurstPerCap: burstPerCap,
		}
	}
}
func WithLogger(l *ll.Logger) Option { return func(cfg *Config) { cfg.logger = l } }

func WithMaxConcurrent(n int) Option { return func(cfg *Config) { cfg.MaxConcurrent = n } }

// WithMemoryBudget is not wired: per-worker memory is not measured, so New()
// refuses it rather than accept a ceiling it cannot enforce.
func WithMemoryBudget(b string) Option          { return func(cfg *Config) { cfg.MemoryBudget = b } }
func WithDefaultTimeout(d time.Duration) Option { return func(cfg *Config) { cfg.DefaultTimeout = d } }

// WithBootTimeout sets how long Start() waits for at least one worker to become
// ready (i.e. all cap setup() calls to complete). Use this when capabilities
// have heavy setup — model downloads, database connections, etc. — that take
// longer than the default per-request timeout.
// A value of 0 (the default) falls back to DefaultTimeout.
func WithBootTimeout(d time.Duration) Option { return func(cfg *Config) { cfg.BootTimeout = d } }
func WithHeartbeatInterval(d time.Duration) Option {
	return func(cfg *Config) { cfg.HeartbeatInterval = d }
}
func WithShutdownTimeout(d time.Duration) Option {
	return func(cfg *Config) { cfg.ShutdownTimeout = d }
}
func WithMaxRetries(n int) Option   { return func(cfg *Config) { cfg.MaxRetries = n } }
func WithMaxHops(n uint8) Option    { return func(cfg *Config) { cfg.MaxHops = n } }
func WithMaxCbDepth(n uint8) Option { return func(cfg *Config) { cfg.MaxCbDepth = n } }

// WithBlobDir sets where blobs are staged on disk.
func WithBlobDir(dir string) Option { return func(cfg *Config) { cfg.BlobDir = dir } }

// WithBlobOrphanTTL sets how long a blob that was never closed survives. Blobs
// closed with Blob.Close() are removed immediately. Default 24h.
func WithBlobOrphanTTL(d time.Duration) Option {
	return func(cfg *Config) {
		if d > 0 {
			cfg.BlobOrphanTTL = d
		}
	}
}

// WithStreamCredits is not wired: each worker runtime picks its own credit window
// and the host never sends one, so New() refuses the value.
func WithStreamCredits(n uint16) Option { return func(cfg *Config) { cfg.StreamCredits = n } }

func WithPoisonPillThreshold(n int) Option {
	return func(cfg *Config) { cfg.PoisonPillThreshold = n }
}
func WithPoisonPillTTL(d time.Duration) Option { return func(cfg *Config) { cfg.PoisonPillTTL = d } }
func WithDebug(level DebugLevel) Option        { return func(cfg *Config) { cfg.Debug = level } }

// WithInspector binds the inspector tap — the socket `pepper plugins` talks to.
//
// The address follows the shared grammar: unix:///path, file:///path, /path,
// tcp://host:port. Without this option nothing is bound and every CLI command
// fails to connect. Bind a concrete address here; discovery schemes (auto, mesh,
// redis://, nats://) are client-side only.
func WithInspector(addr string) Option { return func(cfg *Config) { cfg.InspectorAddr = addr } }

// WithInspectorTimeout bounds how long the host waits on a client that stopped
// reading a query reply. A ?timeout= in the bind address wins. Default 10s.
func WithInspectorTimeout(d time.Duration) Option {
	return func(cfg *Config) { cfg.InspectorTimeout = d }
}

// WithInspectorPublic allows binding the tap to a non-loopback TCP address.
// The tap has no authentication: anything that can reach it can read every
// payload on the wire. Treat this as "expose it deliberately".
func WithInspectorPublic() Option { return func(cfg *Config) { cfg.InspectorPublic = true } }

// WithInspectorName names this instance in the local registry and in mesh
// announcements, so `--socket name@<name>` can pick it out. Names must be unique
// per host: a live process already holding the name fails startup.
func WithInspectorName(name string) Option {
	return func(cfg *Config) { cfg.InspectorName = name }
}

func WithDLQ(d dlq.Backend) Option      { return func(cfg *Config) { cfg.DLQ = d } }
func WithMetrics(s metrics.Sink) Option { return func(cfg *Config) { cfg.Metrics = s } }
func WithTracking(enabled bool) Option  { return func(cfg *Config) { cfg.Tracking = enabled } }

// WithStrategy is not wired: dispatch takes the first ready worker of the group,
// so New() refuses the option rather than imply load balancing.
func WithStrategy(s Strategy) Option { return func(cfg *Config) { cfg.Strategy = s } }

// WithSession sets the session persistence backend.
// If not set and WithCoord is used, a coord-backed session store is created
// automatically. If neither is set, an in-memory store is used.
func WithSession(s session.Store) Option { return func(cfg *Config) { cfg.Session = s } }

// WithBlobStore sets the remote object store backend for distributed blob access.
//
// Not wired yet — blobs are staged locally, so New() refuses the option. The
// signature stays so this is a drop-in once implemented:
//
//	pepper.New(
//	    pepper.WithCoord(coord.NewRedis("redis://host:6379")),
//	    pepper.WithTransportURL("redis://host:6379"),
//	    pepper.WithBlobStore(&blob.S3Backend{
//	        Bucket:  "my-bucket",
//	        BaseURL: "https://s3.amazonaws.com",
//	    }),
//	)
func WithBlobStore(b blob.RemoteBackend) Option { return func(cfg *Config) { cfg.BlobStore = b } }

// WithCoord attaches a coordination store for distributed deployments.
//
// Also set WithTransportURL to the same URL so Python workers know where
// to connect:
//
//	c, _ := coord.NewRedis("redis://host:6379")
//	pp, _ := pepper.New(
//	    pepper.WithCoord(c),
//	    pepper.WithTransportURL("redis://host:6379"),
//	)
func WithCoord(c coord.Store) Option { return func(cfg *Config) { cfg.Coord = c } }

// WithCoordDSN enables distributed mode from a DSN, without the host importing
// internal/coord:
//
//	pepper.New(pepper.WithCoordDSN("redis://127.0.0.1:6379"))
//
// Query parameters carry backend configuration, in the vocabulary the backend
// already uses, plus one normalised alias — `timeout` is the dial timeout:
//
//	pepper.New(pepper.WithCoordDSN("redis://prod:6379?db=2&pool_size=20&timeout=2s"))
//	pepper.New(pepper.WithCoordDSN("nats://prod:4222?timeout=2s"))
//
// It also fills TransportURL from the same DSN unless that was set explicitly,
// so workers know where to connect, and it is what lets the inspector announce
// its tap to the mesh (`--socket mesh`).
func WithCoordDSN(dsn string) Option {
	return func(cfg *Config) {
		cfg.CoordDSN = dsn
		if cfg.TransportURL == "" {
			cfg.TransportURL = dsn
		}
	}
}

// Resource registers a named resource config for Python @resource workers.
//
//	pepper.Resource("milvus", map[string]any{"milvus_uri": "localhost:19530"})
func Resource(name string, config map[string]any) Option {
	return func(c *Config) {
		if c.Resources == nil {
			c.Resources = make(map[string]map[string]any)
		}
		c.Resources[name] = config
	}
}

// WorkerArg is satisfied by WorkerConfig and *WorkerBuilder.
type WorkerArg interface{ workerConfig() WorkerConfig }

func (w WorkerConfig) workerConfig() WorkerConfig   { return w }
func (b *WorkerBuilder) workerConfig() WorkerConfig { return b.cfg }

// NewWorker creates a WorkerConfig builder.
//
//	pepper.NewWorker("w-1").Groups("gpu", "asr").MaxRequests(10000).MaxUptime(24*time.Hour)
func NewWorker(id string) *WorkerBuilder {
	return &WorkerBuilder{cfg: WorkerConfig{ID: id}}
}

// WorkerBuilder builds a WorkerConfig with method chaining.
type WorkerBuilder struct{ cfg WorkerConfig }

func (b *WorkerBuilder) Groups(groups ...string) *WorkerBuilder {
	b.cfg.Groups = groups
	return b
}
func (b *WorkerBuilder) MaxRequests(n uint64) *WorkerBuilder {
	b.cfg.MaxRequests = n
	return b
}
func (b *WorkerBuilder) MaxUptime(d time.Duration) *WorkerBuilder {
	b.cfg.MaxUptime = d
	return b
}
func (b *WorkerBuilder) Build() WorkerConfig { return b.cfg }

// WithWorkers registers worker configurations.
// Accepts *WorkerBuilder or plain WorkerConfig — no .Build() needed.
func WithWorkers(workers ...WorkerArg) Option {
	return func(c *Config) {
		for _, w := range workers {
			c.Workers = append(c.Workers, w.workerConfig())
		}
	}
}
