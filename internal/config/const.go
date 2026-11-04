// Package config holds constants shared across Pepper packages: wire envelope
// keys, protocol vocabulary, script headers, address schemes and defaults.
// It imports nothing, so any package can depend on it.
package config

// Wire envelope keys, as they appear on the wire.
const (
	KeyProtoVer       = "proto_ver"
	KeyMsgType        = "msg_type"
	KeyCorrID         = "corr_id"
	KeyOriginID       = "origin_id"
	KeyPayload        = "payload"
	KeyWorkerID       = "worker_id"
	KeyRuntime        = "runtime"
	KeyCap            = "cap"
	KeyCapVer         = "cap_ver"
	KeyHop            = "hop"
	KeyCode           = "code"
	KeyMessage        = "message"
	KeyMeta           = "meta"
	KeyDeadlineMs     = "deadline_ms"
	KeyGroups         = "groups"
	KeyGroup          = "group"
	KeyDispatch       = "dispatch"
	KeyBlobs          = "_blobs"
	KeyForwardTo      = "forward_to"
	KeyGatherAt       = "gather_at"
	KeyLoad           = "load"
	KeyCaps           = "caps"
	KeyRequestsServed = "requests_served"
	KeyUptimeMs       = "uptime_ms"
	KeyError          = "error"
	KeyCodec          = "codec"
	KeyCbID           = "cb_id"
	KeySessionID      = "session_id"
)

// ProtoVer is the wire envelope protocol version.
const ProtoVer = uint8(1)

// Type identifies the kind of message on the wire.
type Type string

// Dispatch controls how a request is routed to workers in a group.
type Dispatch string

// Code is a typed error returned in error envelopes.
type Code string

// Message types.
const (
	MsgReq           Type = "req"
	MsgRes           Type = "res"
	MsgResChunk      Type = "res_chunk"
	MsgResEnd        Type = "res_end"
	MsgErr           Type = "err"
	MsgPipe          Type = "pipe"
	MsgCancel        Type = "cancel"
	MsgCbReq         Type = "cb_req"
	MsgCbRes         Type = "cb_res"
	MsgStreamOpen    Type = "stream_open"
	MsgStreamChunk   Type = "stream_chunk"
	MsgStreamClose   Type = "stream_close"
	MsgStreamReady   Type = "stream_ready"
	MsgStreamCredit  Type = "stream_credit"
	MsgStreamPause   Type = "stream_pause"
	MsgStreamResume  Type = "stream_resume"
	MsgHbPing        Type = "hb_ping"
	MsgHbPong        Type = "hb_pong"
	MsgWorkerHello   Type = "worker_hello"
	MsgWorkerBye     Type = "worker_bye"
	MsgCapLoad       Type = "cap_load"
	MsgCapReady      Type = "cap_ready"
	MsgGroupJoin     Type = "group_join"
	MsgGroupLeave    Type = "group_leave"
	MsgBroadcast     Type = "broadcast"
	MsgAuthChallenge Type = "auth_challenge"
	MsgAuthResponse  Type = "auth_response"
)

// Dispatch modes: how a request is routed to workers in a group.
const (
	DispatchAny    Dispatch = "any"
	DispatchAll    Dispatch = "all"
	DispatchFirst  Dispatch = "first"
	DispatchVote   Dispatch = "vote"
	DispatchQuorum Dispatch = "quorum"
)

// Error codes returned in error envelopes.
const (
	ErrCapNotFound      Code = "CAP_NOT_FOUND"
	ErrCapVerMismatch   Code = "CAP_VER_MISMATCH"
	ErrDeadlineExceeded Code = "DEADLINE_EXCEEDED"
	ErrWorkerOOM        Code = "WORKER_OOM"
	ErrPayloadInvalid   Code = "PAYLOAD_INVALID"
	ErrExecError        Code = "EXEC_ERROR"
	ErrModelOOM         Code = "MODEL_OOM"
	ErrModelTimeout     Code = "MODEL_TIMEOUT"
	ErrModelError       Code = "MODEL_ERROR"
	ErrProtoVer         Code = "PROTO_VER"
	ErrNoWorkers        Code = "NO_WORKERS"
	ErrWorkerShutdown   Code = "WORKER_SHUTTING_DOWN"
	ErrHopLimit         Code = "HOP_LIMIT"
	ErrGroupNotFound    Code = "GROUP_NOT_FOUND"
	ErrQuorumFailed     Code = "QUORUM_FAILED"
	ErrDispatchTimeout  Code = "DISPATCH_TIMEOUT"
	ErrCodecMismatch    Code = "CODEC_MISMATCH"
	ErrStreamError      Code = "STREAM_ERROR"
	ErrCbFailed         Code = "CB_FAILED"
	ErrSessionNotFound  Code = "SESSION_NOT_FOUND"
	ErrPoisonPill       Code = "POISON_PILL"
	ErrCancelled        Code = "CANCELLED"
	ErrAuthFailed       Code = "AUTH_FAILED"
	ErrRateLimited      Code = "RATE_LIMITED"
)

// Retryable reports whether this error code is safe to retry. ErrAuthFailed is
// deliberately not retryable.
func (c Code) Retryable() bool {
	switch c {
	case ErrDeadlineExceeded, ErrWorkerOOM, ErrNoWorkers, ErrWorkerShutdown,
		ErrDispatchTimeout, ErrModelOOM, ErrModelTimeout:
		return true
	}
	return false
}

// Script header keys, as written in `# pepper:<key> = <value>`.
const (
	HeaderName          = "name"
	HeaderVersion       = "version"
	HeaderDescription   = "description"
	HeaderGroups        = "groups"
	HeaderDeps          = "deps"
	HeaderTimeout       = "timeout"
	HeaderMaxConcurrent = "max_concurrent"
)

// Comment markers and token placeholders used by the parsers.
const (
	CommentHash    = "#"
	CommentSlash   = "//"
	CommentRustDoc = "//!"
	Shebang        = "#!"
	PepperPrefix   = "pepper:"

	PlaceholderCap = "{cap}"
	PlaceholderIn  = "{input}"
	PlaceholderOut = "{output}"
)

// Defaults.
const (
	// DefaultScriptVersion is assumed when a script declares no version.
	DefaultScriptVersion = "1.0.0"

	// ReservedInlineName is the name Pepper reserves for inline capabilities.
	ReservedInlineName = "pepper:inline"
)

// Directory names skipped while walking for plugins.
const (
	SkipPycache     = "__pycache__"
	SkipNodeModules = "node_modules"
)

// GOOS values and executable extensions.
const (
	GOOSWindows = "windows"
	ExtExe      = ".exe"
	ExtCom      = ".com"
)

// Inspector address schemes and shorthands.
const (
	SchemeUnix  = "unix"
	SchemeFile  = "file"
	SchemePath  = "path"
	SchemeTCP   = "tcp"
	SchemeRedis = "redis"
	SchemeNATS  = "nats"

	ArgAuto = "auto"
	ArgMesh = "mesh"

	NamePrefix = "name@"
	SchemeSep  = "://"

	KindTransportLabel = "transport"
	KindDiscoveryLabel = "discovery"
)

// Query parameters accepted by addresses and DSNs.
const QueryTimeout = "timeout"

// CLI runtime subprocess limits and defaults.
const (
	MaxStdoutBytes    = 64 << 20 // 64 MiB
	MaxStderrBytes    = 1 << 20  // 1 MiB
	DefaultInputGlob  = "input-*.bin"
	DefaultOutputGlob = "output-*.bin"

	// EnvCapName is set on the subprocess after the host environment, so a host
	// cannot shadow it.
	EnvCapName = "PEPPER_CAP_NAME"
)
