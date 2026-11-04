package envelope

import (
	"github.com/agberohq/pepper/internal/config"
	"testing"
	"time"
)

// MsgType constants

func TestMsgTypeValues(t *testing.T) {
	cases := []struct {
		name string
		got  Type
		want string
	}{
		{"req", config.MsgReq, "req"},
		{"res", config.MsgRes, "res"},
		{"res_chunk", config.MsgResChunk, "res_chunk"},
		{"res_end", config.MsgResEnd, "res_end"},
		{"err", config.MsgErr, "err"},
		{"pipe", config.MsgPipe, "pipe"},
		{"cancel", config.MsgCancel, "cancel"},
		{"cb_req", config.MsgCbReq, "cb_req"},
		{"cb_res", config.MsgCbRes, "cb_res"},
		{"stream_open", config.MsgStreamOpen, "stream_open"},
		{"stream_chunk", config.MsgStreamChunk, "stream_chunk"},
		{"stream_close", config.MsgStreamClose, "stream_close"},
		{"stream_ready", config.MsgStreamReady, "stream_ready"},
		{"stream_credit", config.MsgStreamCredit, "stream_credit"},
		{"stream_pause", config.MsgStreamPause, "stream_pause"},
		{"stream_resume", config.MsgStreamResume, "stream_resume"},
		{"hb_ping", config.MsgHbPing, "hb_ping"},
		{"hb_pong", config.MsgHbPong, "hb_pong"},
		{"worker_hello", config.MsgWorkerHello, "worker_hello"},
		{"worker_bye", config.MsgWorkerBye, "worker_bye"},
		{"cap_load", config.MsgCapLoad, "cap_load"},
		{"cap_ready", config.MsgCapReady, "cap_ready"},
		{"group_join", config.MsgGroupJoin, "group_join"},
		{"group_leave", config.MsgGroupLeave, "group_leave"},
		{"broadcast", config.MsgBroadcast, "broadcast"},
	}
	for _, tc := range cases {
		if string(tc.got) != tc.want {
			t.Errorf("MsgType %s = %q, want %q", tc.name, tc.got, tc.want)
		}
	}
}

// Dispatch constants

func TestDispatchValues(t *testing.T) {
	cases := []struct {
		got  Dispatch
		want string
	}{
		{config.DispatchAny, "any"},
		{config.DispatchAll, "all"},
		{config.DispatchFirst, "first"},
		{config.DispatchVote, "vote"},
		{config.DispatchQuorum, "quorum"},
	}
	for _, tc := range cases {
		if string(tc.got) != tc.want {
			t.Errorf("Dispatch = %q, want %q", tc.got, tc.want)
		}
	}
}

// Error code constants

func TestErrorCodeValues(t *testing.T) {
	cases := []struct {
		got  Code
		want string
	}{
		{config.ErrCapNotFound, "CAP_NOT_FOUND"},
		{config.ErrCapVerMismatch, "CAP_VER_MISMATCH"},
		{config.ErrDeadlineExceeded, "DEADLINE_EXCEEDED"},
		{config.ErrWorkerOOM, "WORKER_OOM"},
		{config.ErrPayloadInvalid, "PAYLOAD_INVALID"},
		{config.ErrExecError, "EXEC_ERROR"},
		{config.ErrModelOOM, "MODEL_OOM"},
		{config.ErrModelTimeout, "MODEL_TIMEOUT"},
		{config.ErrModelError, "MODEL_ERROR"},
		{config.ErrProtoVer, "PROTO_VER"},
		{config.ErrNoWorkers, "NO_WORKERS"},
		{config.ErrWorkerShutdown, "WORKER_SHUTTING_DOWN"},
		{config.ErrHopLimit, "HOP_LIMIT"},
		{config.ErrGroupNotFound, "GROUP_NOT_FOUND"},
		{config.ErrQuorumFailed, "QUORUM_FAILED"},
		{config.ErrDispatchTimeout, "DISPATCH_TIMEOUT"},
		{config.ErrCodecMismatch, "CODEC_MISMATCH"},
		{config.ErrStreamError, "STREAM_ERROR"},
		{config.ErrCbFailed, "CB_FAILED"},
		{config.ErrSessionNotFound, "SESSION_NOT_FOUND"},
		{config.ErrPoisonPill, "POISON_PILL"},
		{config.ErrCancelled, "CANCELLED"},
	}
	for _, tc := range cases {
		if string(tc.got) != tc.want {
			t.Errorf("Code = %q, want %q", tc.got, tc.want)
		}
	}
}

// Retryable()

func TestRetryable(t *testing.T) {
	shouldRetry := []Code{
		config.ErrDeadlineExceeded,
		config.ErrWorkerOOM,
		config.ErrNoWorkers,
		config.ErrWorkerShutdown,
		config.ErrDispatchTimeout,
		config.ErrModelOOM,
		config.ErrModelTimeout,
	}
	for _, code := range shouldRetry {
		if !code.Retryable() {
			t.Errorf("expected %q to be retryable", code)
		}
	}

	shouldNotRetry := []Code{
		config.ErrCapNotFound,
		config.ErrCapVerMismatch,
		config.ErrPayloadInvalid,
		config.ErrExecError,
		config.ErrModelError,
		config.ErrProtoVer,
		config.ErrHopLimit,
		config.ErrGroupNotFound,
		config.ErrQuorumFailed,
		config.ErrCodecMismatch,
		config.ErrStreamError,
		config.ErrCbFailed,
		config.ErrSessionNotFound,
		config.ErrPoisonPill,
		config.ErrCancelled,
	}
	for _, code := range shouldNotRetry {
		if code.Retryable() {
			t.Errorf("expected %q to NOT be retryable", code)
		}
	}
}

// DefaultEnvelope()

func TestDefaultEnvelopeFields(t *testing.T) {
	env := DefaultEnvelope()

	if env.ProtoVer != 1 {
		t.Errorf("config.ProtoVer = %d, want 1", env.ProtoVer)
	}
	if env.Dispatch != config.DispatchAny {
		t.Errorf("Dispatch = %q, want %q", env.Dispatch, config.DispatchAny)
	}
	if env.MaxHops != 10 {
		t.Errorf("MaxHops = %d, want 10", env.MaxHops)
	}
	if env.MaxCbDepth != 5 {
		t.Errorf("MaxCbDepth = %d, want 5", env.MaxCbDepth)
	}
	if env.Meta == nil {
		t.Error("Meta must not be nil — zero-value map causes marshal issues")
	}
}

func TestDefaultEnvelopeZeroFields(t *testing.T) {
	// Fields not set by DefaultEnvelope must be zero/empty — callers set them
	env := DefaultEnvelope()

	if env.CorrID != "" {
		t.Errorf("CorrID should be empty, got %q", env.CorrID)
	}
	if env.OriginID != "" {
		t.Errorf("OriginID should be empty, got %q", env.OriginID)
	}
	if env.Cap != "" {
		t.Errorf("Cap should be empty, got %q", env.Cap)
	}
	if env.DeadlineMs != 0 {
		t.Errorf("DeadlineMs should be zero, got %d", env.DeadlineMs)
	}
	if env.Hop != 0 {
		t.Errorf("Hop should be 0, got %d", env.Hop)
	}
}

// Envelope struct coverage

func TestEnvelopeFieldAssignment(t *testing.T) {
	env := DefaultEnvelope()
	env.CorrID = "01HTEST123"
	env.OriginID = "01HORIGIN"
	env.ParentID = "01HPARENT"
	env.Cap = "face.recognize"
	env.CapVer = ">=1.0.0"
	env.Group = "gpu"
	env.WorkerID = "w-1"
	env.Dispatch = config.DispatchAll
	env.Quorum = 3
	env.DeadlineMs = time.Now().Add(30 * time.Second).UnixMilli()
	env.ReplyTo = "pepper.res.01HORIGIN"
	env.ForwardTo = "pepper.pipe.asr.stage.1"
	env.Hop = 2
	env.CbDepth = 1
	env.DeliveryCount = 1
	env.SessionID = "user-123"
	env.StreamID = "stream-abc"
	env.Credits = 10
	env.Payload = []byte(`{"audio":"..."}`)
	env.Meta["_traceparent"] = "00-abc-def-01"

	if env.CorrID != "01HTEST123" {
		t.Errorf("CorrID roundtrip failed")
	}
	if env.Dispatch != config.DispatchAll {
		t.Errorf("Dispatch roundtrip failed")
	}
	if env.Hop != 2 {
		t.Errorf("Hop roundtrip failed")
	}
	if string(env.Payload) != `{"audio":"..."}` {
		t.Errorf("Payload roundtrip failed")
	}
	if env.Meta["_traceparent"] != "00-abc-def-01" {
		t.Errorf("Meta roundtrip failed")
	}
}

// Depth limit semantics

func TestHopAndCbDepthAreIndependent(t *testing.T) {
	// spec §0.5.0: hop and cb_depth are independent counters with independent limits
	// A deeply pipelined request (hop=9) can still make callbacks (cb_depth starts at 0)
	env := DefaultEnvelope()
	env.Hop = 9
	env.MaxHops = 10
	env.CbDepth = 0
	env.MaxCbDepth = 5

	// hop is within limit
	if env.Hop >= env.MaxHops {
		t.Error("hop should not have hit limit yet at 9/10")
	}
	// cb_depth is within limit
	if env.CbDepth >= env.MaxCbDepth {
		t.Error("cb_depth should not have hit limit at 0/5")
	}

	// Simulate one more hop hitting the limit
	env.Hop++
	if env.Hop < env.MaxHops {
		t.Error("hop should now be at limit")
	}
	// cb_depth still fine
	if env.CbDepth >= env.MaxCbDepth {
		t.Error("cb_depth should still be within limit")
	}
}

// CancelMsg

func TestCancelMsg(t *testing.T) {
	msg := CancelMsg{
		ProtoVer: 1,
		MsgType:  config.MsgCancel,
		OriginID: "01HORIGIN",
	}
	if msg.ProtoVer != 1 {
		t.Errorf("config.ProtoVer = %d, want 1", msg.ProtoVer)
	}
	if msg.MsgType != config.MsgCancel {
		t.Errorf("MsgType = %q, want %q", msg.MsgType, config.MsgCancel)
	}
	if msg.OriginID != "01HORIGIN" {
		t.Errorf("OriginID = %q, want 01HORIGIN", msg.OriginID)
	}
}

// Hello

func TestHelloFields(t *testing.T) {
	h := Hello{
		ProtoVer:        1,
		MsgType:         config.MsgWorkerHello,
		WorkerID:        "w-1",
		Runtime:         "python",
		PID:             12345,
		Codec:           "msgpack",
		Groups:          []string{"gpu", "asr"},
		Caps:            []string{"speech.transcribe"},
		CbSupported:     true,
		StreamSupported: true,
		Meta:            map[string]any{},
	}
	if h.WorkerID != "w-1" {
		t.Errorf("WorkerID = %q", h.WorkerID)
	}
	if len(h.Groups) != 2 {
		t.Errorf("Groups len = %d, want 2", len(h.Groups))
	}
	if !h.CbSupported {
		t.Error("CbSupported should be true")
	}
}

// HbPing

func TestHbPingFields(t *testing.T) {
	ping := HbPing{
		ProtoVer:       1,
		MsgType:        config.MsgHbPing,
		WorkerID:       "w-1",
		Runtime:        "go",
		Load:           42,
		Groups:         []string{"cpu"},
		RequestsServed: 1247,
		UptimeMs:       86400000,
	}
	if ping.Load != 42 {
		t.Errorf("Load = %d, want 42", ping.Load)
	}
	if ping.RequestsServed != 1247 {
		t.Errorf("RequestsServed = %d, want 1247", ping.RequestsServed)
	}
}

// CapLoad / CapReady

func TestCapLoadFields(t *testing.T) {
	cl := CapLoad{
		ProtoVer:      1,
		MsgType:       config.MsgCapLoad,
		Cap:           "speech.transcribe",
		CapVer:        "1.0.0",
		Source:        "./caps/speech/transcribe.py",
		Deps:          []string{"faster-whisper>=1.0"},
		TimeoutMs:     60000,
		MaxConcurrent: 4,
		Groups:        []string{"gpu", "asr"},
		Config:        map[string]any{"model_size": "small"},
	}
	if cl.Cap != "speech.transcribe" {
		t.Errorf("Cap = %q", cl.Cap)
	}
	if cl.MaxConcurrent != 4 {
		t.Errorf("MaxConcurrent = %d, want 4", cl.MaxConcurrent)
	}
}

func TestCapReadySuccess(t *testing.T) {
	cr := CapReady{
		ProtoVer: 1,
		MsgType:  config.MsgCapReady,
		WorkerID: "w-1",
		Cap:      "speech.transcribe",
		CapVer:   "1.0.0",
		SetupMs:  142,
		Error:    "", // empty = success
	}
	if cr.Error != "" {
		t.Errorf("Error should be empty for success, got %q", cr.Error)
	}
}

func TestCapReadyFailure(t *testing.T) {
	cr := CapReady{
		ProtoVer: 1,
		MsgType:  config.MsgCapReady,
		WorkerID: "w-1",
		Cap:      "speech.transcribe",
		Error:    "model file not found",
	}
	if cr.Error == "" {
		t.Error("Error should be non-empty for failure")
	}
}

// Error struct

func TestErrorStruct(t *testing.T) {
	e := Error{
		ProtoVer:  1,
		MsgType:   config.MsgErr,
		CorrID:    "01HCORR",
		OriginID:  "01HORIGIN",
		WorkerID:  "w-2",
		Cap:       "doc.parse",
		Code:      config.ErrExecError,
		Message:   "unhandled exception in run()",
		Retryable: false,
		Meta:      map[string]any{},
	}
	if e.Code != config.ErrExecError {
		t.Errorf("Code = %q, want config.ErrExecError", e.Code)
	}
	if e.Retryable {
		t.Error("EXEC_ERROR should not be retryable")
	}
}

// Deadline semantics

func TestDeadlineMsIsUnixEpochMs(t *testing.T) {
	// DeadlineMs must be unix epoch milliseconds, not nanoseconds or seconds
	deadline := time.Now().Add(30 * time.Second)
	ms := deadline.UnixMilli()

	// sanity: must be > year 2020 in ms
	year2020Ms := int64(1577836800000)
	if ms < year2020Ms {
		t.Errorf("DeadlineMs %d looks wrong — expected epoch ms > 2020", ms)
	}

	// sanity: converting back must be within 1ms of original
	recovered := time.UnixMilli(ms)
	diff := deadline.Sub(recovered)
	if diff < 0 {
		diff = -diff
	}
	if diff > time.Millisecond {
		t.Errorf("DeadlineMs roundtrip diff = %v, want < 1ms", diff)
	}
}
