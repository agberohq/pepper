package cli

import (
	"context"
	"fmt"
	"github.com/agberohq/pepper/internal/config"
	"sync/atomic"
	"time"

	"github.com/agberohq/pepper/internal/blob"
	"github.com/agberohq/pepper/internal/bus"
	"github.com/agberohq/pepper/internal/codec"
	"github.com/agberohq/pepper/internal/envelope"
	"github.com/agberohq/pepper/internal/registry"
	"github.com/olekukonko/ll"
)

// BusWorker connects a cli.Runner to the Pepper message bus.
// It subscribes to group topics and executes the CLI tool for each request,
// publishing res/err messages back on pepper.res.{origin_id}.
//
// One BusWorker is created per registered CLI capability by bootRuntime.
type BusWorker struct {
	id      string
	capName string
	runner  *Runner
	groups  []string
	bus     bus.Bus
	codec   codec.Codec
	logger  *ll.Logger
	blobs   *blob.Manager

	requestsServed atomic.Uint64
	load           atomic.Int64
	startedAt      time.Time
	stopped        atomic.Bool
}

// NewBusWorker creates a BusWorker for a CLI capability.
// blobMgr is used to register temp-file outputs as zero-copy BlobRefs instead
// of reading the entire file into memory.
func NewBusWorker(
	workerID, capName string,
	spec CMDSpec,
	groups []string,
	b bus.Bus,
	c codec.Codec,
	blobMgr *blob.Manager,
	blobTTL time.Duration,
	log *ll.Logger,
) *BusWorker {
	return &BusWorker{
		id:      workerID,
		capName: capName,
		runner: NewRunner(spec, "", blobMgr, blobTTL,
			WithCapName(capName),
			WithCodec(c),
		),
		groups:    groups,
		bus:       b,
		codec:     c,
		blobs:     blobMgr,
		logger:    log.Namespace("cli:" + workerID),
		startedAt: time.Now(),
	}
}

// Start subscribes to group bus topics and begins serving requests.
func (w *BusWorker) Start(ctx context.Context) error {
	for _, g := range w.groups {
		pushCh, err := w.bus.Subscribe(ctx, bus.TopicPush(g))
		if err != nil {
			return fmt.Errorf("cli.BusWorker %s: subscribe push %q: %w", w.id, g, err)
		}
		go w.serveLoop(ctx, pushCh)

		pubCh, err := w.bus.Subscribe(ctx, bus.TopicPub(g))
		if err != nil {
			return fmt.Errorf("cli.BusWorker %s: subscribe pub %q: %w", w.id, g, err)
		}
		go w.serveLoop(ctx, pubCh)
	}

	bcastCh, err := w.bus.Subscribe(ctx, bus.TopicBroadcast)
	if err != nil {
		return fmt.Errorf("cli.BusWorker %s: subscribe broadcast: %w", w.id, err)
	}
	go w.broadcastLoop(ctx, bcastCh)

	// Per-worker direct push topic — receives requests pinned to this worker by the router.
	directCh, err := w.bus.Subscribe(ctx, bus.TopicPush(w.id))
	if err != nil {
		return fmt.Errorf("cli.BusWorker %s: subscribe direct push: %w", w.id, err)
	}
	go w.serveLoop(ctx, directCh)

	go w.heartbeatLoop(ctx)

	w.logger.Fields("cap", w.capName, "groups", w.groups).Info("cli worker ready")
	return nil
}

// Stop signals the worker to stop accepting new requests.
func (w *BusWorker) Stop() { w.stopped.Store(true) }

func (w *BusWorker) serveLoop(ctx context.Context, ch <-chan bus.Message) {
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			go w.handle(ctx, msg)
		}
	}
}

func (w *BusWorker) handle(ctx context.Context, msg bus.Message) {
	if w.stopped.Load() {
		return
	}
	var env envelope.Envelope
	if err := w.codec.Unmarshal(msg.Data, &env); err != nil {
		return
	}
	if env.Cap != w.capName {
		return
	}
	if env.DeadlineMs > 0 && time.Now().UnixMilli() > env.DeadlineMs {
		w.sendErr(env, config.ErrDeadlineExceeded, "deadline exceeded")
		return
	}
	var in map[string]any
	if err := w.codec.Unmarshal(env.Payload, &in); err != nil {
		w.sendErr(env, config.ErrPayloadInvalid, fmt.Sprintf("decode payload: %v", err))
		return
	}
	if in == nil {
		in = map[string]any{}
	}

	// DeadlineMs == 0 means no deadline; WithDeadline at UnixMilli(0) would
	// expire the context in 1970 and refuse the request.
	var reqCtx context.Context
	var cancel context.CancelFunc
	if env.DeadlineMs > 0 {
		reqCtx, cancel = context.WithDeadline(ctx, time.UnixMilli(env.DeadlineMs))
	} else {
		reqCtx, cancel = context.WithCancel(ctx)
	}
	defer cancel()

	w.load.Add(1)
	out, err := w.runner.Run(reqCtx, in)
	w.load.Add(-1)
	w.requestsServed.Add(1)

	if err != nil {
		code := config.ErrExecError
		if reqCtx.Err() != nil {
			code = config.ErrDeadlineExceeded
		}
		w.sendErr(env, code, err.Error())
		return
	}
	w.sendResult(env, out)
}

func (w *BusWorker) sendResult(env envelope.Envelope, out map[string]any) {
	payload, err := w.codec.Marshal(out)
	if err != nil {
		w.sendErr(env, config.ErrExecError, fmt.Sprintf("encode result: %v", err))
		return
	}

	if env.ForwardTo != "" {
		fwd := map[string]any{
			"proto_ver":  config.ProtoVer,
			"msg_type":   "pipe",
			"corr_id":    env.CorrID,
			"origin_id":  env.OriginID,
			"worker_id":  w.id,
			"cap":        env.Cap,
			"hop":        env.Hop + 1,
			"forward_to": env.ForwardTo,
			"topic":      env.ForwardTo,
			"payload":    payload,
			"meta":       env.Meta,
		}
		data, _ := w.codec.Marshal(fwd)
		_ = w.bus.Publish(env.ForwardTo, data)
		return
	}

	resp := map[string]any{
		"proto_ver": config.ProtoVer,
		"msg_type":  string(config.MsgRes),
		"corr_id":   env.CorrID,
		"origin_id": env.OriginID,
		"worker_id": w.id,
		"cap":       env.Cap,
		"cap_ver":   env.CapVer,
		"hop":       env.Hop,
		"meta":      env.Meta,
		"payload":   payload,
	}
	data, _ := w.codec.Marshal(resp)
	_ = w.bus.Publish(bus.TopicRes(env.OriginID), data)
}

func (w *BusWorker) sendErr(env envelope.Envelope, code envelope.Code, msg string) {
	errEnv := map[string]any{
		"proto_ver": config.ProtoVer,
		"msg_type":  string(config.MsgErr),
		"corr_id":   env.CorrID,
		"origin_id": env.OriginID,
		"worker_id": w.id,
		"cap":       env.Cap,
		"code":      string(code),
		"message":   msg,
		"retryable": code.Retryable(),
	}
	data, _ := w.codec.Marshal(errEnv)
	if env.ForwardTo != "" {
		_ = w.bus.Publish(env.ForwardTo, data)
	} else {
		_ = w.bus.Publish(bus.TopicRes(env.OriginID), data)
	}
}

func (w *BusWorker) broadcastLoop(ctx context.Context, ch <-chan bus.Message) {
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			var env map[string]any
			if w.codec.Unmarshal(msg.Data, &env) != nil {
				continue
			}
			if t, _ := env["msg_type"].(string); t == "worker_bye" {
				wid, _ := env["worker_id"].(string)
				// Empty id is the runtime's shutdown broadcast; a matching id is a
				// per-worker goodbye. Anyone who can publish here can also publish
				// fake requests, so this grants no extra power.
				if wid == "" || wid == w.id {
					w.stopped.Store(true)
				}
			}
		}
	}
}

func (w *BusWorker) heartbeatLoop(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if w.stopped.Load() {
				return
			}
			load := w.load.Load()
			if load > 100 {
				load = 100
			}
			if load < 0 {
				load = 0
			}
			ping := envelope.HbPingMap(w.id, string(registry.RuntimeCLI), uint8(load),
				w.groups, w.requestsServed.Load(), time.Since(w.startedAt).Milliseconds())
			data, err := w.codec.Marshal(ping)
			if err != nil {
				continue
			}
			_ = w.bus.Publish(bus.TopicHB(w.id), data)
		}
	}
}
