package pepper

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	stdruntime "runtime"
	"strconv"
	"time"

	blobpkg "github.com/agberohq/pepper/internal/blob"
	"github.com/agberohq/pepper/internal/bus"
	"github.com/agberohq/pepper/internal/compose"
	"github.com/agberohq/pepper/internal/config"
	"github.com/agberohq/pepper/internal/coord"
	"github.com/agberohq/pepper/internal/core"
	"github.com/agberohq/pepper/internal/envelope"
	"github.com/agberohq/pepper/internal/metrics"
	"github.com/agberohq/pepper/internal/pending"
	"github.com/agberohq/pepper/internal/registry"
	"github.com/agberohq/pepper/internal/router"
	"github.com/agberohq/pepper/internal/sub"
	"github.com/agberohq/pepper/internal/wire"
	"github.com/agberohq/pepper/runtime/adapter"
	"github.com/agberohq/pepper/runtime/cli"
	"github.com/agberohq/pepper/runtime/goruntime"
	"github.com/oklog/ulid/v2"
	"github.com/olekukonko/jack"
)

var defaultFinder = core.NewRuntimeFinder()

// NewBlob creates a zero-copy blob from bytes backed by a shared-memory file.
// The caller must call Close() after the request completes (or let the reaper
// collect it via the blobReaper TTL).
//
//	blob, err := pp.NewBlob(imgBytes)
//	defer blob.Close()
//	result, err := pp.Do(ctx, "face.embed", pepper.In{"image": blob.Ref()})
func (p *Pepper) NewBlob(data []byte) (*blobpkg.Blob, error) {
	if err := p.ensureStarted(); err != nil {
		return nil, err
	}
	return p.rt.blob.Write(data, p.blobTTL())
}

// NewBlobFromFile creates a zero-copy blob by copying a file into the blob dir.
func (p *Pepper) NewBlobFromFile(path string) (*blobpkg.Blob, error) {
	if err := p.ensureStarted(); err != nil {
		return nil, err
	}
	return p.rt.blob.WriteFile(path, p.blobTTL())
}

// blobTTL is the lifetime of a blob the host never closes; Blob.Close() removes
// it sooner.
func (p *Pepper) blobTTL() time.Duration {
	if p.cfg.BlobOrphanTTL > 0 {
		return p.cfg.BlobOrphanTTL
	}
	return DefaultBlobOrphanTTL
}

// bootRuntime initialises the bus, blob manager, router, and all worker loops.
//
// Mode selection:
//
//	cfg.Coord == nil  → single-node: Mula TCP bus (Go↔Python local IPC)
//	cfg.Coord != nil  → distributed: coord pub/sub bus (Redis or NATS)
//
// The busAddr passed to Python workers is:
//
//	single-node: "tcp://127.0.0.1:{port}"  (Mula framing)
//	distributed: the coord URL, e.g. "redis://..." or "nats://..."
//
// Python's BusTransport selects the correct transport based on the scheme.
// bootRuntime opens the coordination store when the host asked for one by DSN.
func (p *Pepper) openCoordFromDSN() error {
	if p.cfg.Coord != nil || p.cfg.CoordDSN == "" {
		return nil
	}
	store, err := coord.NewFromDSN(p.cfg.CoordDSN)
	if err != nil {
		return fmt.Errorf("pepper: coord: %w", err)
	}
	p.cfg.Coord = store
	return nil
}

func (p *Pepper) bootRuntime(ctx context.Context) error {
	// A DSN-based coord store has to exist before bus selection, which branches
	// on p.cfg.Coord != nil.
	if err := p.openCoordFromDSN(); err != nil {
		return err
	}

	rt := &runtimeState{}
	p.rt = rt
	bgCtx, bgCancel := context.WithCancel(context.Background())
	rt.bgCtx = bgCtx
	rt.bgCancel = bgCancel

	sm, err := sub.New()
	if err != nil {
		bgCancel()
		return fmt.Errorf("pepper: sub manager: %w", err)
	}
	rt.subManager = sm
	go func() {
		<-bgCtx.Done()
		_ = sm.Dispose()
	}()

	// Bus selection
	var theBus bus.Bus
	var busAddr string // passed to Python workers as PEPPER_BUS_URL

	if p.cfg.Coord != nil {
		// Distributed mode: coord backend provides pub/sub and Push/Pull.
		// Mula is NOT started. Python workers connect to the coord URL.
		theBus = bus.NewCoordBus(p.cfg.Coord, p.cfg.TransportURL)
		busAddr = p.cfg.TransportURL // e.g. "redis://host:6379"
		if busAddr == "" {
			bgCancel()
			return fmt.Errorf("pepper: WithCoord requires WithTransportURL to be set " +
				"(e.g. \"redis://host:6379\" or \"nats://host:4222\")")
		}
	} else {
		// Single-node mode: Mula TCP coord store for local Go↔Python IPC.
		mulaURL := p.cfg.TransportURL
		if mulaURL == "" {
			mulaURL = wire.SchemeURL(wire.SchemeTCP, fmt.Sprintf("127.0.0.1:%d", p.freePort()))
		}
		c, err := coord.NewMula(mulaURL)
		if err != nil {
			bgCancel()
			return fmt.Errorf("pepper: bus: %w", err)
		}
		theBus = bus.NewCoordBus(c, mulaURL)
		busAddr = coord.MulaAddr(c)
		_ = p.shutdown.Register(c)
	}
	// Transport metrics live in a decorator so every backend reports the same way.
	theBus = newCountingBus(theBus, p.cfg.Metrics)
	rt.bus = theBus

	// Blob manager
	rt.reqReaper = jack.NewReaper(0, jack.ReaperWithShards(32), jack.ReaperWithHandler(func(_ context.Context, corrID string) {
		p.pending.Fail(corrID, fmt.Errorf("deadline exceeded: %s", corrID))
	}))
	rt.blobReaper = jack.NewReaper(0, jack.ReaperWithShards(16), jack.ReaperWithHandler(func(_ context.Context, blobID string) {
		rt.blob.Reap(blobID)
	}))

	blobDir := p.cfg.BlobDir
	if blobDir == "" {
		blobDir = blobpkg.PlatformDefaultDir()
	}
	bm, err := blobpkg.NewManager(blobDir, rt.blobReaper)
	if err != nil {
		bgCancel()
		return fmt.Errorf("pepper: blob manager: %w", err)
	}
	rt.blob = bm
	// Orphans left on disk by a crashed process are the only leaks we can see.
	// Age them out on the configured blob lifetime, not a fixed constant.
	if p.cfg.Metrics != nil {
		ttl := p.blobTTL()
		if orphans, err := bm.ScanOrphansOlderThan(ttl); err == nil && orphans > 0 {
			p.cfg.Metrics.Counter(metrics.MetricBlobsLeaked, int64(orphans), nil)
			p.logger.Fields("orphans", orphans, "ttl", ttl.String()).Warn("deleted orphaned blobs left by a previous process")
		}
	}

	// Router
	rt.router = router.New(theBus, p.pending, rt.reqReaper, router.Config{
		MaxRetries:              p.cfg.MaxRetries,
		PoisonThreshold:         p.cfg.PoisonPillThreshold,
		PoisonPillTTL:           p.cfg.PoisonPillTTL,
		DLQ:                     p.cfg.DLQ,
		Codec:                   p.codec,
		HeartbeatTimeout:        p.cfg.HeartbeatInterval * 3,
		Distributed:             p.cfg.Coord != nil,
		AuthKeys:                p.cfg.AuthKeys,
		RateLimitEnabled:        p.cfg.RateLimit.Enabled,
		RatePerCap:              p.cfg.RateLimit.RatePerCap,
		BurstPerCap:             p.cfg.RateLimit.BurstPerCap,
		CircuitBreakerThreshold: p.cfg.CircuitBreakerThreshold,
		CircuitBreakerTimeout:   p.cfg.CircuitBreakerTimeout,
		OnDispatch:              p.tapDispatch,
	}, p.logger)
	rt.doctor = jack.NewDoctor(
		jack.DoctorWithMaxConcurrent(len(p.cfg.Workers)+4),
		jack.DoctorWithGlobalTimeout(p.cfg.HeartbeatInterval*3),
	)

	// Response and control subscriptions
	resCh, err := theBus.SubscribePrefix(bgCtx, bus.TopicResPrefix())
	if err != nil {
		bgCancel()
		return fmt.Errorf("pepper: subscribe res: %w", err)
	}
	ctrlCh, err := theBus.SubscribePrefix(bgCtx, bus.TopicControlPrefix())
	if err != nil {
		bgCancel()
		return fmt.Errorf("pepper: subscribe ctrl: %w", err)
	}
	ctrlExactCh, err := theBus.Subscribe(bgCtx, wire.TopicControlExact)
	if err != nil {
		bgCancel()
		return fmt.Errorf("pepper: subscribe ctrl exact: %w", err)
	}
	hbCh, err := theBus.SubscribePrefix(bgCtx, bus.TopicHBPrefix())
	if err != nil {
		bgCancel()
		return fmt.Errorf("pepper: subscribe hb: %w", err)
	}
	go p.responseLoop(bgCtx, resCh)
	go p.controlLoop(bgCtx, ctrlCh)
	go p.controlLoop(bgCtx, ctrlExactCh)
	go p.controlLoop(bgCtx, hbCh)

	// Boot workers
	allSpecs := p.reg.All()

	// Rust capabilities are compiled here, before the boot deadline starts. A
	// first compile can take minutes; charging it to WithBootTimeout would turn a
	// slow build into a "worker never became ready" error. Compilation belongs to
	// registration, not to process startup.
	if err := p.prepareRustCapabilities(bgCtx, allSpecs); err != nil {
		bgCancel()
		return err
	}

	if len(allSpecs) > 0 {
		bootCtx, bootCancel := context.WithTimeout(bgCtx, p.bootTimeout())
		defer bootCancel()
		// Wait for the first worker to become ready via channel notification
		// instead of polling every 30ms. The channel is created before booting
		// so that Go/HTTP/CLI workers can signal it during bootGoWorkers etc.
		// Python workers signal it when cap_ready arrives via the control loop.
		rt.firstWorkerReady = make(chan struct{})

		if err := p.bootGoWorkers(bgCtx, allSpecs); err != nil {
			bgCancel()
			return fmt.Errorf("pepper: go workers: %w", err)
		}
		if err := p.bootAdapterWorkers(bgCtx, allSpecs); err != nil {
			bgCancel()
			return fmt.Errorf("pepper: adapter workers: %w", err)
		}
		if err := p.bootCLIWorkers(bgCtx, allSpecs); err != nil {
			bgCancel()
			return fmt.Errorf("pepper: cli workers: %w", err)
		}
		if err := p.bootJuliaWorkers(bgCtx, allSpecs); err != nil {
			bgCancel()
			return fmt.Errorf("pepper: julia workers: %w", err)
		}
		if err := p.bootNodeWorkers(bgCtx, allSpecs); err != nil {
			bgCancel()
			return fmt.Errorf("pepper: node workers: %w", err)
		}
		if err := p.bootRustWorkers(bgCtx, allSpecs); err != nil {
			bgCancel()
			return fmt.Errorf("pepper: rust workers: %w", err)
		}
		for i, wc := range p.cfg.Workers {
			wID := wc.ID
			if wID == "" {
				wID = fmt.Sprintf("w-%d", i+1)
			}
			if err := p.spawnPythonWorker(bgCtx, wc, wID, busAddr, allSpecs); err != nil {
				bgCancel()
				return err
			}
		}

		if rt.readyWorkers.Load() == 0 {
			var spawned []string
			for i, wc := range p.cfg.Workers {
				wID := wc.ID
				if wID == "" {
					wID = fmt.Sprintf("w-%d", i+1)
				}
				spawned = append(spawned, wID)
			}
			if err := p.waitForFirstWorker(bootCtx, spawned); err != nil {
				bgCancel()
				return err
			}
		}
	}

	// Shutdown hooks

	// In distributed mode the coord bus owns its own lifecycle via Close().
	// Register it first so it executes LAST (LIFO), ensuring the bus stays open
	// long enough to broadcast worker_bye and flush pending responses before
	// the connection is torn down.
	if p.cfg.Coord != nil {
		_ = p.shutdown.RegisterWithContext(shutdownCoordClose, func(_ context.Context) error {
			return p.cfg.Coord.Close()
		})
	}

	_ = p.shutdown.RegisterWithContext(shutdownDoctor, func(_ context.Context) error {
		rt.doctor.StopAll(p.cfg.ShutdownTimeout)
		return nil
	})
	_ = p.shutdown.RegisterWithContext(shutdownLoopers, func(_ context.Context) error {
		rt.loopers.Range(func(_, v any) bool { v.(*jack.Looper).Stop(); return true })
		return nil
	})
	_ = p.shutdown.RegisterWithContext(shutdownWorkersBye, func(_ context.Context) error {
		bye, _ := p.codec.Marshal(envelope.WorkerBye{ProtoVer: config.ProtoVer, MsgType: config.MsgWorkerBye})
		if err := rt.bus.Publish(bus.TopicBroadcast, bye); err != nil {
			p.logger.Fields("error", err).Warn("shutdown: worker bye broadcast failed")
		}
		time.Sleep(200 * time.Millisecond)
		return nil
	})
	_ = p.shutdown.RegisterWithContext(shutdownReqReaper, func(_ context.Context) error { rt.reqReaper.Stop(); return nil })
	_ = p.shutdown.RegisterWithContext(shutdownBlobReaper, func(_ context.Context) error { rt.blobReaper.Stop(); return nil })
	_ = p.shutdown.RegisterWithContext(shutdownBGCancel, func(_ context.Context) error { bgCancel(); return nil })

	// How many workers serve each group. Zero against a registered capability
	// means nothing will ever pick the work up.
	if p.cfg.Metrics != nil {
		sizes := map[string]int{}
		rt.workerStates.Range(func(_, v any) bool {
			if entry, ok := v.(*workerEntry); ok {
				for _, g := range entry.groups {
					sizes[g]++
				}
			}
			return true
		})
		for g, n := range sizes {
			p.cfg.Metrics.Gauge(metrics.MetricGroupSize, float64(n), map[string]string{"group": g})
		}
	}

	// Start the inspector last: its shutdown hook must run FIRST (LIFO), while
	// the coordination backend is still open — otherwise the mesh announcement
	// cannot be withdrawn and remote CLIs keep dialling a dead tap until TTL.
	if err := p.startInspector(); err != nil {
		bgCancel()
		return err
	}

	return nil
}

// sendCapLoads publishes cap_load for every registered capability that belongs
// to the connecting worker's runtime and shares at least one group with it.
//
// An empty runtime type means the oldest worker contract, which was Python-only.
func (p *Pepper) sendCapLoads(wid string, env envelope.Data, runtimeType string) {
	rt, ok := registry.Runtime(runtimeType), runtimeType != ""
	if !ok {
		rt = registry.RuntimePython
	}
	workerGroups := env.Groups()
	for _, spec := range p.reg.All() {
		if spec.Runtime != rt {
			continue
		}
		if len(workerGroups) != 0 && len(spec.Groups) != 0 && !p.groupsOverlap(spec.Groups, workerGroups) {
			continue
		}
		payload, err := p.codec.Marshal(p.buildCapLoad(spec))
		if err != nil {
			p.logger.Fields("worker_id", wid, "cap", spec.Name, "error", err).Warn("control: cap_load marshal failed")
			continue
		}
		if err := p.rt.bus.Publish(bus.TopicControl(wid), payload); err != nil {
			p.logger.Fields("worker_id", wid, "cap", spec.Name, "error", err).Warn("control: cap_load publish failed")
		}
	}
}

func (p *Pepper) responseLoop(ctx context.Context, ch <-chan bus.Message) {
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			p.routeResponse(msg.Data)
		}
	}
}

func (p *Pepper) routeResponse(data []byte) {
	var raw map[string]any
	if err := p.codec.Unmarshal(data, &raw); err != nil {
		// Previously this was a silent return — any response whose bytes the
		// Go node could not decode would vanish, and the caller would hang
		// until the context deadline. That is the root cause of the cluster
		// test hangs (SessionSharing / WorkerLocalKV / Throughput) when the
		// Python worker's codec does not match the Go node's codec.
		//
		// Surface it as a WARN with the first byte of the payload so codec
		// mismatches (e.g. 0xDE = msgpack fixmap vs '{' = JSON) are obvious
		// in logs, and emit a counter metric for production observability.
		var firstByte byte
		if len(data) > 0 {
			firstByte = data[0]
		}
		p.logger.Fields(
			"error", err.Error(),
			"bytes", len(data),
			"first_byte", fmt.Sprintf("0x%02x", firstByte),
			"codec", string(p.cfg.Codec),
		).Warn("routeResponse: dropped response frame — codec decode failed (likely codec mismatch between Go and worker)")
		if p.cfg.Metrics != nil {
			p.cfg.Metrics.Counter(metrics.MetricTransportFrameErr, 1, nil)
		}
		return
	}
	env := envelope.Data(raw)
	corrID := env.CorrID()
	if corrID == "" {
		corrID = env.OriginID()
	}

	// Persist session mutations written by Python pepper.session().set().
	// Workers attach _session_updates to env.Meta(); we merge them into the
	// store here so state survives across requests.
	sessionID, _ := raw[config.KeySessionID].(string)
	if sessionID != "" {
		if meta := env.Meta(); meta != nil {
			if updates := extractMap(meta["_session_updates"]); len(updates) > 0 {
				_ = p.sessions.Merge(sessionID, updates)
			}
		}
	}

	deadline := env.DeadlineMs()
	if deadline > 0 {
		for _, bid := range env.Blobs() {
			p.rt.blobReaper.TouchAt(bid, time.UnixMilli(deadline))
		}
		if p.cfg.Metrics != nil && len(env.Blobs()) > 0 {
			p.cfg.Metrics.Counter(metrics.MetricBlobsCreated, int64(len(env.Blobs())), nil)
			if p.rt.blob != nil {
				// Gauges are values: report what the manager holds right now.
				p.cfg.Metrics.Gauge(metrics.MetricBlobsActive, float64(p.rt.blob.Len()), nil)
				p.cfg.Metrics.Gauge(metrics.MetricBlobsBytesActive, float64(p.rt.blob.Bytes()), nil)
			}
		}
	}

	msgType := envelope.Type(env.MsgType())
	// Only a terminal frame ends the request: res_chunk arrives before the final
	// res, and cb_req reuses the outer corrID (pepper.call() sends it).
	var latency time.Duration
	switch msgType {
	case config.MsgRes, config.MsgErr:
		latency = p.responseLatency(corrID)
	}

	switch msgType {
	case config.MsgRes:
		p.tapResponse(env, len(env.Payload()), latency, "")
		p.rt.router.ResolveInflight(corrID, env.OriginID(), env.WorkerID())
		// Feed the circuit breaker: a worker that keeps failing is taken out of
		// rotation instead of being retried forever.
		p.rt.router.RecordSuccess(env.WorkerID())
		p.rt.reqReaper.Remove(corrID)
		p.pending.Resolve(corrID, pending.Response{Payload: env.Payload(), WorkerID: env.WorkerID(), Cap: env.Cap(), CapVer: env.CapVer(), Hop: env.Hop(), Meta: env.Meta()})
	case config.MsgErr:
		p.tapResponse(env, len(data), latency, env.Code())
		p.rt.router.ResolveInflight(corrID, env.OriginID(), env.WorkerID())
		p.rt.router.RecordFailure(env.WorkerID())
		p.rt.reqReaper.Remove(corrID)
		p.pending.Fail(corrID, &WorkerError{Code: env.Code(), Message: env.Message()})
	case config.MsgResChunk:
		// First-chunk latency: keep the dispatch entry for the final res.
		p.tapResponse(env, len(env.Payload()), latency, "")
		p.pending.Chunk(corrID, pending.Response{Payload: env.Payload(), WorkerID: env.WorkerID()})
	case config.MsgResEnd:
		p.rt.reqReaper.Remove(corrID)
		p.pending.EndStream(corrID)
	case config.MsgAuthResponse:
		// Worker responded to an auth challenge
		var resp envelope.AuthResponse
		if err := p.codec.Unmarshal(data, &resp); err != nil {
			p.logger.Fields("error", err).Error("auth response: unmarshal failed")
			return
		}
		if err := p.rt.router.HandleAuthResponse(resp); err != nil {
			p.logger.Fields("worker_id", resp.WorkerID, "error", err).Error("auth response: verification failed")
		}
	case config.MsgCbReq:
		// A Python worker called pepper.call(). Execute the nested capability
		// and send a cb_res back to the originating worker on its res topic.
		go func() {
			cbStart := time.Now()
			cbID, _ := raw[config.KeyCbID].(string)
			capName, _ := raw[config.KeyCap].(string)

			if p.cfg.Metrics != nil {
				p.cfg.Metrics.Counter(metrics.MetricCallbacksTotal, 1, map[string]string{"cap": capName})
			}

			var cbIn core.In
			if payload := env.Payload(); len(payload) > 0 {
				_ = p.codec.Unmarshal(payload, &cbIn)
			}
			if cbIn == nil {
				cbIn = core.In{}
			}

			res, err := p.Do(context.Background(), capName, cbIn)

			if p.cfg.Metrics != nil {
				p.cfg.Metrics.Histogram(metrics.MetricCallbacksLatencyMs, float64(time.Since(cbStart).Milliseconds()), map[string]string{"cap": capName})
				if err != nil {
					p.cfg.Metrics.Counter(metrics.MetricCallbacksErrors, 1, map[string]string{"cap": capName})
				}
			}

			cbRes := envelope.CbRes{
				ProtoVer: config.ProtoVer,
				MsgType:  config.MsgCbRes,
				OriginID: env.OriginID(),
				CbID:     cbID,
			}
			if err != nil {
				cbRes.Error = err.Error()
			} else {
				cbRes.Payload = res.AsBytes()
			}
			resData, _ := p.codec.Marshal(cbRes)
			if err := p.rt.bus.Publish(bus.TopicRes(env.OriginID()), resData); err != nil {
				p.logger.Fields("origin_id", env.OriginID(), "error", err).Warn("callback: response publish failed")
			}
		}()
	}
}

func (p *Pepper) controlLoop(ctx context.Context, ch <-chan bus.Message) {
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			p.handleControl(msg.Data)
		}
	}
}

func (p *Pepper) handleControl(data []byte) {
	var raw map[string]any
	if err := p.codec.Unmarshal(data, &raw); err != nil {
		return
	}
	env := envelope.Data(raw)
	switch envelope.Type(env.MsgType()) {
	case config.MsgWorkerHello:
		wid := env.WorkerID()
		if wid == "" {
			return
		}
		if cn, _ := env[config.KeyCodec].(string); cn != "" && cn != string(p.cfg.Codec) {
			p.cfg.logger.Fields("worker", wid, "codec", cn).Error("CODEC_MISMATCH")
			return
		}

		// In distributed mode (WithCoord), worker_hello is fanned out to every
		// Pepper node on the shared bus. Only the node that actually spawned
		// the worker should treat it as its own — register the worker in its
		// local workerStates, add a patient to the doctor, and send cap_load
		// for python caps it has registered.
		//
		// All nodes — including the non-owning ones — still call
		// router.RegisterWorker so the router's cluster-wide view is
		// populated. This is what makes HasCapWorker return true on any node
		// once cap_ready arrives (see Fix 2 in router.Dispatch).
		p.rt.router.RegisterWorker(envelope.Hello{WorkerID: wid, Groups: env.Groups()})

		if !p.ownsWorker(wid) {
			// Foreign worker belonging to another node. Don't duplicate
			// cap_load (that's the job of the owning node) and don't
			// register a patient we can't supervise. The fan-out of
			// worker_hello/cap_ready on the shared bus is what lets us
			// route to this worker even though we don't manage it.
			return
		}

		p.rt.workerStates.Store(wid, &workerEntry{id: wid, groups: env.Groups()})
		p.registerWorkerPatient(wid)
		p.logger.Fields("worker", wid, "groups", env.Groups(), "runtime", env[config.KeyRuntime]).Info("worker connected")

		if p.cfg.Metrics != nil {
			p.cfg.Metrics.Gauge(metrics.MetricWorkersCount, 1, map[string]string{"worker": wid})
		}

		// Send cap_load for the capabilities this worker's runtime owns.
		runtimeType, _ := raw[config.KeyRuntime].(string)
		p.sendCapLoads(wid, env, runtimeType)

	case config.MsgCapReady:
		// ALWAYS unblock pp.Start() even if the capability failed to load
		p.signalFirstWorkerReady()
		p.rt.readyWorkers.Add(1)

		if errStr, _ := env[config.KeyError].(string); errStr == "" {
			p.rt.router.MarkCapReady(env.WorkerID(), env.Cap())
			if v, ok := p.rt.workerStates.Load(env.WorkerID()); ok {
				e := v.(*workerEntry)
				e.caps = append(e.caps, env.Cap())
				e.ready = true
			}
			p.logger.Fields("worker", env.WorkerID(), "cap", env.Cap()).Info("capability ready")
		} else {
			p.logger.Fields("worker", env.WorkerID(), "cap", env.Cap(), "error", errStr).Error("capability failed to load")
		}

	case config.MsgHbPing:
		wid := env.WorkerID()
		rtStr, _ := raw[config.KeyRuntime].(string)
		hbCaps := decodeStringSlice(raw[config.KeyCaps])
		p.rt.router.UpdateHeartbeat(envelope.HbPing{
			WorkerID:       wid,
			Runtime:        rtStr,
			Load:           uint8(env.Int64("load")),
			Groups:         env.Groups(),
			Caps:           hbCaps,
			RequestsServed: uint64(env.Int64("requests_served")),
			UptimeMs:       env.Int64("uptime_ms"),
		})
		if p.cfg.Metrics != nil {
			p.cfg.Metrics.Gauge(metrics.MetricWorkersLoad, float64(env.Int64("load")), map[string]string{"worker": wid})
			p.cfg.Metrics.Gauge(metrics.MetricWorkersServed, float64(env.Int64("requests_served")), map[string]string{"worker": wid})
		}
		if v, ok := p.rt.workerStates.Load(wid); ok {
			p.checkRecycle(wid, v.(*workerEntry).wc, uint64(env.Int64("requests_served")), env.Int64("uptime_ms"))
		}
	}
}

func (p *Pepper) dispatchPipeline(ctx context.Context, spec *registry.Spec, name string, in core.In, o callOpts) (Result, error) {
	dag, ok := spec.Pipeline.(*compose.DAG)
	if !ok {
		return Result{}, fmt.Errorf("pepper: invalid pipeline spec for %q", name)
	}

	originID := ulid.Make().String()
	stageCh, err := p.rt.bus.SubscribePrefix(ctx, bus.TopicPipePrefix(p.sanitizeName(name)))
	if err != nil {
		return Result{}, err
	}

	p.logger.Fields(
		"pipeline", name,
		"origin_id", originID,
		"stages", dag.StageCount(),
		"group", o.group,
	).Debug("dispatching pipeline request")

	// processID for per-stage tracker events — extracted once from call meta.
	processID, _ := o.meta[MetaKeyProcessID].(string)

	// advanceStage runs router-side stages (Transform, Return) inline and
	// dispatches the next worker-side stage. Returns when a worker stage is
	// dispatched (done=false) or the pipeline is complete (done=true).
	advanceStage := func(env envelope.Envelope, startIdx int) (Result, int, bool, error) {
		stageIdx := startIdx
		for stageIdx < dag.StageCount() {
			err := dag.DispatchEnvelope(&env, stageIdx)
			if err == nil {
				// Worker-side stage — send to bus.
				env.CorrID = ulid.Make().String()
				env.MsgType = config.MsgReq
				if env.Dispatch == "" {
					env.Dispatch = config.DispatchAny
				}
				// If this is the final stage, ForwardTo is empty — the worker
				// would reply to pepper.res.* which dispatchPipeline doesn't
				// listen on. Force a final pipe topic so the result still
				// arrives on stageCh.
				if env.ForwardTo == "" {
					env.ForwardTo = bus.TopicPipeFinal(p.sanitizeName(name))
				}
				// Record stage dispatch in tracker.
				if p.tracker != nil && processID != "" {
					p.tracker.RecordStageDispatched(processID, env.Cap, env.CorrID)
				}
				if err := p.rt.router.Dispatch(ctx, env); err != nil {
					return Result{}, stageIdx, false, err
				}
				p.logger.Fields("pipeline", name, "origin_id", originID, "stage", stageIdx, "cap", env.Cap, "forward_to", env.ForwardTo).Debug("pipeline stage dispatched")
				return Result{}, stageIdx + 1, false, nil
			}

			if !errors.Is(err, compose.ErrRouterSideStage) {
				return Result{}, stageIdx, false, err
			}

			// Router-side stage — execute inline.
			kind, _ := dag.StageKind(stageIdx)
			switch kind {
			case compose.StageTransform:
				fn, _ := dag.TransformFn(stageIdx)
				var inMap map[string]any
				if uerr := p.codec.Unmarshal(env.Payload, &inMap); uerr != nil {
					return Result{}, stageIdx, false, fmt.Errorf("pipeline %q stage %d transform unmarshal: %w", name, stageIdx, uerr)
				}
				outMap, terr := fn(env, inMap)
				if terr != nil {
					return Result{}, stageIdx, false, fmt.Errorf("pipeline %q stage %d transform: %w", name, stageIdx, terr)
				}
				env.Payload, _ = p.codec.Marshal(outMap)
				p.logger.Fields("pipeline", name, "origin_id", originID, "stage", stageIdx).Debug("pipeline transform stage executed")

			case compose.StageReturn:
				val, _ := dag.ReturnValue(stageIdx)
				env.Payload, _ = p.codec.Marshal(val)
				return Result{payload: env.Payload, codec: p.codec, Cap: env.Cap, Meta: env.Meta, Hop: env.Hop}, stageIdx, true, nil
			}
			stageIdx++
		}

		// All stages consumed — pipeline is done.
		return Result{payload: env.Payload, codec: p.codec, Cap: env.Cap, Meta: env.Meta, Hop: env.Hop}, stageIdx, true, nil
	}

	// Build the initial envelope and run through any leading router-side stages.
	env := p.buildEnvelope(ulid.Make().String(), originID, "", in, o)
	env.Payload, _ = p.codec.Marshal(in)

	res, nextStageIdx, done, err := advanceStage(env, 0)
	if err != nil {
		return Result{}, err
	}
	if done {
		p.logger.Fields("pipeline", name, "origin_id", originID).Info("pipeline completed (router-only)")
		return res, nil
	}

	var finalResult Result
	// Stage clock: the time the stage currently in flight was dispatched.
	stageStart := time.Now()
	timeout := time.NewTimer(time.Until(time.UnixMilli(env.DeadlineMs)))
	defer timeout.Stop()

	for {
		select {
		case <-ctx.Done():
			p.logger.Fields("pipeline", name, "origin_id", originID, "next_stage", nextStageIdx).Warn("pipeline cancelled by context")
			return Result{}, ctx.Err()
		case <-timeout.C:
			p.logger.Fields("pipeline", name, "origin_id", originID, "next_stage", nextStageIdx, "deadline_ms", env.DeadlineMs).Warn("pipeline deadline exceeded")
			return Result{}, fmt.Errorf("pipeline deadline exceeded")
		case msg, ok := <-stageCh:
			if !ok {
				p.logger.Fields("pipeline", name, "origin_id", originID, "next_stage", nextStageIdx).Warn("pipeline channel closed unexpectedly")
				return Result{}, fmt.Errorf("pipeline channel closed")
			}
			var raw map[string]any
			if err := p.codec.Unmarshal(msg.Data, &raw); err != nil {
				p.logger.Fields("pipeline", name, "origin_id", originID, "error", err).Warn("pipeline stage unmarshal error — skipping")
				continue
			}
			r := envelope.Data(raw)

			// Ignore messages from other concurrent pipeline runs on the same prefix.
			if r.OriginID() != originID {
				continue
			}

			p.logger.Fields(
				"pipeline", name,
				"origin_id", originID,
				"next_stage", nextStageIdx,
				"cap", r.Cap(),
				"worker", r.WorkerID(),
				"hop", r.Hop(),
				"msg_type", r.MsgType(),
			).Debug("pipeline stage message received")

			// Register blobs so they live until the pipeline deadline.
			for _, bid := range r.Blobs() {
				p.rt.blobReaper.TouchAt(bid, time.UnixMilli(env.DeadlineMs))
			}

			// Pipelines answer on the pipe topic, not the response topic, so this is
			// where their replies reach the tap.
			if envelope.Type(r.MsgType()) == config.MsgErr {
				p.tapResponse(r, len(msg.Data), time.Since(stageStart), r.Code())
			} else {
				p.tapResponse(r, len(r.Payload()), time.Since(stageStart), "")
			}

			if p.cfg.Metrics != nil {
				p.cfg.Metrics.Histogram(metrics.MetricPipelineStageLatMs,
					float64(time.Since(stageStart).Milliseconds()),
					map[string]string{"pipeline": name, "cap": r.Cap(), "stage": strconv.Itoa(nextStageIdx - 1)})
			}

			if envelope.Type(r.MsgType()) == config.MsgErr {
				if p.cfg.Metrics != nil {
					p.cfg.Metrics.Counter(metrics.MetricPipelineErrors, 1,
						map[string]string{"pipeline": name, "cap": r.Cap(), "code": r.Code()})
				}
				p.logger.Fields("pipeline", name, "origin_id", originID, "cap", r.Cap(), "code", r.Code(), "error", r.Message()).Error("pipeline stage failed")
				if p.tracker != nil && processID != "" {
					p.tracker.RecordStageDone(processID, r.Cap(), r.WorkerID(), true, r.Message())
				}
				return Result{}, &WorkerError{Code: r.Code(), Message: r.Message()}
			}

			if payload := r.Payload(); len(payload) > 0 {
				finalResult.payload = payload
				finalResult.codec = p.codec
			}
			finalResult.WorkerID = r.WorkerID()
			finalResult.Cap = r.Cap()
			finalResult.Meta = r.Meta()
			finalResult.Hop = r.Hop()

			// Record successful stage completion.
			if p.tracker != nil && processID != "" {
				p.tracker.RecordStageDone(processID, r.Cap(), r.WorkerID(), false, "")
			}

			// Carry worker result into next stage envelope.
			nextEnv := env
			nextEnv.Hop = r.Hop()
			nextEnv.Meta = r.Meta()
			nextEnv.Payload = r.Payload()

			stageStart = time.Now()
			res, nextIdx, done, err := advanceStage(nextEnv, nextStageIdx)
			if err != nil {
				return Result{}, err
			}
			if done {
				// Prefer final worker result over router-only result for WorkerID.
				if finalResult.WorkerID != "" {
					res.WorkerID = finalResult.WorkerID
				}
				p.logger.Fields("pipeline", name, "origin_id", originID, "worker", res.WorkerID).Info("pipeline completed")
				return res, nil
			}
			nextStageIdx = nextIdx
		}
	}
}

// ownsWorker reports whether wid is one of the workers this Pepper node was
// configured to spawn (via WithWorkers). In a clustered setup with shared
// coord, worker_hello envelopes are fanned out to every node — this lets us
// distinguish workers we manage from workers belonging to a sibling node.
func (p *Pepper) ownsWorker(wid string) bool {
	for _, w := range p.cfg.Workers {
		if w.ID == wid {
			return true
		}
	}
	return false
}

func (p *Pepper) registerWorkerPatient(workerID string) {
	hbTimeout := p.cfg.HeartbeatInterval * 3
	patient := jack.NewPatient(jack.PatientConfig{
		ID:          workerID,
		Interval:    p.cfg.HeartbeatInterval,
		Accelerated: p.cfg.HeartbeatInterval / 2,
		MaxFailures: 2,
		Timeout:     hbTimeout,
		Check: func(ctx context.Context) error {
			if p.rt.router.WorkerAlive(workerID) {
				return nil
			}
			return fmt.Errorf("no heartbeat from %s", workerID)
		},
		OnStateChange: func(e jack.PatientEvent) {
			if e.State == jack.PatientFailed {
				p.rt.router.MarkWorkerDead(workerID)
				if p.cfg.Metrics != nil {
					tags := map[string]string{"worker": workerID}
					p.cfg.Metrics.Counter(metrics.MetricWorkersCrashes, 1, tags)
					p.cfg.Metrics.Gauge(metrics.MetricWorkersCount, -1, tags)
				}
				p.triggerRespawn(workerID)
			}
		},
	})
	_ = p.rt.doctor.Add(patient)
}

func (p *Pepper) triggerRespawn(workerID string) {
	if p.cfg.Metrics != nil {
		p.cfg.Metrics.Counter(metrics.MetricWorkersRespawns, 1, map[string]string{"worker": workerID})
	}
	if v, ok := p.rt.loopers.Load(workerID); ok {
		v.(*jack.Looper).ResetInterval()
	}
}

func (p *Pepper) startRespawnLooper(workerID string, wc WorkerConfig, allSpecs []*registry.Spec) {
	looper := jack.NewLooper(
		func() error {
			if p.rt.bgCtx.Err() != nil {
				return nil // shutting down — do not respawn
			}
			return p.spawnPythonWorker(p.rt.bgCtx, wc, workerID, p.rt.bus.Addr(), allSpecs)
		},
		jack.WithLooperName("respawn:"+workerID),
		jack.WithLooperInterval(24*time.Hour), // never auto-fires; triggerRespawn calls ResetInterval()
		jack.WithLooperBackoff(false),
		jack.WithLooperMaxInterval(24*time.Hour),
		jack.WithLooperImmediate(false),
	)
	p.rt.loopers.Store(workerID, looper)
	looper.Start()
}

func (p *Pepper) checkRecycle(workerID string, wc WorkerConfig, served uint64, uptimeMs int64) {
	if (wc.MaxRequests > 0 && served >= wc.MaxRequests) || (wc.MaxUptime > 0 && time.Duration(uptimeMs)*time.Millisecond >= wc.MaxUptime) {
		// Targeted, not broadcast: recycling one worker must not stop its peers.
		bye, _ := p.codec.Marshal(envelope.WorkerBye{ProtoVer: config.ProtoVer, MsgType: config.MsgWorkerBye, WorkerID: workerID})
		if err := p.rt.bus.Publish(bus.TopicControl(workerID), bye); err != nil {
			p.logger.Fields("worker_id", workerID, "error", err).Warn("recycle: worker bye publish failed")
		}
		if p.cfg.Metrics != nil {
			p.cfg.Metrics.Counter(metrics.MetricWorkersRecycled, 1, map[string]string{"worker": workerID})
		}
	}
}

func (p *Pepper) spawnPythonWorker(ctx context.Context, wc WorkerConfig, workerID, busAddr string, allSpecs []*registry.Spec) error {
	var matchedCaps []*registry.Spec
	for _, spec := range allSpecs {
		if spec.Runtime == registry.RuntimePython && (len(wc.Groups) == 0 || len(spec.Groups) == 0 || p.groupsOverlap(spec.Groups, wc.Groups)) {
			matchedCaps = append(matchedCaps, spec)
		}
	}
	if len(matchedCaps) == 0 {
		return nil
	}
	groups := wc.Groups
	if len(groups) == 0 {
		groups = []string{wire.GroupDefault}
	}
	blobDir := p.cfg.BlobDir
	if blobDir == "" {
		blobDir = blobpkg.PlatformDefaultDir()
	}

	envVars := bus.WorkerEnvVars(workerID, busAddr, string(p.cfg.Codec), groups, int(p.cfg.HeartbeatInterval.Milliseconds()), p.cfg.MaxConcurrent, blobDir)
	if len(p.cfg.Resources) > 0 {
		if enc, err := p.codec.Marshal(p.cfg.Resources); err == nil {
			envVars = append(envVars, bus.WorkerResourcesVar(enc))
		}
	}

	rtPath := defaultFinder.Runtime(matchedCaps)
	if rtPath == "" {
		return fmt.Errorf("runtime.py not found")
	}

	// Bulletproof: Ensure PYTHONPATH includes the directory containing runtime.py and cap.py
	// so the worker doesn't crash on "ModuleNotFoundError: No module named 'cap'"
	if abs, err := filepath.Abs(filepath.Dir(rtPath)); err == nil {
		envVars = append(envVars, "PYTHONPATH="+abs)
	}

	interpreter := defaultFinder.Python()
	stderrTail := newLogTail(8 << 10)

	cmd := exec.CommandContext(ctx, interpreter, rtPath)
	cmd.Env = append(os.Environ(), envVars...)
	cmd.Stdout = os.Stdout
	// Raw process errors only — structured logs go to fd 3. The tail keeps the
	// last few KiB so a worker that dies on boot can be explained.
	cmd.Stderr = io.MultiWriter(os.Stderr, stderrTail)

	// Configure cross-platform child-process lifecycle (replaces the old
	// pdeathsig_*.go build-tag files). On Linux this sets Pdeathsig=SIGKILL;
	// on macOS/BSD it sets Setpgid so we can kill the process group; on Windows
	// the Job Object (created in sub.Init) handles it.
	if err := p.rt.subManager.ConfigureCommand(cmd); err != nil {
		return fmt.Errorf("sub.Configure: %w", err)
	}

	// Open a pipe for Python structured log output (fd 3 in the child).
	// Python writes one JSON line per record; Go re-emits via rt.logger so all
	// logs share one backend (Victoria Logs, stdout, etc.).
	// ExtraFiles is not supported on Windows, so we skip the pipe there.
	var logR, logW *os.File
	if stdruntime.GOOS != "windows" {
		var pipeErr error
		logR, logW, pipeErr = os.Pipe()
		if pipeErr != nil {
			logR, logW = nil, nil
		} else {
			cmd.ExtraFiles = []*os.File{logW}
		}
	}

	p.logger.Fields(
		"worker", workerID,
		"interpreter", interpreter,
		"runtime", rtPath,
		"bus", busAddr,
	).Debug("spawning python worker")

	if err := cmd.Start(); err != nil {
		if logW != nil {
			_ = logR.Close()
			_ = logW.Close()
		}
		return err
	}
	// Register the started process with the sub manager so it is tracked for
	// cleanup on abnormal parent exit (relevant on macOS/Windows).
	if err := p.rt.subManager.AddChildProcess(cmd.Process); err != nil {
		p.logger.Fields("worker", workerID, "error", err).Warn("sub.Track failed")
	}
	if logW != nil {
		_ = logW.Close() // parent closes write end; child holds the only reference
		go p.pipeWorkerLogs(logR, workerID, string(registry.RuntimePython))
	}
	entry := &workerEntry{
		id: workerID, groups: groups, wc: wc, busAddr: busAddr,
		done: make(chan struct{}), stderr: stderrTail,
		interpreter: interpreter, runtimePath: rtPath,
	}
	p.rt.workerStates.Store(workerID, entry)
	p.startRespawnLooper(workerID, wc, allSpecs)
	go func() {
		err := cmd.Wait()
		entry.markExited(err)
		if err != nil && ctx.Err() == nil {
			p.logger.Fields("worker", workerID, "pid", cmd.Process.Pid, "error", err).Warn("worker process exited")
		}
	}()
	return nil
}

// bootGoWorkers starts all Go-native workers registered via pp.Include().
// Each Worker is wrapped in a goruntime.GoWorkerRuntime and subscribes to the bus.
func (p *Pepper) bootGoWorkers(ctx context.Context, allSpecs []*registry.Spec) error {
	for _, spec := range allSpecs {
		if spec.Runtime != registry.RuntimeGo || spec.GoWorker == nil {
			continue
		}
		// pepper.Worker and goruntime.Worker have identical signatures.
		// Wrap via bridge so no import cycle is needed.
		pw, ok := spec.GoWorker.(core.Worker)
		if !ok {
			return fmt.Errorf("go worker %q: GoWorker does not implement pepper.Worker", spec.Name)
		}
		bridge := goruntime.NewBridge(pw)
		// Inject the wire codec into typedWorkerWrapper so it can encode/decode
		// typed structs using the same codec as the rest of the pipeline.
		if cs, ok := pw.(interface {
			SetCodec(marshal func(any) ([]byte, error), unmarshal func([]byte, any) error)
		}); ok {
			cs.SetCodec(p.codec.Marshal, p.codec.Unmarshal)
		}
		groups := spec.Groups
		if len(groups) == 0 {
			groups = []string{wire.GroupDefault}
		}
		wid := "go-" + p.sanitizeName(spec.Name)
		rt := goruntime.New(wid, bridge, groups, p.rt.bus, p.codec, p.logger)
		cfg := spec.Config
		if cfg == nil {
			cfg = map[string]any{}
		}
		if err := rt.Start(ctx, cfg); err != nil {
			return fmt.Errorf("go worker %q start: %w", spec.Name, err)
		}
		p.rt.router.RegisterWorker(envelope.Hello{
			WorkerID: wid,
			Runtime:  string(registry.RuntimeGo),
			Groups:   groups,
			Caps:     []string{spec.Name},
		})
		p.rt.router.MarkCapReady(wid, spec.Name)
		p.signalFirstWorkerReady()
		p.rt.readyWorkers.Add(1)
		p.rt.workerStates.Store(wid, &workerEntry{id: wid, groups: groups, ready: true, caps: []string{spec.Name}})
		_ = p.shutdown.RegisterWithContext(shutdownWorkerKey(string(registry.RuntimeGo), wid), func(_ context.Context) error { rt.Stop(); return nil })
	}
	return nil
}

// bootAdapterWorkers starts all HTTP/MCP adapter workers registered via pp.Adapt().
func (p *Pepper) bootAdapterWorkers(ctx context.Context, allSpecs []*registry.Spec) error {
	for _, spec := range allSpecs {
		if spec.Runtime != registry.RuntimeHTTP || spec.AdapterSpec == nil {
			continue
		}
		groups := spec.Groups
		if len(groups) == 0 {
			groups = []string{wire.GroupDefault}
		}
		wid := "http-" + p.sanitizeName(spec.Name)

		var a adapter.Adapter
		var auth adapter.AuthProvider
		var baseURL string
		timeout := DefaultAdapterTimeout

		switch v := spec.AdapterSpec.(type) {
		case *adapter.HTTPBuilder:
			a = v.GetAdapter()
			auth = v.GetAuth()
			baseURL = v.GetBaseURL()
			if t := v.GetTimeout(); t > 0 {
				timeout = t
			}
		case *adapter.MCPBuilder:
			a = &adapter.MCPAdapter{ServerURL: v.GetServerURL(), ToolName: v.GetTool()}
			baseURL = v.GetServerURL()
		default:
			if direct, ok := spec.AdapterSpec.(adapter.Adapter); ok {
				a = direct
				baseURL = spec.Source
			} else {
				return fmt.Errorf("adapter %q: unrecognised AdapterSpec type %T", spec.Name, spec.AdapterSpec)
			}
		}

		wrt := adapter.NewBusWorker(wid, spec.Name, a, auth, baseURL, timeout, groups, p.rt.bus, p.codec, p.logger)
		if err := wrt.Start(ctx); err != nil {
			p.logger.Fields("worker", wid, "error", err).Warn("adapter worker start warning")
		}
		p.rt.router.RegisterWorker(envelope.Hello{WorkerID: wid, Runtime: string(registry.RuntimeHTTP), Groups: groups, Caps: []string{spec.Name}})
		p.rt.router.MarkCapReady(wid, spec.Name)
		p.signalFirstWorkerReady()
		p.rt.readyWorkers.Add(1)
		p.rt.workerStates.Store(wid, &workerEntry{id: wid, groups: groups, ready: true, caps: []string{spec.Name}})
		_ = p.shutdown.RegisterWithContext(shutdownWorkerKey(string(registry.RuntimeHTTP), wid), func(_ context.Context) error { wrt.Stop(); return nil })
	}
	return nil
}

// bootCLIWorkers starts all CLI tool workers registered via pepper.CLI().
func (p *Pepper) bootCLIWorkers(ctx context.Context, allSpecs []*registry.Spec) error {
	for _, spec := range allSpecs {
		if spec.Runtime != registry.RuntimeCLI || spec.CLISpec == nil {
			continue
		}
		cmdSpec, ok := spec.CLISpec.(*cli.CMDSpec)
		if !ok {
			return fmt.Errorf("cli worker %q: unexpected CLISpec type %T", spec.Name, spec.CLISpec)
		}
		groups := spec.Groups
		if len(groups) == 0 {
			groups = []string{wire.GroupDefault}
		}
		wid := "cli-" + p.sanitizeName(spec.Name)
		wrt := cli.NewBusWorker(wid, spec.Name, *cmdSpec, groups, p.rt.bus, p.codec, p.rt.blob, p.cfg.DefaultTimeout+30*time.Second, p.logger)
		if err := wrt.Start(ctx); err != nil {
			return fmt.Errorf("cli worker %q start: %w", spec.Name, err)
		}
		p.rt.router.RegisterWorker(envelope.Hello{WorkerID: wid, Runtime: string(registry.RuntimeCLI), Groups: groups, Caps: []string{spec.Name}})
		p.rt.router.MarkCapReady(wid, spec.Name)
		p.signalFirstWorkerReady()
		p.rt.readyWorkers.Add(1)
		p.rt.workerStates.Store(wid, &workerEntry{id: wid, groups: groups, ready: true, caps: []string{spec.Name}})
		_ = p.shutdown.RegisterWithContext(shutdownWorkerKey(string(registry.RuntimeCLI), wid), func(_ context.Context) error { wrt.Stop(); return nil })
	}
	return nil
}

// openRawStream opens a bidirectional stream and returns an untyped handle.
// Public callers use the generic OpenStream[In, Out] free function in bidi.go.
func (p *Pepper) openRawStream(ctx context.Context, cap string, in core.In, opts ...CallOption) (*rawBidiStream, error) {
	if err := p.ensureStarted(); err != nil {
		return nil, err
	}
	o := p.defaultCallOpts()
	for _, opt := range opts {
		opt(&o)
	}
	streamID := ulid.Make().String()
	corrID := ulid.Make().String()
	env := p.buildEnvelope(corrID, corrID, cap, in, o)
	env.MsgType = config.MsgStreamOpen
	env.StreamID = streamID

	payload, err := p.codec.Marshal(in)
	if err != nil {
		return nil, err
	}
	env.Payload = payload

	outCh, err := p.pending.RegisterStream(corrID, DefaultStreamChanBuffer)
	if err != nil {
		return nil, err
	}
	p.rt.reqReaper.TouchAt(corrID, time.UnixMilli(env.DeadlineMs))

	data, err := p.codec.Marshal(env)
	if err != nil {
		return nil, err
	}
	if err := p.rt.bus.Publish(bus.TopicPub(env.Group), data); err != nil {
		p.pending.Fail(corrID, err)
		return nil, err
	}

	if p.cfg.Metrics != nil {
		p.cfg.Metrics.Gauge(metrics.MetricStreamsActive, float64(p.streamsActive.Add(1)), nil)
	}

	return &rawBidiStream{
		streamID: streamID,
		corrID:   corrID,
		outCh:    outCh,
		pp:       p,
	}, nil
}

// Run executes a raw Python snippet as a capability.
// The snippet receives vars as the inputs dict and must return a dict.
//
//	result, err := pp.Run(ctx, `
//	    import numpy as np
//	    return {"mean": float(np.array(data).mean())}
//	`, pepper.Vars{"data": mySlice})
func (p *Pepper) Run(ctx context.Context, snippet string, vars Vars, opts ...CallOption) (Result, error) {
	if err := p.ensureStarted(); err != nil {
		return Result{}, err
	}
	// Encode the snippet as a special capability name with inline source.
	// The Python runtime handles "pepper:inline" as an anonymous capability.
	in := core.In(vars)
	if in == nil {
		in = core.In{}
	}
	in["_snippet"] = snippet
	return p.dispatch(ctx, wire.CapInline, in, opts...)
}

// pipeWorkerLogs reads structured JSON log lines from Python fd 3 and
// re-emits them through the Go logger so all worker logs share one backend.
func (p *Pepper) pipeWorkerLogs(r *os.File, workerID, runtimeKind string) {
	defer func() { _ = r.Close() }()
	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		var entry map[string]any
		if err := json.Unmarshal(scanner.Bytes(), &entry); err != nil {
			p.logger.Namespace(runtimeKind).Fields("worker", workerID).Debug(string(scanner.Bytes()))
			continue
		}
		msg, _ := entry["msg"].(string)
		level, _ := entry["level"].(string)
		// ll.Fields expects alternating key,value pairs — build flat slice
		kv := []any{"worker", workerID}
		for k, v := range entry {
			if k != "msg" && k != "level" && k != "logger" && k != "ts" {
				kv = append(kv, k, v)
			}
		}
		l := p.logger.Namespace(runtimeKind).Fields(kv...)
		switch level {
		case "DEBUG":
			l.Debug(msg)
		case "WARNING", "WARN":
			l.Warn(msg)
		case "ERROR", "CRITICAL":
			l.Error(msg)
		default:
			l.Info(msg)
		}
	}
}

// extractMap normalises a value that may be map[string]any (JSON) or
// map[any]any (msgpack) into map[string]any. Returns nil for other types.
func extractMap(v any) map[string]any {
	if m, ok := v.(map[string]any); ok {
		return m
	}
	if m, ok := v.(map[any]any); ok {
		out := make(map[string]any, len(m))
		for k, val := range m {
			if ks, ok := k.(string); ok {
				out[ks] = val
			}
		}
		return out
	}
	return nil
}

// decodeStringSlice extracts a []string from a raw msgpack-decoded value.
// msgpack may decode a Python list-of-strings as []interface{} or []string
// depending on library version; this handles both, plus nil/empty.
func decodeStringSlice(v any) []string {
	if v == nil {
		return nil
	}
	switch val := v.(type) {
	case []string:
		return val
	case []any:
		out := make([]string, 0, len(val))
		for _, item := range val {
			if s, ok := item.(string); ok {
				out = append(out, s)
			}
		}
		return out
	default:
		return nil
	}
}
