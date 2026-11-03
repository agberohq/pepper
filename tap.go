package pepper

import (
	"time"

	"github.com/agberohq/pepper/inspect"
	"github.com/agberohq/pepper/internal/envelope"
)

// The inspector tap emits one event when a request leaves the node and one when
// the reply arrives. Both run on hot paths and return immediately when no
// inspector is bound.

// tap emits to the bound inspector, if any.
func (p *Pepper) tap(e inspect.Event) {
	if p.rt == nil || p.rt.inspector == nil {
		return
	}
	p.rt.inspector.Emit(e)
}

// tapWindow bounds the dispatch-time table used for reply latency. Entries for
// requests that never answer are dropped wholesale once it is exceeded.
const tapWindow = 8192

// noteDispatch records when a request left the node.
func (p *Pepper) noteDispatch(corrID string) {
	if corrID == "" {
		return
	}
	p.rt.tapMu.Lock()
	defer p.rt.tapMu.Unlock()
	if p.rt.tapTimes == nil {
		p.rt.tapTimes = make(map[string]time.Time, 64)
	}
	if len(p.rt.tapTimes) >= tapWindow {
		p.rt.tapTimes = make(map[string]time.Time, 64)
	}
	p.rt.tapTimes[corrID] = time.Now()
}

// responseLatency returns how long the request was out and forgets it, or 0 when
// the dispatch was never observed.
func (p *Pepper) responseLatency(corrID string) time.Duration {
	if corrID == "" {
		return 0
	}
	p.rt.tapMu.Lock()
	start, ok := p.rt.tapTimes[corrID]
	if ok {
		delete(p.rt.tapTimes, corrID)
	}
	p.rt.tapMu.Unlock()
	if !ok {
		return 0
	}
	return time.Since(start)
}

// tapDispatch records an outbound request. Called from the router's OnDispatch
// hook, which runs after the bus accepted the message.
func (p *Pepper) tapDispatch(env envelope.Envelope) {
	if p.rt == nil || p.rt.inspector == nil {
		return
	}
	p.noteDispatch(env.CorrID)
	p.tap(inspect.Event{
		Direction:  "→",
		Type:       string(env.MsgType),
		CorrID:     env.CorrID,
		OriginID:   env.OriginID,
		WorkerID:   env.WorkerID,
		Cap:        env.Cap,
		Group:      env.Group,
		Dispatch:   string(env.Dispatch),
		Hop:        env.Hop,
		PayloadLen: len(env.Payload),
	})
}

// tapResponse records an inbound frame. latency is 0 when the dispatch was not
// measured, which renders as absent rather than as an instant reply.
func (p *Pepper) tapResponse(env envelope.Data, payloadLen int, latency time.Duration, errCode string) {
	if p.rt == nil || p.rt.inspector == nil {
		return
	}
	latMs := latency.Milliseconds()
	if latMs < 0 {
		latMs = 0
	}
	p.tap(inspect.Event{
		Direction:  "←",
		Type:       env.MsgType(),
		CorrID:     env.CorrID(),
		OriginID:   env.OriginID(),
		WorkerID:   env.WorkerID(),
		Cap:        env.Cap(),
		Group:      env.Group(),
		Dispatch:   env.Dispatch(),
		Hop:        env.Hop(),
		LatencyMs:  latMs,
		ErrCode:    errCode,
		PayloadLen: payloadLen,
	})
}
