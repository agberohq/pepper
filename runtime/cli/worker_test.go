package cli

import (
	"context"
	"encoding/json"
	"github.com/agberohq/pepper/internal/config"
	"testing"
	"time"

	"github.com/agberohq/pepper/internal/bus"
	"github.com/agberohq/pepper/internal/codec"
	"github.com/agberohq/pepper/internal/envelope"
	"github.com/olekukonko/ll"
)

// TestWorkerDeadlineZeroRuns checks a request without a deadline runs: the
// context must not be built from UnixMilli(0).
func TestWorkerDeadlineZeroRuns(t *testing.T) {
	bm := bus.NewMock()
	spec := CMD("sh", "-c", "cat | tr a-z A-Z").Stdin(JSONStdin).Stdout(JSONStdout).Build()
	w := NewBusWorker("w0", "caps.echo", spec, []string{"g"}, bm, codec.JSON, nil, 0, ll.New("test"))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := w.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer w.Stop()

	resCh := make(chan string, 1)
	subCtx, cancelSub := context.WithCancel(ctx)
	defer cancelSub()
	go func() {
		resTopic := bus.TopicRes("w-origin")
		for {
			ch, err := bm.Subscribe(subCtx, resTopic)
			if err != nil {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			for msg := range ch {
				resCh <- string(msg.Data)
				return
			}
		}
	}()

	env := envelope.Envelope{
		ProtoVer: config.ProtoVer,
		MsgType:  config.MsgReq,
		CorrID:   "c1",
		OriginID: "w-origin",
		WorkerID: "w0",
		Cap:      "caps.echo",
		// DeadlineMs: 0 — deliberate.
		Payload: []byte(`{"msg":"hello"}`),
	}
	data, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	if err := bm.Publish(bus.TopicPub("g"), data); err != nil {
		t.Fatalf("publish: %v", err)
	}

	select {
	case msg := <-resCh:
		var res envelope.Envelope
		if json.Unmarshal([]byte(msg), &res) != nil {
			t.Fatalf("undecodable response: %q", msg)
		}
		if res.MsgType != config.MsgRes {
			t.Fatalf("got msg_type %q, want res", string(res.MsgType))
		}
	case <-time.After(4 * time.Second):
		t.Fatal("no response for a deadline-less request within 4s")
	}
}
