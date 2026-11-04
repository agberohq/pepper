package pepper

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestBootFailsFastWhenWorkerDies covers the case that used to cost the full
// boot timeout and then say nothing: a worker process that exits before it
// reports ready must fail Start() immediately, quoting its stderr.
func TestBootFailsFastWhenWorkerDies(t *testing.T) {
	pp, err := New(WithBootTimeout(10 * time.Second))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = pp.Stop() }()

	entry := &workerEntry{
		id: "w-dead", busAddr: "tcp://127.0.0.1:9999",
		done:        make(chan struct{}),
		stderr:      newLogTail(1024),
		interpreter: "/usr/bin/python3",
		runtimePath: "/opt/pepper/runtime/python/runtime.py",
	}
	pp.rt = &runtimeState{workerStates: sync.Map{}}
	pp.rt.workerStates.Store(entry.id, entry)
	_, _ = entry.stderr.Write([]byte("Traceback (most recent call last):\nModuleNotFoundError: No module named 'transport'\n"))
	entry.markExited(errors.New("exit status 3"))

	start := time.Now()
	err = pp.waitForFirstWorker(context.Background(), []string{entry.id})
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("waitForFirstWorker returned nil for a dead worker")
	}
	if elapsed > 2*time.Second {
		t.Errorf("took %v, want a fast failure rather than the boot timeout", elapsed)
	}
	for _, want := range []string{"w-dead", "exit status 3", "ModuleNotFoundError"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %q", err, want)
		}
	}
}

// TestBootTimeoutNamesTheWorker covers the slower path: the process is alive but
// never reports ready, so the error has to say who and where.
func TestBootTimeoutNamesTheWorker(t *testing.T) {
	pp, err := New(WithBootTimeout(50 * time.Millisecond))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = pp.Stop() }()

	entry := &workerEntry{
		id: "w-silent", busAddr: "tcp://127.0.0.1:9998",
		done:        make(chan struct{}),
		stderr:      newLogTail(1024),
		interpreter: "/usr/bin/python3.14",
		runtimePath: "/opt/pepper/runtime/python/runtime.py",
	}
	pp.rt = &runtimeState{workerStates: sync.Map{}}
	pp.rt.workerStates.Store(entry.id, entry)

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancel()

	err = pp.waitForFirstWorker(ctx, []string{entry.id})
	if err == nil {
		t.Fatal("waitForFirstWorker returned nil without a ready worker")
	}
	for _, want := range []string{"w-silent", "tcp://127.0.0.1:9998", "python3.14"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %q", err, want)
		}
	}
}
