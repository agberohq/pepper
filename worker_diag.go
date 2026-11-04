package pepper

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"
)

// logTail keeps the last few KiB a worker wrote to stderr. When a worker dies
// before it becomes ready, that text is the only real explanation available —
// a Python traceback, a missing module, a bad interpreter.
type logTail struct {
	mu  sync.Mutex
	buf []byte
	max int
}

func newLogTail(max int) *logTail { return &logTail{max: max} }

func (t *logTail) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.buf = append(t.buf, p...)
	if len(t.buf) > t.max {
		t.buf = t.buf[len(t.buf)-t.max:]
	}
	return len(p), nil
}

func (t *logTail) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return strings.TrimSpace(string(t.buf))
}

// markExited records how a worker process ended and closes its done channel.
func (e *workerEntry) markExited(err error) {
	e.mu.Lock()
	e.exitErr = err
	e.mu.Unlock()
	e.doneOnce.Do(func() { close(e.done) })
}

// exitState reports whether the process ended and, if so, how it ended and what
// it last wrote to stderr. The error is last, as staticcheck requires.
func (e *workerEntry) exitState() (exited bool, stderr string, err error) {
	select {
	case <-e.done:
		e.mu.Lock()
		defer e.mu.Unlock()
		if e.stderr != nil {
			stderr = e.stderr.String()
		}
		return true, stderr, e.exitErr
	default:
		return false, "", nil
	}
}

// waitForFirstWorker blocks until a worker reports ready. It fails immediately
// when every spawned worker process has died, and reports their stderr instead
// of waiting out the boot timeout — a worker that crashed on line 1 of a Python
// import should not cost 30 seconds and then say "timed out".
func (p *Pepper) waitForFirstWorker(ctx context.Context, workerIDs []string) error {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		if p.rt.readyWorkers.Load() > 0 {
			return nil
		}
		select {
		case <-p.rt.firstWorkerReady:
			return nil
		case <-ctx.Done():
			return p.bootFailure(workerIDs, ctx.Err())
		case <-ticker.C:
			if dead, err := p.allSpawnedWorkersDead(workerIDs); dead {
				return err
			}
		}
	}
}

// allSpawnedWorkersDead reports whether every worker process has exited without
// any of them becoming ready, building the error that explains why.
func (p *Pepper) allSpawnedWorkersDead(workerIDs []string) (bool, error) {
	var notes []string
	for _, id := range workerIDs {
		v, ok := p.rt.workerStates.Load(id)
		if !ok {
			continue
		}
		entry, ok := v.(*workerEntry)
		if !ok || entry.done == nil {
			continue // not a spawned process (Go, adapter, CLI runtimes)
		}
		exited, stderr, err := entry.exitState()
		if !exited {
			return false, nil
		}
		note := fmt.Sprintf("worker %q exited", id)
		if err != nil {
			note += ": " + err.Error()
		}
		if stderr != "" {
			note += "; stderr: " + firstLines(stderr, 8)
		} else {
			note += "; it wrote nothing to stderr"
		}
		notes = append(notes, note)
	}
	if len(notes) == 0 {
		return false, nil
	}
	return true, fmt.Errorf("pepper: boot: %s", strings.Join(notes, "; "))
}

// bootFailure explains a boot timeout with whatever is known about the workers.
func (p *Pepper) bootFailure(workerIDs []string, cause error) error {
	var notes []string
	for _, id := range workerIDs {
		v, ok := p.rt.workerStates.Load(id)
		if !ok {
			continue
		}
		entry, ok := v.(*workerEntry)
		if !ok {
			continue
		}
		state := fmt.Sprintf("worker %q never reported ready (bus %s)", id, entry.busAddr)
		if entry.interpreter != "" {
			state += fmt.Sprintf(" (interpreter %s, runtime %s)", entry.interpreter, entry.runtimePath)
		}
		if entry.done != nil {
			if exited, stderr, err := entry.exitState(); exited {
				state += " — it exited"
				if err != nil {
					state += ": " + err.Error()
				}
				if stderr != "" {
					state += "; stderr: " + firstLines(stderr, 8)
				}
			}
		}
		notes = append(notes, state)
	}
	if len(notes) == 0 {
		return fmt.Errorf("pepper: boot: timed out waiting for a worker to become ready: %w", cause)
	}
	return fmt.Errorf("pepper: boot: timed out after %s waiting for a worker: %s",
		p.bootTimeout(), strings.Join(notes, "; "))
}

// bootTimeout is the budget Start() gives workers to announce themselves.
func (p *Pepper) bootTimeout() time.Duration {
	if p.cfg.BootTimeout > 0 {
		return p.cfg.BootTimeout
	}
	if p.cfg.DefaultTimeout > 0 {
		return p.cfg.DefaultTimeout
	}
	return DefaultShutdownTimeout
}

// firstLines trims a captured stderr to its first n lines: a traceback starts
// with the interesting part, and the tail is usually repeated noise.
func firstLines(s string, n int) string {
	lines := strings.Split(s, "\n")
	if len(lines) > n {
		lines = append(lines[:n], "…")
	}
	return strings.Join(lines, " | ")
}
