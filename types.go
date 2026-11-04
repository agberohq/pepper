package pepper

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/agberohq/pepper/inspect"
	"github.com/agberohq/pepper/internal/blob"
	"github.com/agberohq/pepper/internal/bus"
	"github.com/agberohq/pepper/internal/pending"
	"github.com/agberohq/pepper/internal/router"
	"github.com/agberohq/pepper/internal/sub"
	"github.com/olekukonko/jack"
)

// Vars is the input map for pp.Run() raw snippet execution.
type Vars = map[string]any

type runtimeState struct {
	bus              bus.Bus
	readyWorkers     atomic.Int32
	firstWorkerReady chan struct{}
	workerStates     sync.Map
	loopers          sync.Map
	bgCtx            context.Context
	bgCancel         context.CancelFunc
	router           *router.Router
	blob             *blob.Manager
	reqReaper        *jack.Reaper
	blobReaper       *jack.Reaper
	doctor           *jack.Doctor
	subManager       sub.Manager
	inspector        *inspect.Inspector

	// Dispatch times for reply latency. Only filled while an inspector is bound.
	tapMu    sync.Mutex
	tapTimes map[string]time.Time
}

type workerEntry struct {
	id, busAddr string
	groups      []string
	caps        []string
	ready       bool
	wc          WorkerConfig

	// Process tracking, for spawned workers only (Python and friends). done is
	// closed when the process exits, so boot can fail fast instead of waiting
	// out the timeout on a worker that already died.
	done        chan struct{}
	doneOnce    sync.Once
	mu          sync.Mutex
	exitErr     error
	stderr      *logTail
	interpreter string
	runtimePath string
}

// WorkerError is returned when a worker process reports a typed error code.
type WorkerError struct{ Code, Message string }

func (e *WorkerError) Error() string { return fmt.Sprintf("worker error [%s]: %s", e.Code, e.Message) }

// rawBidiStream is the untyped handle returned by openRawStream.
// BidiStream[In, Out] wraps it.
type rawBidiStream struct {
	streamID string
	corrID   string
	outCh    <-chan pending.Response
	pp       *Pepper
}
