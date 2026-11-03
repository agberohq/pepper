package cli

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// startFakeInspector serves query-mode requests on a unix socket, answering each
// with respond(command). It keeps accepting until the listener is closed, because
// some commands (status) open more than one connection.
func startFakeInspector(t *testing.T, respond func(command string) string) string {
	t.Helper()

	// Unix socket paths are length-limited; t.TempDir() can be long.
	dir, err := os.MkdirTemp("", "pepcli")
	if err != nil {
		t.Fatalf("temp dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "tap.sock")

	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}

			line, err := bufio.NewReader(conn).ReadBytes('\n')
			if err != nil {
				_ = conn.Close()
				continue
			}

			// The client must send {"query":true,...}: the inspector only treats
			// a message as a query when that flag is present.
			var req struct {
				Query   bool   `json:"query"`
				Command string `json:"command"`
			}
			if err := json.Unmarshal(line, &req); err != nil || !req.Query {
				_, _ = conn.Write([]byte(`{"error":"not a query"}` + "\n"))
				_ = conn.Close()
				continue
			}

			// The inspector replies with a single JSON line (it marshals the
			// response), so compact the fixture: multi-line fixtures would be
			// truncated by the client's line-based read.
			var compact bytes.Buffer
			if err := json.Compact(&compact, []byte(respond(req.Command))); err != nil {
				_ = conn.Close()
				t.Errorf("fixture for %q is not valid JSON: %v", req.Command, err)
				continue
			}
			_, _ = conn.Write([]byte(`{"data":` + compact.String() + "}\n"))
			_ = conn.Close()
		}
	}()

	return sock
}

// captureStdout runs fn with os.Stdout redirected and returns what was written.
func captureStdout(t *testing.T, fn func()) string {
	t.Helper()

	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	orig := os.Stdout
	os.Stdout = w
	defer func() { os.Stdout = orig }()

	fn()

	if err := w.Close(); err != nil {
		t.Fatalf("close pipe: %v", err)
	}
	out, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read pipe: %v", err)
	}
	return string(out)
}

// TestRunPluginsEndToEnd is the regression test for the old
// resp.Data.([]pluginInfo) assertion, which panicked on every query: JSON decodes
// "data" into []any, never into a concrete slice.
func TestRunPluginsEndToEnd(t *testing.T) {
	sock := startFakeInspector(t, func(string) string {
		return `[
		{"name":"text.summarize","version":"1.0.0","runtime":"python","groups":["text"],"source":"./caps/t.py"},
		{"name":"echo","version":"1.0.0","runtime":"python","groups":["default"],"source":"./caps/e.py"}
	]`
	})

	out := captureStdout(t, func() {
		runPlugins(sock, formatPlain, "", "", "name")
	})

	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 3 {
		t.Fatalf("want header + 2 rows, got %d lines:\n%s", len(lines), out)
	}
	if lines[0] != "NAME\tVERSION\tRUNTIME\tGROUPS\tSOURCE" {
		t.Errorf("header = %q", lines[0])
	}
	// Sorted by name: echo before text.summarize.
	if lines[1] != "echo\t1.0.0\tpython\tdefault\t./caps/e.py" {
		t.Errorf("row 1 = %q", lines[1])
	}
	if lines[2] != "text.summarize\t1.0.0\tpython\ttext\t./caps/t.py" {
		t.Errorf("row 2 = %q", lines[2])
	}
}

func TestRunStatusEndToEnd(t *testing.T) {
	// status opens two connections: one for status, one for the metrics summary.
	sock := startFakeInspector(t, func(command string) string {
		if command == "metrics" {
			return `[
				{"name":"pepper.requests.total","kind":"counter","value":12},
				{"name":"pepper.requests.inflight","kind":"gauge","value":2},
				{"name":"pepper.requests.latency_ms","kind":"histogram","value":8,"count":12,"p95":21.5,"p99":30}
			]`
		}
		return `{
			"workers":4,"ready_workers":4,"dead_workers":0,
			"open_circuits":0,"inflight_reqs":1,
			"coord_healthy":true,"coord_latency":1500000,
			"stream_dropped":0,"capabilities":7
		}`
	})

	out := captureStdout(t, func() {
		runStatus(sock, formatPlain)
	})

	if !strings.Contains(out, "HEALTHY") {
		t.Errorf("status output missing verdict:\n%s", out)
	}
	if !strings.Contains(out, "7") || !strings.Contains(out, "4 (4 ready, 0 dead)") {
		t.Errorf("status output missing counters:\n%s", out)
	}
	// The metrics line is what makes status actionable.
	if !strings.Contains(out, "12 total") || !strings.Contains(out, "2 inflight") ||
		!strings.Contains(out, "p95 21.5ms") {
		t.Errorf("status output missing the request metrics line:\n%s", out)
	}
}

func TestRunProcessListEndToEnd(t *testing.T) {
	sock := startFakeInspector(t, func(string) string {
		return `[
		{"id":"01HQ0000000000000000000001","cap":"audio.denoise","status":"running","percent_done":42,"started_at":"2026-01-01T10:00:00Z"}
	]`
	})

	out := captureStdout(t, func() {
		runProcessList(sock, formatTable)
	})

	if !strings.Contains(out, "audio.denoise") || !strings.Contains(out, "42%") {
		t.Errorf("process list output:\n%s", out)
	}
	if !strings.Contains(out, "1 process") {
		t.Errorf("missing footer count:\n%s", out)
	}
}
