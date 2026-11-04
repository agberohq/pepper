# Pepper — Go + Python runtime
.PHONY: all test go-test go-test-unit go-real go-real-smoke go-real-whisper \
        go-real-pipeline go-real-recycle go-real-cli go-real-song \
        python-test python-test-unit python-setup \
        check-services python-setup-real clean release release-dry \
        integration-up integration-down test-integration

PYTHON_DIR := runtime/python
VENV        := .venv
PYTHON      := $(VENV)/bin/python
PIP         := $(VENV)/bin/pip
PYTEST      := $(VENV)/bin/pytest

# ── External service addresses ─────────────────────────────────────────────────
PEPPER_TEST_REDIS_HOST ?= 127.0.0.1
PEPPER_TEST_REDIS_PORT ?= 6379
PEPPER_TEST_NATS_HOST  ?= 127.0.0.1
PEPPER_TEST_NATS_PORT  ?= 4222

export PEPPER_TEST_REDIS_HOST
export PEPPER_TEST_REDIS_PORT
export PEPPER_TEST_NATS_HOST
export PEPPER_TEST_NATS_PORT

# ── Real-test tuning (override on the command line or in env) ──────────────────
# Model size for faster-whisper: tiny | base | small | medium | large-v3
PEPPER_WHISPER_MODEL ?= tiny
# Ollama model to use (auto-detected if blank)
PEPPER_OLLAMA_MODEL  ?=
# Path to a real WAV file for the full pipeline test (silence used if blank)
PEPPER_TEST_AUDIO    ?=
# Path to an MP3/audio file for the song analysis test (placeholder tone used if blank)
PEPPER_TEST_MP3      ?=
# Google Gemini API key — if set, song analysis uses Gemini instead of Ollama
PEPPER_GEMINI_KEY    ?=
# HuggingFace model cache dir (leave blank to use ~/.cache/huggingface)
HF_HOME              ?=

export PEPPER_WHISPER_MODEL
export PEPPER_OLLAMA_MODEL
export PEPPER_TEST_AUDIO
export PEPPER_TEST_MP3
export PEPPER_GEMINI_KEY
export HF_HOME

all: test

# ─── Standard Go tests (race detector, all packages) ─────────────────────────
# Redis and NATS bus tests skip automatically when the service is not running.
# The timeout is generous because -race slows the subprocess and probe tests by
# roughly an order of magnitude.
go-test:
	go test -count=1 ./... -race -timeout 900s -cover -v

# Unit tests only — no external services, no Python, no models:
go-test-unit:
	go test -count=1 ./... -race -timeout 900s -run "^Test[^(Redis|NATS|Real)]"

# ─── Coordination backends (Redis + NATS) ─────────────────────────────────────
# The cluster and coord tests skip themselves when nothing answers on the port.
# This lane starts containers on non-standard ports so the thing under test is
# the container, not whatever Redis happens to be running already.
INTEGRATION_DIR  := tests/integration
INTEGRATION_ENV  := PEPPER_TEST_REDIS=redis://127.0.0.1:16379 \
                    PEPPER_TEST_NATS=nats://127.0.0.1:14222 \
                    PEPPER_TEST_REDIS_HOST=127.0.0.1 PEPPER_TEST_REDIS_PORT=16379 \
                    PEPPER_TEST_NATS_HOST=127.0.0.1 PEPPER_TEST_NATS_PORT=14222

.PHONY: integration-up integration-down test-integration
integration-up:
	docker compose -f $(INTEGRATION_DIR)/docker-compose.yml up -d --wait

integration-down:
	docker compose -f $(INTEGRATION_DIR)/docker-compose.yml down -v

# Run the backend-dependent tests against the containers. The env vars are what
# the tests read; a test that cannot reach its backend skips loudly, so a green
# run here means both backends were actually exercised.
test-integration: integration-up
	@echo "→ coordination backends up (redis :16379, nats :14222)"
	$(INTEGRATION_ENV) go test -count=1 -v \
		-run "Redis|NATS|Coord|Cluster|DSN" ./internal/coord/... ./tests/...
	@echo "→ leaving containers running; 'make integration-down' removes them"

# ─── Real pipeline integration tests ─────────────────────────────────────────
# Each target runs a focused subset so you can iterate quickly.
#
# IMPORTANT: real tests use the .venv Python so packages installed via
# "make python-setup" (faster-whisper, msgpack, etc.) are visible to both
# the Go package-check (requirePythonPackage) and the spawned worker processes.
# The PATH prepend below ensures system calls to python3 resolve to .venv/bin/python3.
#
# Dependency map:
#   go-real-smoke    → python3 + msgpack (no model download)
#   go-real-cli      → python3 + msgpack + ffprobe
#   go-real-whisper  → python3 + msgpack + faster-whisper (downloads ~75 MB on first run)
#   go-real-pipeline → python3 + msgpack + faster-whisper + Ollama running
#   go-real-recycle  → python3 + msgpack + faster-whisper
#   go-real-song     → python3 + msgpack + faster-whisper + ffmpeg + Ollama/Gemini
#   go-real          → all of the above
#
# Install real-test deps (one-time):
#   make python-setup
#   .venv/bin/pip install faster-whisper

# Absolute path to the venv python3 — used to prepend PATH for real tests.
VENV_PYTHON_DIR := $(abspath $(VENV)/bin)


# Smoke: Python subprocess + bus round-trip only. No model, no GPU.
go-real-nomic:
	PATH=$(VENV_PYTHON_DIR):$$PATH PEPPER_REAL_TESTS=1 go test -v -count=1 \
		-run "^TestNomic" \
		-timeout 300s \
		./tests/...

go-real-nomic-bench:
	PATH=$(VENV_PYTHON_DIR):$$PATH PEPPER_REAL_TESTS=1 go test -bench=BenchmarkNomic \
		-run=^$ \
		-benchmem \
		-benchtime=10s \
		-count=2 \
		-timeout 300s \
		./tests/...

# Smoke: Python subprocess + bus round-trip only. No model, no GPU.
go-real-smoke:
	PATH=$(VENV_PYTHON_DIR):$$PATH PEPPER_REAL_TESTS=1 go test -v -count=1 \
		-run TestRealDenoisePassthrough \
		-timeout 60s .

# CLI adapter: verifies ffprobe via Python subprocess.
go-real-cli:
	PATH=$(VENV_PYTHON_DIR):$$PATH PEPPER_REAL_TESTS=1 go test -v -count=1 \
		-run TestRealCLIAdapter \
		-timeout 60s .

# Whisper cold/warm: measures model caching. Downloads model on first run.
# Set PEPPER_WHISPER_MODEL=base for better accuracy, tiny for speed.
go-real-whisper:
	@echo "Whisper model : $(PEPPER_WHISPER_MODEL)"
	@echo "HF cache      : $${HF_HOME:-~/.cache/huggingface}"
	PATH=$(VENV_PYTHON_DIR):$$PATH PEPPER_REAL_TESTS=1 go test -v -count=1 \
		-run TestRealWhisperColdWarm \
		-timeout 240s .

# Worker recycle: MaxRequests=2, sends 4 requests, observes respawn + model reload.
go-real-recycle:
	@echo "Whisper model : $(PEPPER_WHISPER_MODEL)"
	PATH=$(VENV_PYTHON_DIR):$$PATH PEPPER_REAL_TESTS=1 go test -v -count=1 \
		-run TestRealWorkerRecycle \
		-timeout 240s .

# Full pipeline: audio → denoise → Whisper → Ollama LLM.
# Set PEPPER_TEST_AUDIO=/path/to/speech.wav for a real transcript.
# Requires Ollama running: ollama serve && ollama pull gemma:2b
go-real-pipeline:
	@echo "Whisper model : $(PEPPER_WHISPER_MODEL)"
	@echo "Ollama model  : $${PEPPER_OLLAMA_MODEL:-auto-detect}"
	@echo "Audio input   : $${PEPPER_TEST_AUDIO:-[generated silence]}"
	PATH=$(VENV_PYTHON_DIR):$$PATH PEPPER_REAL_TESTS=1 go test -v -count=1 \
		-run TestRealFullPipeline \
		-timeout 240s .

# Song analysis: MP3/audio → ffmpeg → Whisper lyrics → Ollama/Gemini analysis.
# Uses tests/testdata/audio/sample.mp3 by default (placeholder tone).
# Replace with a real song for a meaningful transcript.
#   Ollama:  make go-real-song                                 (needs Ollama running)
#   Gemini:  make go-real-song PEPPER_GEMINI_KEY=AIza...      (cloud, no local GPU)
#   Custom:  make go-real-song PEPPER_TEST_MP3=/path/to/song.mp3
go-real-song:
	@echo "Whisper model : $(PEPPER_WHISPER_MODEL)"
	@echo "Audio input   : $${PEPPER_TEST_MP3:-tests/testdata/audio/sample.mp3 (placeholder)}"
	@if [ -n "$(PEPPER_GEMINI_KEY)" ]; then echo "LLM backend   : Gemini"; 	  else echo "LLM backend   : Ollama ($${PEPPER_OLLAMA_MODEL:-auto-detect})"; fi
	PATH=$(VENV_PYTHON_DIR):$$PATH PEPPER_REAL_TESTS=1 go test -v -count=1 \
		-run TestRealSongAnalysis \
		-timeout 240s ./tests/...

# Run all real tests in dependency order.
# Each test skips individually if its requirements aren't met.
go-real:
	@echo "═══════════════════════════════════════════════"
	@echo "  Pepper real integration tests"
	@echo "  Whisper model : $(PEPPER_WHISPER_MODEL)"
	@echo "  HF cache      : $${HF_HOME:-~/.cache/huggingface}"
	@echo "  Audio (WAV)   : $${PEPPER_TEST_AUDIO:-[generated silence]}"
	@echo "  Audio (MP3)   : $${PEPPER_TEST_MP3:-tests/testdata/audio/sample.mp3}"
	@echo "  Ollama model  : $${PEPPER_OLLAMA_MODEL:-auto-detect}"
	@if [ -n "$${PEPPER_GEMINI_KEY}" ]; then echo "  LLM backend   : Gemini (song test)"; fi
	@echo "═══════════════════════════════════════════════"
	PATH=$(VENV_PYTHON_DIR):$$PATH PEPPER_REAL_TESTS=1 go test -v -count=1 \
		-run "^TestReal" \
		-timeout 600s .


# Requires Redis and/or NATS running locally.
#
#   Start services:
#     redis-server &
#     nats-server -js &
#
#   Run all cluster tests (both backends):
#     make go-real-cluster
#
#   Run a specific backend:
#     make go-real-cluster-redis
#     make go-real-cluster-nats
#
#   Override service addresses:
#     make go-real-cluster PEPPER_TEST_REDIS_HOST=10.0.0.1

go-real-cluster-redis:
	@echo "Cluster backend : Redis ($(PEPPER_TEST_REDIS_HOST):$(PEPPER_TEST_REDIS_PORT))"
	PATH=$(VENV_PYTHON_DIR):$$PATH PEPPER_REAL_TESTS=1 go test -v -count=1 \
		-run TestRealClusterRedis \
		-timeout 240s ./tests/...

go-real-cluster-nats:
	@echo "Cluster backend : NATS ($(PEPPER_TEST_NATS_HOST):$(PEPPER_TEST_NATS_PORT))"
	PATH=$(VENV_PYTHON_DIR):$$PATH PEPPER_REAL_TESTS=1 go test -v -count=1 \
		-run TestRealClusterNATS \
		-timeout 240s ./tests/...

go-real-cluster-mula:
	@echo "Cluster backend : NATS ($(PEPPER_TEST_NATS_HOST):$(PEPPER_TEST_NATS_PORT))"
	PATH=$(VENV_PYTHON_DIR):$$PATH PEPPER_REAL_TESTS=1 go test -v -count=1 \
		-run TestRealClusterMula \
		-timeout 240s ./tests/...

go-real-cluster: go-real-cluster-redis go-real-cluster-nats


# ─── Rust runtime tests ──────────────────────────────────────────────────────
# Protocol, framing, nullable-decode and blob tests for runtime/rust.
# The Go-side end-to-end test (tests/rust_runtime_test.go) also needs cargo.
rust-test:
	cd runtime/rust && cargo test

# ─── Python tests ─────────────────────────────────────────────────────────────
python-test: python-setup
	$(PYTEST) $(PYTHON_DIR) -v

python-test-unit: python-setup
	$(PYTEST) $(PYTHON_DIR) -v -k "not (Redis or NATS or redis or nats)"

# ─── Python venv ──────────────────────────────────────────────────────────────
python-setup: $(VENV)/bin/pytest

$(VENV)/bin/pytest: $(PYTHON_DIR)/pyproject.toml
	@test -d $(VENV) || python3 -m venv $(VENV)
	$(PIP) install --upgrade pip
	$(PIP) install -e $(PYTHON_DIR)[dev]
	@touch $(VENV)/bin/pytest

# Install real-test Python deps (faster-whisper etc) into the venv.
# Run this once before make go-real-whisper / go-real-song / go-real-pipeline.
python-setup-real: python-setup
	$(PIP) install faster-whisper
	$(PIP) install msgpack
	$(PIP) install nomic

# ─── Both ─────────────────────────────────────────────────────────────────────
test: go-test python-test rust-test

# ─── Service + environment check ─────────────────────────────────────────────
check-services:
	@echo "External services:"
	@nc -zw1 $(PEPPER_TEST_REDIS_HOST) $(PEPPER_TEST_REDIS_PORT) 2>/dev/null \
		&& echo "  Redis  $(PEPPER_TEST_REDIS_HOST):$(PEPPER_TEST_REDIS_PORT) ✓" \
		|| echo "  Redis  $(PEPPER_TEST_REDIS_HOST):$(PEPPER_TEST_REDIS_PORT) ✗ (bus tests skip)"
	@nc -zw1 $(PEPPER_TEST_NATS_HOST) $(PEPPER_TEST_NATS_PORT) 2>/dev/null \
		&& echo "  NATS   $(PEPPER_TEST_NATS_HOST):$(PEPPER_TEST_NATS_PORT) ✓" \
		|| echo "  NATS   $(PEPPER_TEST_NATS_HOST):$(PEPPER_TEST_NATS_PORT) ✗ (bus tests skip)"
	@nc -zw1 127.0.0.1 11434 2>/dev/null \
		&& echo "  Ollama 127.0.0.1:11434 ✓" \
		|| echo "  Ollama 127.0.0.1:11434 ✗ (go-real-pipeline skips)"
	@echo ""
	@echo "Real test environment:"
	@$(VENV)/bin/python3 -c "import faster_whisper; print('  faster-whisper ✓')" 2>/dev/null \
		|| echo "  faster-whisper ✗ (run: .venv/bin/pip install faster-whisper)"
	@python3 -c "import msgpack; print('  msgpack        ✓')" 2>/dev/null \
		|| echo "  msgpack        ✗ (all Python tests skip)"
	@command -v sox >/dev/null 2>&1 \
		&& echo "  sox            ✓ (real noise reduction)" \
		|| echo "  sox            ✗ (denoise falls back to passthrough)"
	@command -v ffprobe >/dev/null 2>&1 \
		&& echo "  ffprobe        ✓" \
		|| echo "  ffprobe        ✗ (go-real-cli skips)"
	@command -v ffmpeg >/dev/null 2>&1 \
		&& echo "  ffmpeg         ✓" \
		|| echo "  ffmpeg         ✗ (go-real-song skips)"
	@nvidia-smi >/dev/null 2>&1 \
		&& echo "  GPU            ✓" \
		|| echo "  GPU            ✗ (Whisper runs on CPU)"
	@echo ""
	@echo "Model cache: $${HF_HOME:-~/.cache/huggingface}"
	@ls "$${HF_HOME:-$$HOME/.cache/huggingface}/hub/" 2>/dev/null \
		| grep -i whisper \
		| sed 's/^/  cached: /' \
		|| echo "  (no Whisper models cached yet)"

# ─── Release ──────────────────────────────────────────────────────────────────
# Cuts a version tag. Pushing the tag is what triggers the release workflow
# (.github/workflows/release.yml), which builds and publishes the binaries.
#
#   make release                patch bump   (0.0.0 → 0.0.1)
#   make release BUMP=minor     minor bump   (0.0.1 → 0.1.0)
#   make release BUMP=major     major bump   (0.0.1 → 1.0.0)
#   make release TAG=v1.2.3     explicit version, no bump
#   make release-dry            show what would happen, change nothing
#
# Refuses a dirty tree, runs the Go test suite first, and will not reuse a tag.
# Needs sed/awk, so run it from macOS or Linux, not from a Windows shell.

LAST_TAG ?= $(shell git describe --tags --abbrev=0 --match 'v[0-9]*' 2>/dev/null || echo v0.0.0)
BUMP     ?= patch

# v1.2.3 bumped by patch|minor|major → v1.2.4 | v1.3.0 | v2.0.0
define bump_version
$(shell echo "$(1)" | sed 's/^v//' | awk -v b="$(2)" -F. '{ \
	maj = $$1 + 0; min = $$2 + 0; pat = $$3 + 0; \
	if (b == "major")      { maj++; min = 0; pat = 0 } \
	else if (b == "minor") { min++; pat = 0 } \
	else                   { pat++ } \
	printf "v%d.%d.%d", maj, min, pat }')
endef

RELEASE_VERSION := $(if $(TAG),$(TAG),$(call bump_version,$(LAST_TAG),$(BUMP)))

release-dry:
	@echo "last tag : $(LAST_TAG)"
	@echo "bump     : $(BUMP)"
	@echo "next     : $(RELEASE_VERSION)"
	@echo "(dry run — nothing tagged)"

release:
	@case "$(BUMP)" in patch|minor|major) ;; \
		*) echo "BUMP must be patch, minor or major (got '$(BUMP)')"; exit 2 ;; esac
	@test -z "$$(git status --porcelain --untracked-files=no)" || { \
		echo "uncommitted changes — commit or stash first:"; \
		git status --short --untracked-files=no; exit 1; }
	@untracked=$$(git status --porcelain | grep '^??' || true); \
		if [ -n "$$untracked" ]; then \
			echo "note: untracked files are not part of the tag:"; \
			echo "$$untracked" | sed 's/^/  /'; fi
	@if git rev-parse -q --verify "refs/tags/$(RELEASE_VERSION)" >/dev/null; then \
		echo "tag $(RELEASE_VERSION) already exists"; exit 1; fi
	@branch=$$(git rev-parse --abbrev-ref HEAD); \
		[ "$$branch" = "main" ] || echo "note: on '$$branch', not main"
	@echo "releasing $(LAST_TAG) → $(RELEASE_VERSION)"
	@$(MAKE) --no-print-directory go-test
	@git tag -a "$(RELEASE_VERSION)" -m "pepper $(RELEASE_VERSION)"
	@git push origin "$(RELEASE_VERSION)"
	@echo "pushed $(RELEASE_VERSION) — release.yml is building the binaries"

# ─── Cleanup ──────────────────────────────────────────────────────────────────
clean:
	rm -rf $(VENV)
	go clean -testcache
