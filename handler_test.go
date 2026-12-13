package victoriaslog

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// capture starts a test HTTP server and returns a handler that records all
// received NDJSON records, plus a thread-safe getter for those records.
func capture(t *testing.T) (baseURL string, bodies func() []map[string]any) {
	t.Helper()
	var (
		mu       sync.Mutex
		received []map[string]any
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read body: %v", err)
			return
		}
		var parsed []map[string]any
		for _, line := range bytes.Split(b, []byte("\n")) {
			line = bytes.TrimSpace(line)
			if len(line) == 0 {
				continue
			}
			var m map[string]any
			if err := json.Unmarshal(line, &m); err != nil {
				t.Errorf("unmarshal body line %q: %v", line, err)
				return
			}
			parsed = append(parsed, m)
		}
		mu.Lock()
		received = append(received, parsed...)
		mu.Unlock()
	}))
	t.Cleanup(srv.Close)
	return srv.URL, func() []map[string]any {
		mu.Lock()
		defer mu.Unlock()
		out := make([]map[string]any, len(received))
		copy(out, received)
		return out
	}
}

func closeOnCleanup(t *testing.T, h *Handler) {
	t.Helper()
	t.Cleanup(func() {
		_ = h.Close(context.Background())
	})
}

func flushOrFail(t *testing.T, h *Handler) {
	t.Helper()
	if err := h.Flush(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}
}

func TestHandle_basicFields(t *testing.T) {
	url, bodies := capture(t)
	h := New(url, "svc", "1.0", "i1")
	closeOnCleanup(t, h)
	slog.New(h).Info("hello")
	flushOrFail(t, h)

	got := bodies()
	if len(got) != 1 {
		t.Fatalf("expected 1 record, got %d", len(got))
	}
	m := got[0]

	if m["_msg"] != "hello" {
		t.Errorf("_msg = %v, want hello", m["_msg"])
	}
	if m["service.name"] != "svc" {
		t.Errorf("service.name = %v, want svc", m["service.name"])
	}
	if m["service.version"] != "1.0" {
		t.Errorf("service.version = %v, want 1.0", m["service.version"])
	}
	if m["service.instance"] != "i1" {
		t.Errorf("service.instance = %v, want i1", m["service.instance"])
	}
	if m["level"] == nil {
		t.Error("level missing")
	}
	if m["_time"] == nil {
		t.Error("_time missing")
	}
	if m["source"] == nil {
		t.Error("source missing")
	}
}

func TestHandle_attrsAtTopLevel(t *testing.T) {
	url, bodies := capture(t)
	h := New(url, "svc", "1.0", "i1")
	closeOnCleanup(t, h)
	slog.New(h).Info("msg", "key", "val")
	flushOrFail(t, h)

	m := bodies()[0]
	if m["key"] != "val" {
		t.Errorf("key = %v, want val", m["key"])
	}
}

func TestWithAttrs_attrsAppearsInEveryRecord(t *testing.T) {
	url, bodies := capture(t)
	root := New(url, "svc", "1.0", "i1")
	closeOnCleanup(t, root)
	h := root.WithAttrs([]slog.Attr{slog.String("env", "prod")})
	slog.New(h).Info("first")
	slog.New(h).Info("second")
	flushOrFail(t, root)

	got := bodies()
	if len(got) != 2 {
		t.Fatalf("expected 2 records, got %d", len(got))
	}
	for _, m := range got {
		if m["env"] != "prod" {
			t.Errorf("env = %v, want prod", m["env"])
		}
	}
}

func TestWithGroup_attrsNestedUnderGroup(t *testing.T) {
	url, bodies := capture(t)
	root := New(url, "svc", "1.0", "i1")
	closeOnCleanup(t, root)
	h := root.WithGroup("req")
	slog.New(h).Info("msg", "method", "GET")
	flushOrFail(t, root)

	m := bodies()[0]
	req, ok := m["req"].(map[string]any)
	if !ok {
		t.Fatalf("req group missing or wrong type, got %T: %v", m["req"], m["req"])
	}
	if req["method"] != "GET" {
		t.Errorf("req.method = %v, want GET", req["method"])
	}
	// top-level key must not exist
	if m["method"] != nil {
		t.Errorf("method leaked to top level")
	}
}

func TestWithGroup_emptyNameIsNoop(t *testing.T) {
	url, _ := capture(t)
	h := New(url, "svc", "1.0", "i1")
	closeOnCleanup(t, h)
	h2 := h.WithGroup("")
	if h != h2 {
		t.Error("WithGroup(\"\") should return the same handler")
	}
}

// TestWithGroup_siblingIsolation catches the slice-aliasing bug:
// two sibling WithGroup calls must not share backing array.
func TestWithGroup_siblingIsolation(t *testing.T) {
	url, bodies := capture(t)
	root := New(url, "svc", "1.0", "i1")
	closeOnCleanup(t, root)
	base := root.WithGroup("outer")
	h1 := base.WithGroup("alpha")
	h2 := base.WithGroup("beta")

	slog.New(h1).Info("from-alpha")
	slog.New(h2).Info("from-beta")
	flushOrFail(t, root)

	got := bodies()
	if len(got) != 2 {
		t.Fatalf("expected 2 records, got %d", len(got))
	}

	m1 := got[0]
	outer1, ok := m1["outer"].(map[string]any)
	if !ok {
		t.Fatalf("first record: outer missing, got %v", m1)
	}
	if outer1["alpha"] == nil {
		t.Error("first record: outer.alpha missing")
	}
	if outer1["beta"] != nil {
		t.Error("first record: outer.beta must not appear (sibling alias)")
	}

	m2 := got[1]
	outer2, ok := m2["outer"].(map[string]any)
	if !ok {
		t.Fatalf("second record: outer missing, got %v", m2)
	}
	if outer2["beta"] == nil {
		t.Error("second record: outer.beta missing")
	}
	if outer2["alpha"] != nil {
		t.Error("second record: outer.alpha must not appear (sibling alias)")
	}
}

// TestWithAttrs_preservesCurrentGroup catches the bug where WithAttrs dropped
// currentGroup, causing subsequent Handle calls to write at the wrong level.
func TestWithAttrs_preservesCurrentGroup(t *testing.T) {
	url, bodies := capture(t)
	root := New(url, "svc", "1.0", "i1")
	closeOnCleanup(t, root)
	h := root.
		WithGroup("grp").
		WithAttrs([]slog.Attr{slog.String("preset", "yes")})

	slog.New(h).Info("msg", "runtime", "val")
	flushOrFail(t, root)

	m := bodies()[0]
	grp, ok := m["grp"].(map[string]any)
	if !ok {
		t.Fatalf("grp missing, got %v", m)
	}
	if grp["preset"] != "yes" {
		t.Errorf("grp.preset = %v, want yes", grp["preset"])
	}
	if grp["runtime"] != "val" {
		t.Errorf("grp.runtime = %v, want val", grp["runtime"])
	}
	// neither key should leak to top level
	if m["preset"] != nil {
		t.Error("preset leaked to top level")
	}
	if m["runtime"] != nil {
		t.Error("runtime leaked to top level")
	}
}

func TestWithGroup_chainedGroups(t *testing.T) {
	url, bodies := capture(t)
	root := New(url, "svc", "1.0", "i1")
	closeOnCleanup(t, root)
	h := root.WithGroup("a").WithGroup("b")
	slog.New(h).Info("msg", "k", "v")
	flushOrFail(t, root)

	m := bodies()[0]
	a, ok := m["a"].(map[string]any)
	if !ok {
		t.Fatalf("a missing, got %v", m)
	}
	b, ok := a["b"].(map[string]any)
	if !ok {
		t.Fatalf("a.b missing, got %v", a)
	}
	if b["k"] != "v" {
		t.Errorf("a.b.k = %v, want v", b["k"])
	}
}

func TestWithLevel(t *testing.T) {
	ctx := context.Background()

	t.Run("nil defaults to all enabled", func(t *testing.T) {
		url, _ := capture(t)
		h := New(url, "svc", "1.0", "i1", WithLevel(nil))
		closeOnCleanup(t, h)
		if !h.Enabled(ctx, slog.LevelDebug-10) {
			t.Fatal("Enabled should return true when level is nil")
		}
	})

	t.Run("static level", func(t *testing.T) {
		url, bodies := capture(t)
		h := New(url, "svc", "1.0", "i1", WithLevel(slog.LevelWarn))
		closeOnCleanup(t, h)

		logger := slog.New(h)
		logger.Debug("debug-msg")
		logger.Info("info-msg")
		logger.Warn("warn-msg")
		logger.Error("error-msg")
		flushOrFail(t, h)

		got := bodies()
		if len(got) != 2 {
			t.Fatalf("expected 2 records, got %d", len(got))
		}
		if got[0]["_msg"] != "warn-msg" || got[1]["_msg"] != "error-msg" {
			t.Errorf("unexpected messages: %v, %v", got[0]["_msg"], got[1]["_msg"])
		}
	})

	t.Run("dynamic LevelVar", func(t *testing.T) {
		url, bodies := capture(t)
		var lvl slog.LevelVar // defaults to Info
		h := New(url, "svc", "1.0", "i1", WithLevel(&lvl))
		closeOnCleanup(t, h)

		logger := slog.New(h)
		logger.Debug("dropped-debug")
		logger.Info("kept-info")
		lvl.Set(slog.LevelDebug)
		logger.Debug("kept-debug")
		flushOrFail(t, h)

		got := bodies()
		if len(got) != 2 {
			t.Fatalf("expected 2 records, got %d", len(got))
		}
		if got[0]["_msg"] != "kept-info" || got[1]["_msg"] != "kept-debug" {
			t.Errorf("unexpected messages: %v, %v", got[0]["_msg"], got[1]["_msg"])
		}
	})
}

func TestHandle_nonBlockingAndDropsWhenSlow(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		once.Do(func() { close(started) })
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) })

	h := New(srv.URL, "svc", "1.0", "i1", WithQueueSize(2), WithBatchSize(1))
	logger := slog.New(h)

	// Trigger the first request and wait until the worker is stalled in HTTP Do.
	logger.Info("first")
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for stalled server request")
	}

	start := time.Now()
	for range 20 {
		logger.Info("burst")
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("Handle blocked for %v while server was stalled", elapsed)
	}

	if got := h.Dropped(); got == 0 {
		t.Fatal("expected Dropped() > 0 when queue overflows")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	closeStart := time.Now()
	err := h.Close(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close error = %v, want context.DeadlineExceeded", err)
	}
	if elapsed := time.Since(closeStart); elapsed > 500*time.Millisecond {
		t.Fatalf("Close took %v after timeout", elapsed)
	}
}

func TestClose_flushesQueuedRecords(t *testing.T) {
	url, bodies := capture(t)
	h := New(url, "svc", "1.0", "i1", WithQueueSize(128), WithBatchSize(10))
	logger := slog.New(h)

	const total = 35
	for i := range total {
		logger.Info("msg", "seq", i)
	}

	if err := h.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := h.Close(context.Background()); err != nil {
		t.Fatalf("second Close should be idempotent, got: %v", err)
	}

	// Logging after Close must be a safe no-op.
	logger.Info("after-close")

	got := bodies()
	if len(got) != total {
		t.Fatalf("expected %d flushed records, got %d", total, len(got))
	}
	if h.Dropped() != 0 {
		t.Errorf("Dropped() = %d, want 0", h.Dropped())
	}
}

type valuerString string

func (v valuerString) LogValue() slog.Value {
	return slog.StringValue("resolved:" + string(v))
}

type valuerGroup struct{}

func (valuerGroup) LogValue() slog.Value {
	return slog.GroupValue(slog.String("k", "v"))
}

type customTypedErr struct{ msg string }

func (e *customTypedErr) Error() string { return e.msg }

type jsonMarshalerErr struct{}

func (jsonMarshalerErr) Error() string { return "fallback" }
func (jsonMarshalerErr) MarshalJSON() ([]byte, error) {
	return []byte(`{"custom":"json"}`), nil
}

type textMarshalerErr struct{}

func (textMarshalerErr) Error() string                { return "fallback" }
func (textMarshalerErr) MarshalText() ([]byte, error) { return []byte("custom-text"), nil }

func TestHandle_errorGroupAndLogValuer(t *testing.T) {
	var seenPath string
	var pathMu sync.Mutex
	var (
		mu       sync.Mutex
		received []map[string]any
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pathMu.Lock()
		seenPath = r.URL.Path
		pathMu.Unlock()

		b, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read body: %v", err)
			return
		}
		for _, line := range bytes.Split(b, []byte("\n")) {
			line = bytes.TrimSpace(line)
			if len(line) == 0 {
				continue
			}
			var m map[string]any
			if err := json.Unmarshal(line, &m); err != nil {
				t.Errorf("unmarshal: %v", err)
				return
			}
			mu.Lock()
			received = append(received, m)
			mu.Unlock()
		}
	}))
	t.Cleanup(srv.Close)

	// Trailing slashes should be trimmed.
	h := New(srv.URL+"///", "svc", "1.0", "i1")
	closeOnCleanup(t, h)

	var nilTypedErr *customTypedErr
	slog.New(h).Info("test",
		slog.Any("err", errors.New("boom")),
		slog.Any("nil_err", nilTypedErr),
		slog.Any("json_err", jsonMarshalerErr{}),
		slog.Any("text_err", textMarshalerErr{}),
		slog.Group("grp", slog.String("a", "1"), slog.Int("b", 2)),
		slog.Group("", slog.String("inlined", "yes")),
		slog.Group("empty"),
		slog.Group("empty_nested", slog.Attr{}),
		slog.Any("lv_str", valuerString("hi")),
		slog.Any("lv_grp", valuerGroup{}),
	)

	// Also verify zero time and zero PC handling via direct Handle call.
	rec := slog.NewRecord(time.Time{}, slog.LevelInfo, "manual", 0)
	if err := h.Handle(context.Background(), rec); err != nil {
		t.Fatalf("Handle(manual): %v", err)
	}

	// Verify json.Marshal errors are returned synchronously.
	badRec := slog.NewRecord(time.Now(), slog.LevelInfo, "bad", 0)
	badRec.AddAttrs(slog.Float64("nan", math.NaN()))
	if err := h.Handle(context.Background(), badRec); err == nil {
		t.Fatal("expected Handle to return json.Marshal error for NaN")
	}

	flushOrFail(t, h)

	pathMu.Lock()
	gotPath := seenPath
	pathMu.Unlock()
	if gotPath != "/insert/jsonline" {
		t.Errorf("URL path = %q, want /insert/jsonline", gotPath)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 2 {
		t.Fatalf("expected 2 records, got %d", len(received))
	}

	m := received[0]
	if m["err"] != "boom" {
		t.Errorf("err = %#v, want \"boom\"", m["err"])
	}
	if v, exists := m["nil_err"]; !exists || v != nil {
		t.Errorf("nil_err = %#v (exists=%v), want nil", v, exists)
	}
	if jm, ok := m["json_err"].(map[string]any); !ok || jm["custom"] != "json" {
		t.Errorf("json_err = %#v, want map[custom:json]", m["json_err"])
	}
	if m["text_err"] != "custom-text" {
		t.Errorf("text_err = %#v, want custom-text", m["text_err"])
	}
	grp, ok := m["grp"].(map[string]any)
	if !ok || grp["a"] != "1" || grp["b"] != float64(2) {
		t.Errorf("grp = %#v, want {a:1 b:2}", m["grp"])
	}
	if m["inlined"] != "yes" {
		t.Errorf("inlined = %#v, want yes", m["inlined"])
	}
	if _, exists := m["empty"]; exists {
		t.Errorf("empty group should be omitted, got %v", m["empty"])
	}
	if _, exists := m["empty_nested"]; exists {
		t.Errorf("empty_nested group should be omitted, got %v", m["empty_nested"])
	}
	if m["lv_str"] != "resolved:hi" {
		t.Errorf("lv_str = %#v, want resolved:hi", m["lv_str"])
	}
	if lvg, ok := m["lv_grp"].(map[string]any); !ok || lvg["k"] != "v" {
		t.Errorf("lv_grp = %#v, want {k:v}", m["lv_grp"])
	}

	m2 := received[1]
	if _, exists := m2["source"]; exists {
		t.Errorf("source should be omitted when PC == 0, got %v", m2["source"])
	}
	if ts, ok := m2["_time"].(float64); !ok || ts <= 0 {
		t.Errorf("_time = %#v, want positive unix nano timestamp", m2["_time"])
	}
}

func TestWithAttrs_deepCloneIsolation(t *testing.T) {
	url, bodies := capture(t)
	root := New(url, "svc", "1.0", "i1")
	closeOnCleanup(t, root)

	base := root.WithGroup("grp").WithAttrs([]slog.Attr{slog.String("shared", "1")})
	h1 := base.WithAttrs([]slog.Attr{slog.String("only1", "a")})
	h2 := base.WithAttrs([]slog.Attr{slog.String("only2", "b")})

	var wg sync.WaitGroup
	for range 10 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			slog.New(h1).Info("from-1")
		}()
		go func() {
			defer wg.Done()
			slog.New(h2).Info("from-2")
		}()
	}
	wg.Wait()
	flushOrFail(t, root)

	got := bodies()
	if len(got) != 20 {
		t.Fatalf("expected 20 records, got %d", len(got))
	}

	for _, m := range got {
		grp, ok := m["grp"].(map[string]any)
		if !ok {
			t.Fatalf("grp missing in %v", m)
		}
		if grp["shared"] != "1" {
			t.Errorf("grp.shared = %v, want 1", grp["shared"])
		}
		switch m["_msg"] {
		case "from-1":
			if grp["only1"] != "a" {
				t.Errorf("from-1: grp.only1 = %v, want a", grp["only1"])
			}
			if grp["only2"] != nil {
				t.Errorf("from-1: grp.only2 = %v, want nil", grp["only2"])
			}
		case "from-2":
			if grp["only2"] != "b" {
				t.Errorf("from-2: grp.only2 = %v, want b", grp["only2"])
			}
			if grp["only1"] != nil {
				t.Errorf("from-2: grp.only1 = %v, want nil", grp["only1"])
			}
		default:
			t.Errorf("unexpected _msg: %v", m["_msg"])
		}
	}
}

func TestFlush_and_WithOnError(t *testing.T) {
	t.Run("Flush flushes without closing", func(t *testing.T) {
		url, bodies := capture(t)
		h := New(url, "svc", "1.0", "i1")
		closeOnCleanup(t, h)

		logger := slog.New(h)
		logger.Info("first")
		flushOrFail(t, h)
		if len(bodies()) != 1 {
			t.Fatalf("expected 1 record after first flush, got %d", len(bodies()))
		}

		logger.Info("second")
		flushOrFail(t, h)
		if len(bodies()) != 2 {
			t.Fatalf("expected 2 records after second flush, got %d", len(bodies()))
		}

		cancelled, cancel := context.WithCancel(context.Background())
		cancel()
		if err := h.Flush(cancelled); !errors.Is(err, context.Canceled) {
			t.Errorf("Flush(cancelled) = %v, want context.Canceled", err)
		}
	})

	t.Run("WithOnError invoked on non-2xx HTTP status", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.WriteHeader(http.StatusInternalServerError)
		}))
		t.Cleanup(srv.Close)

		var (
			mu   sync.Mutex
			errs []error
		)
		h := New(srv.URL, "svc", "1.0", "i1", WithOnError(func(err error) {
			mu.Lock()
			errs = append(errs, err)
			mu.Unlock()
		}))
		closeOnCleanup(t, h)

		slog.New(h).Info("fail-http")
		flushOrFail(t, h)

		mu.Lock()
		defer mu.Unlock()
		if len(errs) == 0 {
			t.Fatal("expected WithOnError callback to be invoked on HTTP 500")
		}
	})
}

func TestUnixSocketAndOptionsDefaults(t *testing.T) {
	sockPath := filepath.Join(t.TempDir(), "vl.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	var (
		mu       sync.Mutex
		received []map[string]any
		gotHost  string
	)
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			b, err := io.ReadAll(r.Body)
			if err != nil {
				t.Errorf("read body: %v", err)
				return
			}
			var m map[string]any
			if err := json.Unmarshal(bytes.TrimSpace(b), &m); err != nil {
				t.Errorf("unmarshal: %v", err)
				return
			}
			mu.Lock()
			gotHost = r.Host
			received = append(received, m)
			mu.Unlock()
		}),
	}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })

	h := New("unix:"+sockPath, "svc", "1.0", "i1",
		WithQueueSize(0),
		WithBatchSize(-5),
	)
	closeOnCleanup(t, h)

	if cap(h.shipper.ch) != defaultQueueSize {
		t.Errorf("queue capacity = %d, want %d", cap(h.shipper.ch), defaultQueueSize)
	}
	if h.shipper.maxBatch != defaultBatchSize {
		t.Errorf("batch size = %d, want %d", h.shipper.maxBatch, defaultBatchSize)
	}

	slog.New(h).Info("via-unix")
	flushOrFail(t, h)

	mu.Lock()
	defer mu.Unlock()
	if gotHost != "localhost" {
		t.Errorf("Host = %q, want localhost", gotHost)
	}
	if len(received) != 1 || received[0]["_msg"] != "via-unix" {
		t.Errorf("unexpected unix records: %v", received)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestBatchingAndWithHTTPClient(t *testing.T) {
	t.Run("batches buffered records up to maxBatch with stream+json content type", func(t *testing.T) {
		firstStarted := make(chan struct{})
		releaseFirst := make(chan struct{})
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releaseFirst) }) }
		var (
			mu          sync.Mutex
			batchCounts []int
			reqCount    int
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if ct := r.Header.Get("Content-Type"); ct != "application/stream+json" {
				t.Errorf("Content-Type = %q, want application/stream+json", ct)
			}
			b, err := io.ReadAll(r.Body)
			if err != nil {
				t.Errorf("read body: %v", err)
				return
			}
			var lines int
			for _, line := range bytes.Split(b, []byte("\n")) {
				if len(bytes.TrimSpace(line)) > 0 {
					lines++
				}
			}
			mu.Lock()
			reqCount++
			isFirst := reqCount == 1
			batchCounts = append(batchCounts, lines)
			mu.Unlock()
			if isFirst {
				close(firstStarted)
				<-releaseFirst
			}
		}))
		t.Cleanup(srv.Close)

		h := New(srv.URL, "svc", "1.0", "i1", WithQueueSize(64), WithBatchSize(10))
		closeOnCleanup(t, h)
		t.Cleanup(release)
		logger := slog.New(h)

		logger.Info("first")
		select {
		case <-firstStarted:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for first batch")
		}

		// Enqueue 25 records while the worker is blocked on the first request.
		for i := range 25 {
			logger.Info("queued", "i", i)
		}
		release()
		flushOrFail(t, h)

		mu.Lock()
		defer mu.Unlock()
		total := 0
		for _, n := range batchCounts {
			if n > 10 {
				t.Errorf("batch size %d exceeded maxBatch 10", n)
			}
			total += n
		}
		if total != 26 {
			t.Fatalf("total delivered = %d, want 26", total)
		}
		if len(batchCounts) != 4 {
			t.Errorf("expected 4 HTTP batches (1 + 10 + 10 + 5), got %d: %v", len(batchCounts), batchCounts)
		}
	})

	t.Run("WithHTTPClient and transport error reporting", func(t *testing.T) {
		wantErr := errors.New("dial failed")
		var (
			mu       sync.Mutex
			called   int
			gotErrs  []error
			gotPaths []string
		)
		client := &http.Client{
			Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				_, _ = io.Copy(io.Discard, r.Body)
				_ = r.Body.Close()
				mu.Lock()
				called++
				gotPaths = append(gotPaths, r.URL.Path)
				mu.Unlock()
				return nil, wantErr
			}),
		}

		h := New("unix:/ignored.sock", "svc", "1.0", "i1",
			WithHTTPClient(client),
			WithOnError(func(err error) {
				mu.Lock()
				gotErrs = append(gotErrs, err)
				mu.Unlock()
			}),
		)
		closeOnCleanup(t, h)

		slog.New(h).Info("hello")
		flushOrFail(t, h)

		mu.Lock()
		defer mu.Unlock()
		if called != 1 {
			t.Fatalf("custom transport called %d times, want 1", called)
		}
		if len(gotPaths) != 1 || gotPaths[0] != "/insert/jsonline" {
			t.Errorf("paths = %v, want [/insert/jsonline]", gotPaths)
		}
		if len(gotErrs) != 1 || !errors.Is(gotErrs[0], wantErr) {
			t.Errorf("gotErrs = %v, want %v", gotErrs, wantErr)
		}
	})
}

func TestConcurrentLogFlushAndClose(t *testing.T) {
	url, _ := capture(t)
	h := New(url, "svc", "1.0", "i1", WithQueueSize(32), WithBatchSize(5))
	logger := slog.New(h)

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 25 {
				logger.Info("msg", "g", id, "i", i)
				if i%10 == 0 {
					_ = h.Flush(context.Background())
				}
			}
		}(g)
	}
	time.Sleep(2 * time.Millisecond)
	if err := h.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	wg.Wait()
}
