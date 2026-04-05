package victoriaslog

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)


// capture starts a test HTTP server and returns a handler that records all
// received JSON bodies, plus the URL to pass to New().
func capture(t *testing.T) (baseURL string, bodies func() []map[string]any) {
	t.Helper()
	var received []map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read body: %v", err)
			return
		}
		var m map[string]any
		if err := json.Unmarshal(b, &m); err != nil {
			t.Errorf("unmarshal body: %v", err)
			return
		}
		received = append(received, m)
	}))
	t.Cleanup(srv.Close)
	return srv.URL, func() []map[string]any { return received }
}


func TestHandle_basicFields(t *testing.T) {
	url, bodies := capture(t)
	h := New(url, "svc", "1.0", "i1")
	slog.New(h).Info("hello")
	time.Sleep(10 * time.Millisecond)

	got := bodies()
	if len(got) != 1 {
		t.Fatalf("expected 1 request, got %d", len(got))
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
	slog.New(h).Info("msg", "key", "val")
	time.Sleep(10 * time.Millisecond)

	m := bodies()[0]
	if m["key"] != "val" {
		t.Errorf("key = %v, want val", m["key"])
	}
}

func TestWithAttrs_attrsAppearsInEveryRecord(t *testing.T) {
	url, bodies := capture(t)
	h := New(url, "svc", "1.0", "i1").WithAttrs([]slog.Attr{slog.String("env", "prod")})
	slog.New(h).Info("first")
	slog.New(h).Info("second")
	time.Sleep(10 * time.Millisecond)

	got := bodies()
	if len(got) != 2 {
		t.Fatalf("expected 2 requests, got %d", len(got))
	}
	for _, m := range got {
		if m["env"] != "prod" {
			t.Errorf("env = %v, want prod", m["env"])
		}
	}
}

func TestWithGroup_attrsNestedUnderGroup(t *testing.T) {
	url, bodies := capture(t)
	h := New(url, "svc", "1.0", "i1").WithGroup("req")
	slog.New(h).Info("msg", "method", "GET")
	time.Sleep(10 * time.Millisecond)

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
	url, bodies := capture(t)
	h := New(url, "svc", "1.0", "i1")
	h2 := h.WithGroup("")
	if h != h2 {
		t.Error("WithGroup(\"\") should return the same handler")
	}
	_ = bodies
}

// TestWithGroup_siblingIsolation catches the slice-aliasing bug:
// two sibling WithGroup calls must not share backing array.
func TestWithGroup_siblingIsolation(t *testing.T) {
	url, bodies := capture(t)
	base := New(url, "svc", "1.0", "i1").WithGroup("outer")
	h1 := base.WithGroup("alpha")
	h2 := base.WithGroup("beta")

	slog.New(h1).Info("from-alpha")
	slog.New(h2).Info("from-beta")
	time.Sleep(10 * time.Millisecond)

	got := bodies()
	if len(got) != 2 {
		t.Fatalf("expected 2 requests, got %d", len(got))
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
	h := New(url, "svc", "1.0", "i1").
		WithGroup("grp").
		WithAttrs([]slog.Attr{slog.String("preset", "yes")})

	slog.New(h).Info("msg", "runtime", "val")
	time.Sleep(10 * time.Millisecond)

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
	h := New(url, "svc", "1.0", "i1").WithGroup("a").WithGroup("b")
	slog.New(h).Info("msg", "k", "v")
	time.Sleep(10 * time.Millisecond)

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
