// Package victoriaslog implements a trivially simple slog Handler to upload
// logs to VictoriaMetrics. It is useful when you just need to upload logs
// without pulling the entire opentelemetry package into your system.
package victoriaslog

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"runtime"
)

type Handler struct {
	baseURL      string
	preset       map[string]any
	currentGroup []string
}

// New takes the base URL of the VictoriaLogs service, the service name, version, and instance
// and returns a new Handler that sends logs to VictoriaLogs.
// The log records are sent in JSON format to the /insert/jsonline endpoint.
// The service name, version, and instance are added as stream fields.
func New(baseURL, serviceName, serviceVersion, serviceInstance string) *Handler {
	return &Handler{
		baseURL: baseURL + "/insert/jsonline?_stream_fields=service.name,service.version,service.instance",
		preset: map[string]any{
			"service.name":     serviceName,
			"service.version":  serviceVersion,
			"service.instance": serviceInstance,
		},
	}
}

func (h *Handler) Enabled(ctx context.Context, level slog.Level) bool {
	// Implement the logic to check if the given log level is enabled
	return true
}

func findCurrentGroup(m map[string]any, currentGroup []string) map[string]any {
	for _, key := range currentGroup {
		if m[key] == nil {
			x := make(map[string]any)
			m[key] = x
			m = x
		} else {
			v, ok := m[key].(map[string]any)
			if !ok {
				x := make(map[string]any)
				m[key] = x
				m = x
			} else {
				m = v
			}
		}
	}
	return m
}

func (h *Handler) Handle(ctx context.Context, record slog.Record) error {
	m := maps.Clone(h.preset)

	m["level"] = record.Level.String()
	m["_msg"] = record.Message
	m["_time"] = record.Time.UnixNano()

	fs := runtime.CallersFrames([]uintptr{record.PC})
	f, _ := fs.Next()
	m["source"] = &slog.Source{
		Function: f.Function,
		File:     f.File,
		Line:     f.Line,
	}

	g := findCurrentGroup(m, h.currentGroup)

	record.Attrs(func(a slog.Attr) bool {
		g[a.Key] = a.Value.Any()
		return true
	})

	b, err := json.Marshal(m)
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.baseURL, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/stream+json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, err = io.ReadAll(resp.Body)
	return err
}

func (h *Handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	m := maps.Clone(h.preset)
	g := findCurrentGroup(m, h.currentGroup)
	for _, a := range attrs {
		g[a.Key] = a.Value.Any()
	}

	return &Handler{
		baseURL:      h.baseURL,
		preset:       m,
		currentGroup: h.currentGroup,
	}
}

func (h *Handler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	return &Handler{
		baseURL:      h.baseURL,
		preset:       h.preset,
		currentGroup: append(h.currentGroup[:len(h.currentGroup):len(h.currentGroup)], name),
	}
}
