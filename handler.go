// Package victoriaslog implements a trivially simple slog Handler to upload
// logs to VictoriaMetrics. It is useful when you just need to upload logs
// without pulling the entire opentelemetry package into your system.
package victoriaslog

import (
	"bytes"
	"context"
	"encoding"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultQueueSize = 1024
	defaultBatchSize = 100
	defaultTimeout   = 5 * time.Second
	insertPath       = "/insert/jsonline?_stream_fields=service.name,service.version,service.instance"
)

type options struct {
	level      slog.Leveler
	httpClient *http.Client
	queueSize  int
	batchSize  int
	onError    func(error)
}

// Option configures a Handler created by New.
type Option func(*options)

// WithLevel sets the minimum log level enabled by the handler.
// If level is nil, Enabled returns true for all levels.
func WithLevel(level slog.Leveler) Option {
	return func(o *options) {
		o.level = level
	}
}

// WithHTTPClient sets a custom HTTP client used to ship log batches.
func WithHTTPClient(client *http.Client) Option {
	return func(o *options) {
		o.httpClient = client
	}
}

// WithQueueSize sets the maximum number of log records buffered in memory.
// Values <= 0 are ignored.
func WithQueueSize(n int) Option {
	return func(o *options) {
		if n > 0 {
			o.queueSize = n
		}
	}
}

// WithBatchSize sets the maximum number of log records sent per HTTP POST.
// Values <= 0 are ignored.
func WithBatchSize(n int) Option {
	return func(o *options) {
		if n > 0 {
			o.batchSize = n
		}
	}
}

// WithOnError sets an optional callback invoked on transport or non-2xx HTTP errors.
// It is nil by default so shipping errors never recurse back into slog.
func WithOnError(fn func(error)) Option {
	return func(o *options) {
		o.onError = fn
	}
}

type shipper struct {
	endpoint string
	client   *http.Client
	maxBatch int
	onError  func(error)

	mu        sync.RWMutex
	closed    bool
	ch        chan []byte
	flushCh   chan chan struct{}
	dropped   atomic.Uint64
	done      chan struct{}
	closeOnce sync.Once

	reqCtx    context.Context
	reqCancel context.CancelFunc
}

func newShipper(endpoint string, client *http.Client, queueSize, batchSize int, onError func(error)) *shipper {
	reqCtx, reqCancel := context.WithCancel(context.Background())
	s := &shipper{
		endpoint:  endpoint,
		client:    client,
		maxBatch:  batchSize,
		onError:   onError,
		ch:        make(chan []byte, queueSize),
		flushCh:   make(chan chan struct{}),
		done:      make(chan struct{}),
		reqCtx:    reqCtx,
		reqCancel: reqCancel,
	}
	go s.run()
	return s
}

func (s *shipper) enqueue(b []byte) {
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return
	}
	select {
	case s.ch <- b:
	default:
		s.dropped.Add(1)
	}
	s.mu.RUnlock()
}

func (s *shipper) run() {
	defer close(s.done)
	defer s.reqCancel()

	for {
		select {
		case first, ok := <-s.ch:
			if !ok {
				return
			}
			batch, closed := s.collectBatch(first)
			s.sendBatch(batch)
			if closed {
				return
			}
		case ack := <-s.flushCh:
			closed := s.drainAll()
			close(ack)
			if closed {
				return
			}
		}
	}
}

// collectBatch builds a batch up to s.maxBatch from items currently buffered in s.ch.
// If first is non-nil, it becomes the first element of the batch.
func (s *shipper) collectBatch(first []byte) (batch [][]byte, closed bool) {
	if first != nil {
		batch = [][]byte{first}
	}
	for len(batch) < s.maxBatch {
		select {
		case item, ok := <-s.ch:
			if !ok {
				return batch, true
			}
			batch = append(batch, item)
		default:
			return batch, false
		}
	}
	return batch, false
}

// drainAll sends all items currently buffered in s.ch in batches up to s.maxBatch.
// It reports whether s.ch was observed closed while draining.
func (s *shipper) drainAll() bool {
	for {
		batch, closed := s.collectBatch(nil)
		if len(batch) > 0 {
			s.sendBatch(batch)
		}
		if closed {
			return true
		}
		if len(batch) < s.maxBatch {
			return false
		}
	}
}

func (s *shipper) sendBatch(batch [][]byte) {
	if len(batch) == 0 || s.reqCtx.Err() != nil {
		return
	}
	payload := bytes.Join(batch, []byte("\n"))
	req, err := http.NewRequestWithContext(s.reqCtx, http.MethodPost, s.endpoint, bytes.NewReader(payload))
	if err != nil {
		s.reportError(err)
		return
	}
	req.Header.Set("Content-Type", "application/stream+json")

	resp, err := s.client.Do(req)
	if err != nil {
		s.reportError(err)
		return
	}
	_, drainErr := io.Copy(io.Discard, resp.Body)
	closeErr := resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		s.reportError(fmt.Errorf("victoriaslog: unexpected HTTP status %d", resp.StatusCode))
		return
	}
	if drainErr != nil {
		s.reportError(drainErr)
		return
	}
	if closeErr != nil {
		s.reportError(closeErr)
	}
}

func (s *shipper) reportError(err error) {
	if s.onError != nil && err != nil {
		s.onError(err)
	}
}

// Handler is an asynchronous batched slog.Handler that ships JSON-line records
// to VictoriaLogs. Clones created by WithAttrs and WithGroup share the same
// background shipper.
type Handler struct {
	shipper      *shipper
	level        slog.Leveler
	preset       map[string]any
	currentGroup []string
}

// New takes the base URL of the VictoriaLogs service, the service name, version, and instance
// and returns a new Handler that sends logs to VictoriaLogs.
// The log records are sent in JSON format to the /insert/jsonline endpoint.
// The service name, version, and instance are added as stream fields.
func New(baseURL, serviceName, serviceVersion, serviceInstance string, opts ...Option) *Handler {
	o := options{
		queueSize: defaultQueueSize,
		batchSize: defaultBatchSize,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}

	var endpoint string
	if strings.HasPrefix(baseURL, "unix:") {
		endpoint = "http://localhost" + insertPath
		if o.httpClient == nil {
			sockPath := strings.TrimPrefix(baseURL, "unix:")
			var tr *http.Transport
			if dt, ok := http.DefaultTransport.(*http.Transport); ok {
				tr = dt.Clone()
			} else {
				tr = &http.Transport{}
			}
			// Disable proxy resolution so localhost traffic always dials the Unix socket.
			tr.Proxy = nil
			dialer := &net.Dialer{Timeout: defaultTimeout}
			tr.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
				return dialer.DialContext(ctx, "unix", sockPath)
			}
			o.httpClient = &http.Client{
				Timeout:   defaultTimeout,
				Transport: tr,
			}
		}
	} else {
		endpoint = strings.TrimRight(baseURL, "/") + insertPath
		if o.httpClient == nil {
			o.httpClient = &http.Client{Timeout: defaultTimeout}
		}
	}

	return &Handler{
		shipper: newShipper(endpoint, o.httpClient, o.queueSize, o.batchSize, o.onError),
		level:   o.level,
		preset: map[string]any{
			"service.name":     serviceName,
			"service.version":  serviceVersion,
			"service.instance": serviceInstance,
		},
	}
}

// Enabled reports whether the handler processes records at the given level.
func (h *Handler) Enabled(_ context.Context, level slog.Level) bool {
	if h.level == nil {
		return true
	}
	return level >= h.level.Level()
}

// Flush blocks until all buffered log records have been shipped, the handler
// has closed, or ctx expires.
func (h *Handler) Flush(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ack := make(chan struct{})
	select {
	case h.shipper.flushCh <- ack:
	case <-h.shipper.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-ack:
		return nil
	case <-h.shipper.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close stops accepting new records and waits for buffered records to flush.
// If ctx expires before flushing completes, in-flight HTTP requests are cancelled
// and Close waits for the worker goroutine to exit before returning ctx.Err().
func (h *Handler) Close(ctx context.Context) error {
	h.shipper.closeOnce.Do(func() {
		h.shipper.mu.Lock()
		h.shipper.closed = true
		close(h.shipper.ch)
		h.shipper.mu.Unlock()
	})

	select {
	case <-h.shipper.done:
		return nil
	case <-ctx.Done():
		h.shipper.reqCancel()
		<-h.shipper.done
		return ctx.Err()
	}
}

// Dropped returns the number of log records dropped because the queue was full.
func (h *Handler) Dropped() uint64 {
	return h.shipper.dropped.Load()
}

func cloneMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		if sub, ok := v.(map[string]any); ok {
			out[k] = cloneMap(sub)
		} else {
			out[k] = v
		}
	}
	return out
}

func isNilValue(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Slice, reflect.Map, reflect.Func, reflect.Chan:
		return rv.IsNil()
	default:
		return false
	}
}

func appendAttr(dst map[string]any, a slog.Attr) {
	a.Value = a.Value.Resolve()
	if a.Equal(slog.Attr{}) {
		return
	}

	switch a.Value.Kind() {
	case slog.KindGroup:
		attrs := a.Value.Group()
		if len(attrs) == 0 {
			return
		}
		if a.Key == "" {
			for _, ga := range attrs {
				appendAttr(dst, ga)
			}
			return
		}
		sub, ok := dst[a.Key].(map[string]any)
		if !ok {
			sub = make(map[string]any, len(attrs))
		}
		for _, ga := range attrs {
			appendAttr(sub, ga)
		}
		if !ok && len(sub) == 0 {
			return
		}
		dst[a.Key] = sub
	case slog.KindAny:
		v := a.Value.Any()
		if err, ok := v.(error); ok {
			if isNilValue(v) {
				dst[a.Key] = nil
				return
			}
			_, isJSON := v.(json.Marshaler)
			_, isText := v.(encoding.TextMarshaler)
			if !isJSON && !isText {
				dst[a.Key] = err.Error()
				return
			}
		}
		dst[a.Key] = v
	default:
		dst[a.Key] = a.Value.Any()
	}
}

func findCurrentGroup(m map[string]any, currentGroup []string) map[string]any {
	for _, key := range currentGroup {
		v, ok := m[key].(map[string]any)
		if !ok {
			v = make(map[string]any)
			m[key] = v
		}
		m = v
	}
	return m
}

// Handle formats and enqueues record for asynchronous shipping.
func (h *Handler) Handle(_ context.Context, record slog.Record) error {
	m := cloneMap(h.preset)

	t := record.Time
	if t.IsZero() {
		t = time.Now()
	}

	m["level"] = record.Level.String()
	m["_msg"] = record.Message
	m["_time"] = t.UnixNano()

	if record.PC != 0 {
		fs := runtime.CallersFrames([]uintptr{record.PC})
		f, _ := fs.Next()
		m["source"] = &slog.Source{
			Function: f.Function,
			File:     f.File,
			Line:     f.Line,
		}
	}

	g := findCurrentGroup(m, h.currentGroup)

	record.Attrs(func(a slog.Attr) bool {
		appendAttr(g, a)
		return true
	})

	b, err := json.Marshal(m)
	if err != nil {
		return err
	}

	h.shipper.enqueue(b)
	return nil
}

// WithAttrs returns a new Handler whose attributes include attrs.
func (h *Handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(attrs) == 0 {
		return h
	}
	m := cloneMap(h.preset)
	g := findCurrentGroup(m, h.currentGroup)
	for _, a := range attrs {
		appendAttr(g, a)
	}

	return &Handler{
		shipper:      h.shipper,
		level:        h.level,
		preset:       m,
		currentGroup: h.currentGroup,
	}
}

// WithGroup returns a new Handler with name appended to the active group path.
func (h *Handler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	return &Handler{
		shipper:      h.shipper,
		level:        h.level,
		preset:       h.preset,
		currentGroup: append(h.currentGroup[:len(h.currentGroup):len(h.currentGroup)], name),
	}
}
