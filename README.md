# victoria-slog

A minimal `log/slog` handler that ships logs asynchronously in batches to [VictoriaLogs](https://docs.victoriametrics.com/victorialogs/).

Useful when you need structured log shipping without pulling in the full OpenTelemetry stack.

## Installation

```
go get stingr.net/go/victoria-slog
```

## Usage

```go
import (
    "context"
    "log/slog"
    "time"

    victoriaslog "stingr.net/go/victoria-slog"
)

handler := victoriaslog.New(
    "http://victoria:9428",  // VictoriaLogs base URL (or "unix:/path/to/socket")
    "my-service",            // service.name
    "1.0.0",                 // service.version
    "host-1",                // service.instance
    victoriaslog.WithLevel(slog.LevelInfo),
)
defer func() {
    ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()
    _ = handler.Close(ctx)
}()

logger := slog.New(handler)
logger.Info("hello world", "key", "value")
```

Logs are buffered in memory and shipped asynchronously as newline-delimited JSON (`application/stream+json`) to `/insert/jsonline`. `service.name`, `service.version`, and `service.instance` are added as stream fields.

### Options

- `WithLevel(level slog.Leveler)`: sets the minimum enabled log level (supports dynamic `*slog.LevelVar`). When omitted or `nil`, `Enabled` returns `true` for all levels.
- `WithHTTPClient(client *http.Client)`: overrides the default `*http.Client` (5s timeout).
- `WithQueueSize(n int)`: sets the in-memory queue capacity (default `1024`; values `<= 0` are ignored). When full, new records are dropped without blocking.
- `WithBatchSize(n int)`: sets the maximum records per HTTP POST batch (default `100`; values `<= 0` are ignored).
- `WithOnError(fn func(error))`: optional callback invoked on transport or non-2xx HTTP responses (`nil` by default so errors never recurse into `slog`).

### Unix Domain Sockets

Pass a `unix:` prefix for `baseURL` (for example `"unix:/var/run/victorialogs.sock"`). When no custom client is provided via `WithHTTPClient`, the handler automatically builds an HTTP client dialing that Unix socket and posts to `http://localhost/insert/jsonline`.

### Lifecycle & Metrics

- `Flush(ctx context.Context) error`: blocks until all currently buffered records have been shipped, the handler closes, or `ctx` expires.
- `Close(ctx context.Context) error`: idempotently stops accepting new records and flushes buffered records. If `ctx` expires before flushing finishes, in-flight HTTP requests are cancelled and `Close` waits for the background worker to exit before returning `ctx.Err()`.
- `Dropped() uint64`: returns the total number of log records dropped due to a full queue.

## License

MIT
