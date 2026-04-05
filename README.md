# victoria-slog

A minimal `log/slog` handler that ships logs to [VictoriaLogs](https://docs.victoriametrics.com/victorialogs/).

Useful when you need structured log shipping without pulling in the full OpenTelemetry stack.

## Installation

```
go get stingr.net/go/victoria-slog
```

## Usage

```go
import victoriaslog "stingr.net/go/victoria-slog"

handler := victoriaslog.New(
    "http://victoria:9428",  // VictoriaLogs base URL
    "my-service",            // service.name
    "1.0.0",                 // service.version
    "host-1",                // service.instance
)

logger := slog.New(handler)
logger.Info("hello world", "key", "value")
```

Logs are sent to the `/insert/jsonline` endpoint in JSON format. `service.name`, `service.version`, and `service.instance` are added as stream fields.

## License

MIT
