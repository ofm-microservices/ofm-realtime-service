# OFM Realtime Service

Consumes user-facing Kafka events and delivers WebSocket notifications; owns connection lifecycle, not business state.

## Ownership and flow

Kafka → Redis session coordination → WebSocket; JWT authorization.

## Technologies and libraries

Go, Fiber/WebSocket, kafka-go, Redis, JWT, shared zap and Prometheus helpers.

| Library | Role |
|---|---|
| `go.uber.org/zap` / `ofm-common/pkg/logging` | Structured JSON application logs. |
| `gofiber/fiber` | HTTP routing and middleware at this service’s HTTP boundary. |
| `segmentio/kafka-go` | Kafka consumer/producer integration for event, CDC, or recovery flows. |
| `go-redis/v9` | Redis client for derived read models, coordination, or session state. |
| Shared Prometheus helpers | Metric instrumentation library is present, but `/metrics` is currently a stub and does not expose the registry. |
| OpenTelemetry | Tracing is a repository target but exporter/instrumentation is not wired in this executable. |

## Environment variables

| Variable | Required / default | Purpose |
|---|---|---|
| `APP_ENV` | Optional; default is configured in code | Selects the runtime environment. |
| `APP_NAME` | Optional; default is configured in code | Sets the service name used in startup and telemetry. |
| `APP_OBSERVABILITY_MODE` | Optional; default is configured in code | Selects production or development transport log detail. |
| `HTTP_PORT` | Optional; default is configured in code | HTTP listener configuration. |
| `JWT_ACCESS_SECRET` | Optional; default is configured in code | Secret or credential. Supply through a local secret or deployment secret; do not commit real values. |
| `JWT_PUBLIC_KEY` | Optional; default is configured in code | Secret or credential. Supply through a local secret or deployment secret; do not commit real values. |
| `KAFKA_CHAT_EVENTS_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_REALTIME_GROUP_ID` | Optional; default is configured in code | Kafka consumer group or durable identity. |
| `REDIS_DB` | Optional; default is configured in code | Redis connection, pool or derived read-model configuration. |
| `REDIS_HOST` | Optional; default is configured in code | Redis connection, pool or derived read-model configuration. |
| `REDIS_PASSWORD` | Optional; unset unless needed | Secret or credential. Supply through a local secret or deployment secret; do not commit real values. |
| `REDIS_POOL_SIZE` | Optional; default is configured in code | Redis connection, pool or derived read-model configuration. |
| `REDIS_PORT` | Optional; default is configured in code | Redis connection, pool or derived read-model configuration. |
| `WS_PING_INTERVAL_SECONDS` | Optional; default is configured in code | WebSocket route or connection timing. |
| `WS_READ_TIMEOUT_SECONDS` | Optional; default is configured in code | WebSocket route or connection timing. |
| `WS_WRITE_TIMEOUT_SECONDS` | Optional; default is configured in code | WebSocket route or connection timing. |

The table follows the runtime configuration in `config/` (or `internal/config/`). See [`.env.example`](.env.example) for a local template. Never commit real credentials.

## Observability

Shared zap logging and Prometheus helpers are present. **Current gap:** `/metrics` only returns HTTP 200 without exposition, and this executable does not wire an OpenTelemetry exporter. See the target contract in observability configuration in [ofm-infra](https://github.com/ofm-microservices/ofm-infra).

## Tests

`go test ./...` runs focused standard-library unit tests. No Ginkgo, GoMock, or Testcontainers dependency is declared.

## Local development

```sh
cp .env.example .env
go test ./...
go run ./cmd/realtime-service
```

To start the complete local stack, open [ofm-infra](https://github.com/ofm-microservices/ofm-infra) and run `just up`. The service Dockerfile and Helm values are deployment sources.

## Related references

- Shared contracts: [ofm-common](https://github.com/ofm-microservices/ofm-common)
- Local infrastructure: [ofm-infra](https://github.com/ofm-microservices/ofm-infra)
