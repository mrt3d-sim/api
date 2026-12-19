# Go + Gin rules

- Gin is the only web framework. Handlers stay thin; logic lives in plain packages under `internal/`.
- Handlers and request/response types come from the oapi-codegen output of `../platform/contracts`; never hand-edit generated files.
- Live state is in memory only (snapshot + deltas, ADR 0005). PostgreSQL holds reference data and alert history.
- Clients discard deltas with `seq` <= snapshot `seq`; keep per-client WebSocket ordering identical (API-03).
- Control path: RabbitMQ request-reply with `reply_to` + `correlation_id`; 2xx on `ack`, 4xx with reason key on `reject`, 504 after 2 s.
- The contract names the permission an operation needs (`security`); the code never lists protected paths.
- Errors return a machine-readable body with a reason key (message keys, not UI prose; ADR 0009).
- Config from environment (names in `.env.example`); no hard-coded hosts or credentials.
- TypeScript/Node never appears in this repo.
- Format with gofmt; lint with golangci-lint; table-driven tests.
