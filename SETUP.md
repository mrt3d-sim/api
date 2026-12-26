# Setup (MacBook, this repo only)

> Concept/demo — not an official MRT Jakarta product. All operational data is simulated.

No access to `platform`? The README's Run it steps are enough.

General machine setup (Homebrew, Docker, gh, etc.): `docs/SETUP-MACBOOK.md` in the private companion repo `platform` (members only).

## 1. Prerequisites

1. Clone this repo: `git clone https://github.com/mrt3d-sim/api` (recommended folder `~/code/mrt3d-sim/`; any folder works). Optional, members only: clone the private companion repo `platform` next to it (contracts, shared fixtures, compose stack, check-secrets), and `simulator` for the full stack. Every step below that uses `../platform` needs it.
2. Go 1.27.5 (`go.mod` says `go 1.27` with `toolchain go1.27.5`; the Dockerfile pins `golang:1.27.5`): `brew install go`.
3. golangci-lint v2: `brew install golangci-lint`.
4. oapi-codegen is pinned (`v2.8.2`) through the `tool` directive in `go.mod`; do not install it separately. Run it as `go tool oapi-codegen` (via `go generate ./...` or `bash scripts/gen-contracts.sh`).
5. Docker Desktop for PostgreSQL and RabbitMQ (`make up` in `../platform`).
6. Optional: the variables are read from the process environment only; nothing loads `.env` by itself. To use one: `cp .env.example .env`, fill local values (never commit `.env`), then `set -a; . ./.env; set +a` in the shell before `go run`. Live mode refuses to start without `POSTGRES_DSN` and `AMQP_URL`: every account of the local stack has a key, so there is no useful default (section 2). `AUTH_ISSUER` and `AUTH_JWKS_URL` have no default: without them the controls answer 503 `auth_unavailable` and everything else works.

## 2. Run

Full stack (postgres, rabbitmq, simulator, and this api built from its Dockerfile, on 127.0.0.1:8080):

```bash
cd ../platform && make up
make demo-reset DEMO_LOGIN=<username>   # POST /api/v1/control/reset as an account with sim.control
```

Api from source in live mode (stop the compose `api` container first, it holds port 8080: `docker compose stop api` in `../platform`):

```bash
set -a; . ../platform/.env; set +a      # the keys that make up wrote: API_DB_KEY, API_MQ_KEY
POSTGRES_DSN="postgres://mrt3d_api:$API_DB_KEY@localhost:5432/mrt3d?sslmode=disable" \
AMQP_URL="amqp://mrt3d_api:$API_MQ_KEY@localhost:5672/" \
AUTH_ISSUER=http://localhost:8083 AUTH_JWKS_URL=http://localhost:8083/.well-known/jwks.json \
go run ./cmd/api
```

`mrt3d_api` owns only the schema `api` in PostgreSQL, and in RabbitMQ it reaches only the exchanges and queues it needs.
Never write a key into a file of this repo.

`auth` may start later or be down: the keys are fetched again when a token needs them. Until then a control
with a token answers 503 `auth_unavailable`.

Replay mode, no simulator and no RabbitMQ (reference data and history in memory unless `POSTGRES_DSN` is set):

```bash
go run ./cmd/api --replay ../platform/contracts/fixtures/bhi-weekday-am-peak.ndjson
go run ./cmd/api --replay <fixture> --replay-speed 10   # 10x pace; 0 = no pacing
```

`curl 'localhost:8080/api/v1/state?history=true'` also shows the 110 minutes before. Replay stops at the end of the fixture and keeps serving the last state. Controls return 409 `replay_mode` (`make demo-reset` prints `HTTP 409 replay_mode` and exits non-zero).

Watch the stream:

```bash
go run ./cmd/wsprobe --url ws://localhost:8080/api/v1/stream --n 10
```

## 3. Test

```bash
gofmt -l .                              # must print nothing
go vet ./...
golangci-lint run
bash scripts/check-contracts-drift.sh   # regenerates types, fails on drift (needs `../platform`)
go test -race ./...                     # unit tests; infra tests skip
```

Integration tests need a PostgreSQL and a RabbitMQ of their own, never the local stack: they create schemas, roles, exchanges
and queues, which the accounts of the stack may not. They have no default address and skip without these variables:

| Variable | Effect |
|---|---|
| `API_TEST_POSTGRES_DSN` | PostgreSQL for db/migration/seed tests (each test uses its own schema; needs a superuser) |
| `API_TEST_AMQP_URL` | RabbitMQ for event-consumer, account-event and request-reply tests |
| `API_REQUIRE_INFRA=1` | fail instead of skip when the two above are unset |
| `API_REQUIRE_PLATFORM=1` | fail instead of skip when `../platform` (contracts, fixtures) is missing |
| `API_LOAD_SECONDS=60` | length of the API-03 fan-out run (`TestStreamFanOut10`) |
| `API_TEST_BROKER_RESTART=<container>` | enables `TestReconnectAfterBrokerRestart`, which restarts this container, the broker of `API_TEST_AMQP_URL` |

```bash
docker run -d --name mrt3d-api-testdb -p 127.0.0.1:55433:5432 \
  -e POSTGRES_USER=mrt3d -e POSTGRES_DB=mrt3d -e POSTGRES_HOST_AUTH_METHOD=trust postgres:18.1-alpine
docker run -d --name mrt3d-api-testmq -p 127.0.0.1:55673:5672 rabbitmq:4.2.1-management-alpine
export API_TEST_POSTGRES_DSN='postgres://mrt3d@127.0.0.1:55433/mrt3d?sslmode=disable' API_TEST_AMQP_URL='amqp://127.0.0.1:55673/'

API_REQUIRE_PLATFORM=1 API_REQUIRE_INFRA=1 go test -race -count=1 ./...
API_LOAD_SECONDS=60 go test -run TestStreamFanOut10 -count=1 ./internal/httpapi
API_TEST_BROKER_RESTART=mrt3d-api-testmq go test -run TestReconnectAfterBrokerRestart -count=1 ./internal/amqpio

docker rm -f mrt3d-api-testdb mrt3d-api-testmq
```

## 4. Before each commit

```bash
bash ../platform/scripts/check-secrets.sh .
```
