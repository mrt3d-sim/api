# api

> Concept/demo — not an official MRT Jakarta product; data simulated.

## Purpose

REST + WebSocket backend of the MRT Jakarta 3D station simulation. Consumes simulator events from RabbitMQ, caches the latest snapshot and applies deltas in memory, streams state to clients over WebSocket, serves reference data and alert history from PostgreSQL, and forwards demo controls to the simulator as request-reply commands (return 2xx only after `ack`, 4xx on `reject`, 504 after 2 s). It never owns live state (ADR 0005). Phase 1 scope: Bundaran HI Bank Jakarta.

## Stack

- Go + Gin (the one main framework). Go is allowed only here and in `simulator`.
- PostgreSQL (reference data, alert/incident history; never live state), SQL migrations.
- RabbitMQ client for events and request-reply commands.
- oapi-codegen for server types generated from the OpenAPI contract (committed).

## Commands

Status: Phase 1, M1.3 (API-01…API-13 done; acceptance in `docs/acceptance/2026-11-20-m1.3.md`).

- `go run ./cmd/api` — run the API in live mode (RabbitMQ + PostgreSQL)
- `go run ./cmd/api --replay ../platform/contracts/fixtures/bhi-weekday-am-peak.ndjson [--replay-speed N]` — replay mode, no simulator or RabbitMQ; stops at EOF
- `go run ./cmd/wsprobe --url ws://localhost:8080/api/v1/stream --n 10` — pinned WebSocket client
- `go test -race ./...` — tests; integration env vars (`API_TEST_POSTGRES_DSN`, `API_TEST_AMQP_URL`, `API_REQUIRE_INFRA`, `API_REQUIRE_PLATFORM`, `API_LOAD_SECONDS`, `API_TEST_BROKER_RESTART`) in SETUP.md
- `golangci-lint run` — lint
- `go generate ./...` — regenerate types from `../platform/contracts` (`go tool oapi-codegen`, pinned v2.8.2)
- `bash scripts/check-contracts-drift.sh` — regenerate and fail on drift
- `bash ../platform/scripts/check-secrets.sh .` — run before every commit

Full stack: `make up` from `../platform`.

## Contracts

- OpenAPI 3.1 and AsyncAPI live only in `../platform/contracts`, in the private companion repo `platform` (members only; ADR 0010). Never edit contracts here; change them in `platform`.
- Generate server types with oapi-codegen, commit them; CI fails on drift (NFR-15, API-12).
- Events in: simulator delta each tick + snapshot every 5 s wall-clock (`seq` increasing). Commands out: request-reply with `reply_to` + `correlation_id`.
- Standalone / mock mode: replay mode streams the shared NDJSON fixture (`../platform/contracts/fixtures/`, PLAT-06) as live state; control endpoints return 409 with a reason key (API-11, NFR-17).
- Endpoints (illustrative; contract is authoritative): `/api/v1/state`, `/api/v1/stations`, `/api/v1/stations/{id}/facilities`, `/api/v1/stations/{id}/timetable?day_type=`, `/api/v1/alerts?limit=`, control endpoints, WebSocket stream, `/healthz`, `/readyz`.

Platform docs (private companion repo `platform`, members only): [PRD](../platform/docs/PRD.md), [ARCHITECTURE](../platform/docs/ARCHITECTURE.md), [ADR 0002](../platform/docs/decisions/0002-server-side-simulation.md), [ADR 0004](../platform/docs/decisions/0004-rabbitmq-command-event-path.md), [ADR 0005](../platform/docs/decisions/0005-snapshot-ownership.md), [ADR 0006](../platform/docs/decisions/0006-sibling-clone-orchestration.md), [ADR 0010](../platform/docs/decisions/0010-contracts-in-platform.md).

## Rules

- No credentials in any file, prompt, commit or log. `.env` is untracked; `.env.example` has names only.
- No internal MRT hosts or databases. Reference data only from public `https://www.jakartamrt.co.id` and the public business site `https://bisnis.jakartamrt.co.id`, each seed record with a source URL or `assumption`.
- Any UI/doc surface shows: "Concept/demo — not an official MRT Jakarta product; data simulated."
- One framework (Gin). Go never goes into any frontend repo.
- Contract-first; no hand-edited generated code.
- Conventional Commits (`feat(scope):`, `fix:`, `chore:`, `docs:`), one logical change per commit, no `Co-Authored-By`.
- Run `bash ../platform/scripts/check-secrets.sh .` before every commit; push `main` after each commit.
- Public repo; no deploy, no hosting.

## Requirements

Owned (PRD `API-*`):

- API-01 consume RabbitMQ events; keep latest snapshot + deltas in memory
- API-02 WebSocket: snapshot first, then ordered deltas
- API-03 fan-out to 10+ clients, identical order
- API-04 `GET /api/v1/state`
- API-05 REST reference data: stations, facilities, timetable
- API-06 PostgreSQL migrations + cited seed; no empty source field
- API-07 control endpoints via RabbitMQ request-reply; ack 2xx, reject 4xx, 2 s timeout 504
- API-08 input validated against OpenAPI; 400 with machine-readable body
- API-09 alerts/incidents persisted; `GET /api/v1/alerts?limit=`
- API-10 `/healthz` and `/readyz`
- API-11 replay mode without simulator/RabbitMQ; controls 409
- API-12 oapi-codegen types committed; CI fails on drift
- API-13 CORS only for local web, dashboard, viewer, api-docs origins
- API-14 station-scoped state/subscriptions (Phase 2)
- API-15 line-level state and stream (Phase 3)

Applicable NFRs: NFR-04 (mid-run join snapshot within 1 s), NFR-05 (snapshot cadence), NFR-07 (incident propagation <= 2 s), NFR-08 (control reply <= 1 s p95), NFR-12 (data provenance), NFR-13 (no credentials), NFR-14 (public, no hosting), NFR-15 (contract-first), NFR-17 (each repo runs standalone: replay mode), NFR-16 (one framework; Go only in simulator and api), NFR-18 (CI: lint, tests, check-secrets).
