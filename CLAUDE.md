# api

> Concept/demo — not an official MRT Jakarta product. All operational data is simulated.

## Purpose

REST + WebSocket backend of a 3D simulation of an MRT Jakarta station. Consumes simulator events from RabbitMQ, caches the latest snapshot and applies deltas in memory, streams state to clients over WebSocket, serves reference data and alert history from PostgreSQL, and forwards demo controls of a signed-in person with `sim.control` to the simulator as request-reply commands (return 2xx only after `ack`, 4xx on `reject`, 504 after 2 s). It never owns live state (ADR 0005). Phase 1 scope: Bundaran HI.

## Stack

- Go + Gin (the one main framework). Go in `simulator` and `api`; Rust in `cms` and `auth`.
- PostgreSQL (reference data, alert/incident history; never live state), SQL migrations.
- RabbitMQ client for events and request-reply commands.
- oapi-codegen for server types generated from the OpenAPI contract (committed).
- golang-jwt and keyfunc to check access tokens of `auth` with its published keys (ADR 0014).

## Commands

Status: Phase 1, M1.3 (API-01…API-13 done; acceptance in `docs/acceptance/2026-11-20-m1.3.md`).

- `go run ./cmd/api` — run the API in live mode (RabbitMQ + PostgreSQL); `POSTGRES_DSN` and `AMQP_URL` have no default, the local keys are in `../platform/.env` (SETUP.md)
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
- Access (API-16): the `security` block of an operation names its permission; `internal/httpapi/auth.go` reads it from there. Token from the cookie `mrt3d_access` (then `Origin` must be in `CONTROL_ALLOWED_ORIGINS`, which is shorter than `CORS_ALLOWED_ORIGINS`) or as a bearer token, which wins. Everything without that block is public, the WebSocket too. `AUTH_ISSUER` or `AUTH_JWKS_URL` empty, or keys never fetched: 503 `auth_unavailable`; no switch opens the controls.
- Account events (`user.*` on the exchange `mrt3d.auth`) refuse older tokens for 15 minutes (401 `token_stale`); best effort, on their own channel, never in replay mode.
- Endpoints (illustrative; contract is authoritative): `/api/v1/state`, `/api/v1/stations`, `/api/v1/stations/{id}/facilities`, `/api/v1/stations/{id}/timetable?day_type=`, `/api/v1/alerts?limit=`, control endpoints, WebSocket stream, `/healthz`, `/readyz`.

Platform docs (private companion repo `platform`, members only): `docs/PRD.md`, `docs/ARCHITECTURE.md`, ADRs 0002, 0004, 0005, 0006, 0010, 0014 (`docs/decisions`).

## Rules

- No credentials in any file, prompt, commit or log. `.env` is untracked; `.env.example` has names only.
- No internal MRT hosts or databases. Reference data only from public `https://www.jakartamrt.co.id` and the public business site `https://bisnis.jakartamrt.co.id`, each seed record with a source URL or `assumption`.
- This repo has no UI; README and other docs carry: "Concept/demo — not an official MRT Jakarta product. All operational data is simulated."
- One framework (Gin). Go never goes into any frontend repo.
- Contract-first; no hand-edited generated code.
- Conventional Commits (`feat(scope):`, `fix:`, `chore:`, `docs:`), one logical change per commit, no `Co-Authored-By`.
- Changes reach `main` by a pull request (owner, 2026-12-24), which replaces "push to `main`" in older rules: one branch per topic; `gh pr create --assignee @me` with what, why, evidence and before/after; an independent reviewer agent comments and its findings are mended; with green CI a merge commit, then the branch is deleted. Small useful PRs, never a force-push; on conflicts merge `main` into the branch.
- Run `bash ../platform/scripts/check-secrets.sh .` before every commit.
- Actions in CI are pinned by commit SHA with a version comment.
- Public repo. CI publishes the image of green `main` to GHCR; the hosted stack is in `platform/deploy` (ADR 0015).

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
- API-16 control endpoints need an access token with `sim.control`; everything else public
- API-17 at most 20 controls of one account at once, then 5 a second; beyond that 429 `rate_limited`
- API-18 `GET /api/v1/state?history=true` answers with the last 110 minutes; the stream never carries them

Applicable NFRs: NFR-04 (mid-run join snapshot within 1 s), NFR-05 (snapshot cadence), NFR-07 (incident propagation <= 2 s), NFR-08 (control reply <= 1 s p95), NFR-12 (data provenance), NFR-13 (no credentials), NFR-14 (public, hosted), NFR-15 (contract-first), NFR-17 (each repo runs standalone: replay mode), NFR-16 (one framework; Go in simulator and api, Rust in cms and auth), NFR-18 (CI: lint, tests, check-secrets).
