# api

Go + Gin service for the MRT Jakarta 3D station simulation. It caches the latest simulator snapshot, fans live state out over WebSocket, serves REST reference data and alert history from PostgreSQL, and forwards demo controls to the simulator over RabbitMQ request-reply.

> Concept/demo — not an official MRT Jakarta product; data simulated.

Status: Phase 1, milestone M1.3 (Bundaran HI Bank Jakarta). API-01…API-13 implemented; acceptance in [docs/acceptance/2026-11-20-m1.3.md](docs/acceptance/2026-11-20-m1.3.md).

## Why

The simulator owns live state (ADR 0005). The viewer and dashboard need one ordered stream and a join-at-any-time snapshot, so both views always agree. This service is that bridge; it never owns live state.

## Modes

- **Live** (default, `go run ./cmd/api`): consumes `snapshot`/`delta` events from the RabbitMQ topic exchange `mrt3d.events`, keeps the latest snapshot plus deltas in memory, forwards controls to the queue `mrt3d.commands` as request-reply (`reply_to` + `correlation_id`). PostgreSQL holds reference data (migrations + cited seed) and alert/incident history.
- **Replay** (`go run ./cmd/api --replay <fixture.ndjson>` or `REPLAY_FIXTURE`): no simulator and no RabbitMQ. Streams the shared NDJSON fixture (`../platform/contracts/fixtures/` in the private companion repo `platform`, members only; PLAT-06) as live state, paced by `emitted_at` gaps divided by `--replay-speed` (default 1; 0 = no pacing). Control endpoints return 409 `replay_mode`. PostgreSQL is used only when `POSTGRES_DSN` is set explicitly; otherwise reference data and history come from the embedded seed in memory.
  - Replay **stops cleanly at EOF**: the last state stays cached and served, WebSocket clients stay connected (no further deltas), `/readyz` stays ready, the process keeps running.
  - Future work (not implemented): a sequence-safe loop. Restarting the file naively would make `seq` drop (3302 → 0). A loop pass would offset every replayed `seq` by `last_seq + 1` and send the pass's first snapshot as a forwarded rebuild snapshot.

## Endpoints

The contract in `../platform/contracts/openapi.yaml` (OpenAPI 3.1) and `asyncapi.yaml`, in the private companion repo `platform` (members only), is authoritative.

| Method | Path | Notes |
|---|---|---|
| GET | `/healthz` | process up |
| GET | `/readyz` | live: postgres, rabbitmq, snapshot; replay without DB: postgres/rabbitmq `skipped` |
| GET | `/api/v1/state` | current snapshot; 503 `state_unavailable` before the first snapshot or after a seq gap |
| GET | `/api/v1/stations` | reference data |
| GET | `/api/v1/stations/{station_id}/facilities` | 20 facilities for BHI |
| GET | `/api/v1/stations/{station_id}/timetable?day_type=` | 142 `weekday` / 109 `weekend_holiday` rows for BHI |
| GET | `/api/v1/alerts?limit=` | alert history, most recent first |
| POST | `/api/v1/control/speed`, `pause`, `resume`, `realtime`, `jump`, `day-type`, `reset` | 200 `ControlResult` on ack |
| POST | `/api/v1/control/incidents` | 201 with `incident_id` on ack |
| DELETE | `/api/v1/control/incidents/{incident_id}` | clear incident |
| GET | `/api/v1/stream` | WebSocket: snapshot first, then ordered deltas |

Error map: 400 `invalid_request`, 404 `not_found`, 409 `replay_mode`, 422 = simulator reject reason (e.g. `unknown_facility`), 503 `broker_unavailable` / `state_unavailable`, 504 `simulator_timeout` after 2 s. Every non-2xx body is `ErrorBody{reason, message[, details][, correlation_id]}`.

CORS (and the WebSocket handshake `Origin`) allow only `CORS_ALLOWED_ORIGINS` (default: the local web, dashboard, viewer and api-docs origins); `*` is rejected at startup.

`go run ./cmd/wsprobe --url ws://localhost:8080/api/v1/stream --n 10` is the pinned WebSocket client: it prints type and `seq` of the first N messages and fails if message 1 is not a snapshot or a delta `seq` does not increase.

## Owned requirements

PRD `API-01`…`API-13` (Phase 1). `API-14` (station-scoped, Phase 2) and `API-15` (line-level, Phase 3) are not started. Applicable NFRs: NFR-04, NFR-05, NFR-07, NFR-08, NFR-12…NFR-18.

## Design decisions (owner-approved 2026-11-20)

1. **Simulator restart detection:** a snapshot with `seq` lower than the cached `seq` means the simulator restarted → replace the cache and close all WebSocket clients (they reconnect and get the new snapshot).
2. **Gap in delta seq** (missed messages, e.g. after a broker reconnect): drop the cache, close WebSocket clients, wait for the next periodic snapshot (normally ≤ 5 s). Meanwhile `/readyz` 503 (`snapshot: fail`), `GET /api/v1/state` and clear-incident 503 `state_unavailable`, new WebSocket connections are held until a snapshot exists. No snapshot within 5 s → warning `no snapshot within 5s after seq gap`, keep waiting. A held connection without a snapshot after 10 s is closed with 1013 `state_unavailable`. The same applies at startup.
3. **Periodic vs rebuild snapshots:** a rebuild snapshot (after `jump`, `reset`, `set_day_type`; same `seq` as the rebuild delta) always replaces the cache and is forwarded. Detection: the command ack carries the rebuild `seq` (`MarkRebuild`), or a delta changes `clock.seed`/`clock.day_type` or moves `sim_time` back. A periodic snapshot equal to the cache (ignoring `emitted_at`) is not forwarded; one that differs (drift) is.
4. **Replay mode** paces by `emitted_at` / `--replay-speed`, stops cleanly at EOF, no looping in M1.3 (see Modes for the future sequence-safe loop).
5. **Unknown facility id with a valid pattern** (e.g. `ESC-P9`) is forwarded; the simulator's reject maps to 422 `unknown_facility`. Pattern-invalid ids get 400.
6. **Control check order:** replay mode → 409 before body validation, so `make demo-reset` in replay always prints `HTTP 409 replay_mode`.
7. **Incident history:** incidents are persisted (`incident_events`) alongside alerts; only alerts are exposed (`GET /api/v1/alerts`), as the contract defines.
8. **WebSocket slow client:** 1024-message send buffer per client; a full buffer closes that client (it resyncs) instead of blocking others.
9. **`/readyz`:** live mode checks postgres, rabbitmq and snapshot; replay without DB reports `postgres: skipped`, `rabbitmq: skipped`.

## Known limits

- Alert history is idempotent on `(alert_id, kind, raised_at)` with `raised_at` as sim time `HH:MM:SS`. Alert ids survive simulator rebuilds, but after a simulator **process** restart a repeated run can reproduce the same alert id at the same sim time; that repeat is not recorded again, so history shows only the first run's events for it.
- Recovery after a gap always waits for the simulator's next periodic snapshot; the contract has no "request snapshot" command.
- Losing the reply consumer while a command waits returns 504 even if the simulator acked (the outcome is unknown); check state before retrying.
- Commands expire after 2 s in the command queue (per-message TTL, transient delivery), so a command sent while the simulator is down is never run late.
- The compose `api` container runs live mode by default; `../platform` (private companion repo `platform`, members only) mounts `contracts/fixtures` read-only at `/fixtures`, so set `REPLAY_FIXTURE=/fixtures/<file>.ndjson` to replay inside the container.

## Links

- Project context and requirements (private companion repo `platform`, members only): [PRD](../platform/docs/PRD.md), [ARCHITECTURE](../platform/docs/ARCHITECTURE.md)
- Contract (single source): `../platform/contracts` in the private companion repo `platform` (members only; OpenAPI 3.1 + AsyncAPI)
- Setup: [SETUP.md](SETUP.md); agent guide: [CLAUDE.md](CLAUDE.md)

## Licence

Public repo; no deploy, no hosting. Code: MIT ([LICENSE](LICENSE)). Docs and Markdown: CC BY 4.0
([LICENSE-docs](LICENSE-docs)). Third-party sources keep their own licence.
