# api

Go + Gin backend of MRT3D Sim: it turns the simulator's event stream into a REST API and an ordered WebSocket stream.

> **Concept/demo — not an official MRT Jakarta product. All operational data is simulated.**

![MRT3D Sim — simulated Bundaran HI station, 3D view](https://raw.githubusercontent.com/mrt3d-sim/viewer/main/docs/media/demo-light.gif)

*Simulation recording: a train arrives, an escalator goes out of service, and the dashboard alert leads to it in 3D.*

## What it is

MRT3D Sim is a concept demo of a 3D simulation of an MRT Jakarta station (Bundaran HI).
This repo is the server between the simulator and the screens. It keeps the latest simulated station
state in memory and streams it over WebSocket (a full snapshot first, then ordered changes), so the 3D
viewer and the 2D dashboard always agree. It also serves reference data (stations, facilities,
timetable) and alert history, and forwards demo controls (speed, pause, jump, incidents) of a
signed-in person to the simulator. It never owns live state; the simulator does. See the
[MRT3D Sim organisation](https://github.com/mrt3d-sim) for the other repos.

## Run it

Standalone, needs only Go (see `go.mod` for the version); no simulator, RabbitMQ or PostgreSQL. Replay
mode plays the small fixture committed in this repo and serves reference data from the embedded seed:

```bash
git clone https://github.com/mrt3d-sim/api.git && cd api
go run ./cmd/api --replay testdata/mini.ndjson          # listens on :8080 (--port to change)
curl localhost:8080/api/v1/state                        # in a second terminal
go run ./cmd/wsprobe --url ws://localhost:8080/api/v1/stream --n 3
```

Any NDJSON recording from the [simulator](https://github.com/mrt3d-sim/simulator) (`--record`) replays
the same way. Full stack (simulator, RabbitMQ, PostgreSQL, api, viewer, dashboard): `make up` in the
private companion repo `platform` (members only).

Status: Phase 1 (Bundaran HI); acceptance notes in
[docs/acceptance/2026-11-20-m1.3.md](docs/acceptance/2026-11-20-m1.3.md).

## Modes

- **Live** (default, `go run ./cmd/api`; needs `POSTGRES_DSN` and `AMQP_URL`, see [SETUP.md](SETUP.md)): consumes `snapshot`/`delta` events from the RabbitMQ topic exchange `mrt3d.events`, keeps the latest snapshot plus deltas in memory, forwards controls to the queue `mrt3d.commands` as request-reply (`reply_to` + `correlation_id`). Account events from the exchange `mrt3d.auth` refuse access tokens older than the last change of rights or credentials. PostgreSQL holds reference data (migrations + cited seed) and alert/incident history, all in the first schema of the search path; the role needs to own only that schema.
- **Replay** (`go run ./cmd/api --replay <fixture.ndjson>` or `REPLAY_FIXTURE`): no simulator and no RabbitMQ. Streams an NDJSON recording (`testdata/mini.ndjson` here; the full shared fixtures live in the private companion repo `platform`) as live state, paced by `emitted_at` gaps divided by `--replay-speed` (default 1; 0 = no pacing). Control endpoints return 409 `replay_mode`. PostgreSQL is used only when `POSTGRES_DSN` is set explicitly; otherwise reference data and history come from the embedded seed in memory.
  - Replay **stops cleanly at EOF**: the last state stays cached and served, WebSocket clients stay connected (no further deltas), `/readyz` stays ready, the process keeps running.
  - Future work (not implemented): a sequence-safe loop. Restarting the file naively would make `seq` drop (3302 → 0). A loop pass would offset every replayed `seq` by `last_seq + 1` and send the pass's first snapshot as a forwarded rebuild snapshot.

## Endpoints

The OpenAPI 3.1 and AsyncAPI contracts live in the private companion repo `platform` (members only) and are authoritative; the server types generated from them are committed here.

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

The control endpoints need an access token of the service `auth` with the permission `sim.control`; everything else,
the WebSocket included, is public. The token comes from the cookie `mrt3d_access`, and then the `Origin` of the call
must be in `CONTROL_ALLOWED_ORIGINS` (default: dashboard and viewer), or as `Authorization: Bearer …`, which wins. `AUTH_ISSUER` and `AUTH_JWKS_URL` name
the service (the keys come over https, or over http only from `localhost`, a private address or a name without a dot); with one of them empty every control answers 503 `auth_unavailable`. The api starts and serves without `auth`.

Every REST request is ready to send in the [Bruno and Postman collections](https://github.com/mrt3d-sim/api-docs/tree/main/collections);
the full reference with examples is the site in [api-docs](https://github.com/mrt3d-sim/api-docs) (`/reference/rest/`).

Error map: 400 `invalid_request`, 401 `unauthenticated` / `token_stale`, 403 `permission_denied` / `origin`, 404 `not_found`, 409 `replay_mode`, 422 = simulator reject reason (e.g. `unknown_facility`), 429 `rate_limited` (more than 20 controls of one account at once, then 5 a second; the command is not sent), 503 `broker_unavailable` / `state_unavailable` / `auth_unavailable`, 504 `simulator_timeout` after 2 s. Every non-2xx body is `ErrorBody{reason, message[, details][, correlation_id]}`.

CORS (and the WebSocket handshake `Origin`) allow only `CORS_ALLOWED_ORIGINS` (default: the local web, dashboard, viewer and api-docs origins); each is `scheme://host[:port]` in lower case, anything else (`*` too) is refused at startup. Credentials are allowed for those origins. An origin that is not in `CONTROL_ALLOWED_ORIGINS` too
can read everything, but its control calls with the cookie get 403 `origin`. The preflight still passes: it does not say whether a cookie or a bearer token follows.

`go run ./cmd/wsprobe --url ws://localhost:8080/api/v1/stream --n 10` is the pinned WebSocket client: it prints type and `seq` of the first N messages and fails if message 1 is not a snapshot or a delta `seq` does not increase.

## Design decisions

1. **Simulator restart detection:** a snapshot with `seq` lower than the cached `seq` means the simulator restarted → replace the cache and close all WebSocket clients (they reconnect and get the new snapshot).
2. **Gap in delta seq** (missed messages, e.g. after a broker reconnect): drop the cache, close WebSocket clients, wait for the next periodic snapshot (normally ≤ 5 s). Meanwhile `/readyz` 503 (`snapshot: fail`), `GET /api/v1/state` and clear-incident 503 `state_unavailable`, new WebSocket connections are held until a snapshot exists. No snapshot within 5 s → warning `no snapshot within 5s after seq gap`, keep waiting. A held connection without a snapshot after 10 s is closed with 1013 `state_unavailable`. The same applies at startup.
3. **Periodic vs rebuild snapshots:** a rebuild snapshot (after `jump`, `reset`, `set_day_type`; same `seq` as the rebuild delta) always replaces the cache and is forwarded. Detection: the command ack carries the rebuild `seq` (`MarkRebuild`), or a delta changes `clock.seed`/`clock.day_type` or moves `sim_time` back. A periodic snapshot equal to the cache (ignoring `emitted_at`) is not forwarded; one that differs (drift) is.
4. **Replay mode** paces by `emitted_at` / `--replay-speed`, stops cleanly at EOF, no looping in M1.3 (see Modes for the future sequence-safe loop).
5. **Unknown facility id with a valid pattern** (e.g. `ESC-P9`) is forwarded; the simulator's reject maps to 422 `unknown_facility`. Pattern-invalid ids get 400.
6. **Control check order:** replay mode → 409, then access (401, 403) and the limit of the account (429), then body validation (400), so `make demo-reset` in replay always prints `HTTP 409 replay_mode`.
7. **Incident history:** incidents are persisted (`incident_events`) alongside alerts; only alerts are exposed (`GET /api/v1/alerts`), as the contract defines.
8. **WebSocket slow client:** 1024-message send buffer per client; a full buffer closes that client (it resyncs) instead of blocking others.
9. **`/readyz`:** live mode checks postgres, rabbitmq and snapshot; replay without DB reports `postgres: skipped`, `rabbitmq: skipped`.

## Known limits

- Alert history is idempotent on `(alert_id, kind, raised_at)` with `raised_at` as sim time `HH:MM:SS`. Alert ids survive simulator rebuilds, but after a simulator **process** restart a repeated run can reproduce the same alert id at the same sim time; that repeat is not recorded again, so history shows only the first run's events for it.
- Recovery after a gap always waits for the simulator's next periodic snapshot; the contract has no "request snapshot" command.
- Losing the reply consumer while a command waits returns 504 even if the simulator acked (the outcome is unknown); check state before retrying.
- Commands expire after 2 s in the command queue (per-message TTL, transient delivery), so a command sent while the simulator is down is never run late.
- The compose `api` container runs live mode by default: the full stack mounts the shared fixtures read-only at `/fixtures`, so set `REPLAY_FIXTURE=/fixtures/<file>.ndjson` to replay inside the container.

## Links

- Setup and integration test env vars: [SETUP.md](SETUP.md); agent guide: [CLAUDE.md](CLAUDE.md)
- Contracts and project docs: private companion repo `platform` (members only)

## Licence

Code: MIT ([LICENSE](LICENSE)). Docs: CC BY 4.0 ([LICENSE-docs](LICENSE-docs)). Third-party Go
modules keep their own licences (see `go.mod`). Public repo; no deploy, no hosting.
