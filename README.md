# api

Go + Gin backend of MRT3D Sim: it turns the simulator's event stream into a REST API and an ordered WebSocket stream.

> **Concept/demo — not an official MRT Jakarta product. All operational data is simulated.**

![MRT3D Sim — simulated Bundaran HI station, 3D view; the train's arrival is sped up 3x](https://raw.githubusercontent.com/mrt3d-sim/viewer/main/docs/media/demo-light.gif)

*Simulation recording: a train arrives (sped up 3x), an escalator goes out of service, and the dashboard alert leads to it in 3D (real time, with cuts).*

See it live: <https://mrt3d.didapatria.com>. Watching needs no account.

## What it is

MRT3D Sim is a concept demo of a 3D simulation of an MRT Jakarta station (Bundaran HI).
This repo is the server between the simulator and the screens. It keeps the latest simulated station
state in memory and streams it over WebSocket (a full snapshot first, then ordered changes), so the 3D
viewer and the 2D dashboard show the same state. (Both can also play a recording in the browser instead; that does not pass
through this server.) It also serves reference data (stations, facilities,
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
go run ./cmd/wsprobe --url ws://localhost:8080/api/v1/stream --n 1   # prints the current snapshot
```

The fixture plays for 6 seconds. After that the API keeps serving its last state: `curl` still answers, and the stream
still opens with a snapshot, but no change follows it. With a longer recording, a larger `--n` also shows the changes.

Any NDJSON recording from the [simulator](https://github.com/mrt3d-sim/simulator) (`--record`) replays
the same way. Full stack (simulator, RabbitMQ, PostgreSQL, API, `auth`, `cms`, viewer, dashboard, API docs and landing
page): `make up` in the private companion repo `platform` (members only).

Status: Phase 1 (Bundaran HI); see the [acceptance notes](docs/acceptance/2026-11-20-m1.3.md).

## Modes

### Live

`go run ./cmd/api` is live mode, the default. It needs `POSTGRES_DSN` and `AMQP_URL`, see [SETUP.md](SETUP.md).

- **Events:** it consumes `snapshot` and `delta` events from the RabbitMQ topic exchange `mrt3d.events`, and keeps the
  latest snapshot plus deltas in memory.
- **Controls:** it forwards them to the queue `mrt3d.commands` as request-reply (`reply_to` + `correlation_id`).
- **Accounts:** events from the exchange `mrt3d.auth` tell it when the rights or credentials of an account change. It then
  refuses the older access tokens of that account.
- **PostgreSQL:** it holds reference data (migrations + cited seed) and alert/incident history, all in the first schema of
  the search path. The role needs to own only that schema.

### Replay

`go run ./cmd/api --replay <fixture.ndjson>` (or `REPLAY_FIXTURE`) needs no simulator and no RabbitMQ. It streams an NDJSON
recording as live state. `testdata/mini.ndjson` is here; the full shared fixtures are in the private companion repo `platform`.

- **Pace:** the gaps between the `emitted_at` times, divided by `--replay-speed` (default 1; 0 = no pacing).
- **The time before the recording:** read from `<fixture without its ending>.history.json`, when that file lies beside it
  (the simulator writes it with `--record`). It becomes the history of the first snapshot, see [below](#design-decisions).
- **Controls:** the control endpoints return 409 `replay_mode`.
- **PostgreSQL:** used only when `POSTGRES_DSN` is set. Otherwise reference data and history come from the embedded seed in
  memory.
- **End of the file:** replay stops cleanly. The last state stays cached and served, WebSocket clients stay connected (no
  further deltas), `/readyz` stays ready, and the process keeps running.
- **No loop yet:** starting the file again would make `seq` drop (3302 → 0). A future loop would add `last_seq + 1` to every
  replayed `seq`, and send the first snapshot of each pass as a forwarded rebuild snapshot.

## Endpoints

The OpenAPI 3.1 and AsyncAPI contracts live in the private companion repo `platform` (members only) and are authoritative; the server types generated from them are committed here.

| Method | Path | Notes |
|---|---|---|
| GET | `/healthz` | process up |
| GET | `/readyz` | live: postgres, rabbitmq, snapshot; replay without DB: postgres/rabbitmq `skipped` |
| GET | `/api/v1/state` | current snapshot; 503 `state_unavailable` before the first snapshot or after a seq gap; `?history=true` adds the 110 minutes before it |
| GET | `/api/v1/stations` | reference data |
| GET | `/api/v1/stations/{station_id}/facilities` | 20 facilities for BHI |
| GET | `/api/v1/stations/{station_id}/timetable?day_type=` | 142 `weekday` / 109 `weekend_holiday` rows for BHI |
| GET | `/api/v1/alerts?limit=` | alert history, most recent first |
| POST | `/api/v1/control/speed`, `pause`, `resume`, `realtime`, `jump`, `day-type`, `reset` | 200 `ControlResult` on ack |
| POST | `/api/v1/control/incidents` | 201 with `incident_id` on ack |
| DELETE | `/api/v1/control/incidents/{incident_id}` | clear incident |
| GET | `/api/v1/stream` | WebSocket: snapshot first, then ordered deltas |

The control endpoints need an access token of the service `auth` with the permission `sim.control`. Everything else,
the WebSocket included, is public. The API accepts the token in two ways:

- As `Authorization: Bearer …`. If both are sent, this one wins.
- As the cookie `mrt3d_access`. Then the `Origin` of the call must be in `CONTROL_ALLOWED_ORIGINS` (default: dashboard and
  viewer).

`AUTH_ISSUER` and `AUTH_JWKS_URL` name the service. The keys come over https; plain http is allowed only for `localhost`, a
private address or a name without a dot. If one of the two is empty, every control answers 503 `auth_unavailable`. The API
starts and serves without `auth`.

Every REST request is ready to send in the [Bruno and Postman collections](https://github.com/mrt3d-sim/api-docs/tree/main/collections);
the full reference with examples is the site in [api-docs](https://github.com/mrt3d-sim/api-docs) (`/reference/rest/`).

Every non-2xx body is `ErrorBody{reason, message[, details][, correlation_id]}`:

| Status | Reason |
|---|---|
| 400 | `invalid_request` |
| 401 | `unauthenticated`, `token_stale` |
| 403 | `permission_denied`, `origin` |
| 404 | `not_found` |
| 409 | `replay_mode` |
| 422 | the reject reason of the simulator, e.g. `unknown_facility` |
| 429 | `rate_limited`: one account may send 20 controls at once, then 5 a second; the API does not send the commands above that |
| 503 | `broker_unavailable`, `state_unavailable`, `auth_unavailable` |
| 504 | `simulator_timeout` after 2 s |

CORS and the `Origin` check of the WebSocket handshake allow only `CORS_ALLOWED_ORIGINS` (default: the local web, dashboard,
viewer and api-docs origins). Each entry is `scheme://host[:port]` in lower case; the API refuses anything else (`*` too) at
startup. Credentials are allowed for those origins.

An origin that is in this list but not in `CONTROL_ALLOWED_ORIGINS` can read everything, but its control calls with the
cookie get 403 `origin`. The preflight still passes, because it does not say whether a cookie or a bearer token follows.

`go run ./cmd/wsprobe --url ws://localhost:8080/api/v1/stream --n 10` is the pinned WebSocket client. It prints the type and
`seq` of the first N messages, and fails if message 1 is not a snapshot or a delta `seq` does not increase. It waits up to
one minute (`--timeout`) for N messages, so use a large `--n` only while the stream moves.

## Design decisions

1. **Simulator restart:** a snapshot with a lower `seq` than the cached one means that the simulator restarted. The API then
   replaces the cache and closes all WebSocket clients; they reconnect and get the new snapshot.
2. **Gap in delta `seq`** (missed messages, e.g. after a broker reconnect): the API drops the cache, closes the WebSocket
   clients and waits for the next periodic snapshot (normally ≤ 5 s). The same applies at startup. Until a snapshot exists:
   - `/readyz` answers 503 (`snapshot: fail`); `GET /api/v1/state` and clear-incident answer 503 `state_unavailable`.
   - New WebSocket connections are held. After 10 s without a snapshot they are closed with 1013 `state_unavailable`.
   - After 5 s the API logs the warning `no snapshot within 5s after seq gap` and keeps waiting.
3. **Periodic and rebuild snapshots:**
   - A rebuild snapshot follows `jump`, `reset` and `set_day_type`, with the same `seq` as the rebuild delta. It always
     replaces the cache and is forwarded.
   - The API detects it in two ways: the command ack carries the rebuild `seq` (`MarkRebuild`), or a delta changes
     `clock.seed` or `clock.day_type`, or moves `sim_time` back or more than one second ahead.
   - A periodic snapshot equal to the cache (ignoring `emitted_at`) is not forwarded; one that differs (drift) is.
4. **Replay mode** paces by `emitted_at` / `--replay-speed`, stops cleanly at the end of the file and does not loop (see
   [Replay](#replay)).
5. **Unknown facility id with a valid pattern** (e.g. `ESC-P9`) is forwarded; the simulator's reject maps to 422 `unknown_facility`. Pattern-invalid ids get 400.
6. **Control check order:** replay mode → 409, then access (401, 403) and the limit of the account (429), then body validation (400), so `make demo-reset` in replay always prints `HTTP 409 replay_mode`.
7. **Incident history:** incidents are persisted (`incident_events`) alongside alerts; only alerts are exposed (`GET /api/v1/alerts`), as the contract defines.
8. **WebSocket slow client:** 1024-message send buffer per client; a full buffer closes that client (it resyncs) instead of blocking others.
9. **`/readyz`:** live mode checks postgres, rabbitmq and snapshot; replay without DB reports `postgres: skipped`, `rabbitmq: skipped`.
10. **The past of a chart** (API-18):
    - Every `snapshot` of the simulator carries `history`, the last 110 simulated minutes. The API keeps it apart and counts
      it on with each delta, by the rules of a page (`internal/state/past.go`), so an API that started alone has it too.
    - Only `GET /api/v1/state?history=true` answers with it: 4.6 to 6.4 KB, about 1.1 KB gzipped, against 2.1 KB and
      0.6 KB for the plain state. The WebSocket never carries it: over the 55 minutes of the shared recording a client
      still gets 2,083 bytes and then 231 bytes a second.
    - Without a history from the simulator (an older one, a recording without the file beside it, the moment between a
      rebuild delta and its snapshot) the answer is the plain state.

## Known limits

- Alert history is idempotent on `(alert_id, kind, raised_at)`, with `raised_at` as sim time `HH:MM:SS`. Alert ids survive
  simulator rebuilds. After a simulator **process** restart, a repeated run can produce the same alert id at the same sim
  time. The API does not record that repeat, so history shows only the events of the first run.
- Recovery after a gap always waits for the simulator's next periodic snapshot; the contract has no "request snapshot" command.
- Losing the reply consumer while a command waits returns 504 even if the simulator acked (the outcome is unknown); check state before retrying.
- Commands expire after 2 s in the command queue (per-message TTL, transient delivery), so a command sent while the simulator is down is never run late.
- The compose `api` container runs live mode by default: the full stack mounts the shared fixtures read-only at `/fixtures`, so set `REPLAY_FIXTURE=/fixtures/<file>.ndjson` to replay inside the container.

## Links

- Setup and integration test env vars: [SETUP.md](SETUP.md); agent guide: [CLAUDE.md](CLAUDE.md)
- Contracts and project docs: private companion repo `platform` (members only)

## Licence

Code: MIT ([LICENSE](LICENSE)). Docs: CC BY 4.0 ([LICENSE-docs](LICENSE-docs)). Third-party Go
modules keep their own licences (see `go.mod`).

Public repo. The service can be hosted: CI publishes the image of each green commit on `main` as `ghcr.io/mrt3d-sim/api`
(linux/amd64, tags `main` and the full commit SHA). A push to `main` takes about 3 minutes in CI (December 2026). Every push
runs all of it, also one that changes only documents.
