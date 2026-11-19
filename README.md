# api

Go + Gin service for the MRT Jakarta 3D station simulation. It caches the latest simulator snapshot, fans live state out over WebSocket, serves REST reference data from PostgreSQL, and forwards demo controls to the simulator over RabbitMQ request-reply.

> Concept/demo — not an official MRT Jakarta product; data simulated.

Status: Phase 0 skeleton. Config and docs only; no product code yet.

## Why

The simulator owns live state (ADR 0005). The viewer and dashboard need one ordered stream and a join-at-any-time snapshot, so both views always agree. This service is that bridge.

## Links

- Project context and requirements: [PRD](../platform/docs/PRD.md), [ARCHITECTURE](../platform/docs/ARCHITECTURE.md)
- Contract (single source): `../platform/contracts` (OpenAPI 3.1 + AsyncAPI)
- Setup: [SETUP.md](SETUP.md); agent guide: [CLAUDE.md](CLAUDE.md)
