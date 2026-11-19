# Setup (MacBook, this repo only)

> Concept/demo — not an official MRT Jakarta product; data simulated.

General machine setup (Homebrew, Docker, gh, etc.): [../platform/docs/SETUP-MACBOOK.md](../platform/docs/SETUP-MACBOOK.md).

1. Clone all repos side by side (recommended `~/code/mrt3d-sim/`; any sibling folder works): `gh repo clone mrt3d-sim/api` into the sibling folder, next to `platform`.
2. Install Go and golangci-lint: `brew install go golangci-lint`. Versions pinned in Phase 1. oapi-codegen is also pinned in Phase 1 (via `go tool` or `tools.go`); do not install it unpinned.
3. `cp .env.example .env` and fill local values (never commit `.env`).
4. Run the stack from `../platform` with `make up`, or run this repo alone in replay mode (planned — Phase 1).
5. Before each commit: `bash ../platform/scripts/check-secrets.sh .`

No product code exists yet; commands in `CLAUDE.md` are planned for Phase 1.
