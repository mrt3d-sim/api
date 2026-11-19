# Setup (MacBook, this repo only)

General machine setup (Homebrew, Docker, gh, etc.): [../platform/docs/SETUP-MACBOOK.md](../platform/docs/SETUP-MACBOOK.md).

1. Clone all repos side by side (recommended `~/code/mrt3d-sim/`; any sibling folder works): `gh repo clone mrt3d-sim/api` next to `platform`.
2. Install Go (planned toolchain: current stable), `golangci-lint` and `oapi-codegen`: `brew install go golangci-lint` then `go install github.com/oapi-codegen/oapi-codegen/v2/cmd/oapi-codegen@latest`.
3. `cp .env.example .env` and fill local values (never commit `.env`).
4. Run the stack from `../platform` with `make up`, or run this repo alone in replay mode (planned — Phase 1).
5. Before each commit: `bash ../platform/scripts/check-secrets.sh .`

No product code exists yet; commands in `CLAUDE.md` are planned for Phase 1.
