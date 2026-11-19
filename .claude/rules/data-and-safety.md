# Data and safety rules

- Seed data only from public `https://www.jakartamrt.co.id`; every row keeps a source URL or `assumption` flag (API-06, NFR-12).
- Never use the MRT internal systems, any internal-network host or internal DB.
- No credentials in files, prompts, commits or logs. Run `bash ../platform/scripts/check-secrets.sh .` before each commit.
- Disclaimer on any user-facing surface: "Concept/demo — not an official MRT Jakarta product; data simulated."
- Repo is private; no deploy, no hosting.
