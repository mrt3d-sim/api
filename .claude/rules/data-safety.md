# Data and safety rules

- Seed data only from public `https://www.jakartamrt.co.id` and the public business site `https://bisnis.jakartamrt.co.id`; every row keeps a source URL or `assumption` flag (API-06, NFR-12).
- Never use the internal systems, any internal-network host or internal DB.
- No credentials in files, prompts, commits or logs. Run `bash ../platform/scripts/check-secrets.sh .` before each commit.
- Disclaimer: this repo has no UI; README and other docs carry: "Concept/demo — not an official MRT Jakarta product. All operational data is simulated."
- Public repo, and its image is public too.
- The "Tentang Stasiun" description and its Metromini integration are not used for Bundaran HI.
