# Seed sources

Concept/demo — not an official MRT Jakarta product. All operational data is simulated.

| File | Copied from | Sibling commit |
|---|---|---|
| `facilities.json` | `../simulator/internal/seed/facilities.json` | simulator `d24c8f0` |
| `timetable.csv` | `../platform/docs/research/data/bundaran-hi-timetable.csv` | platform `5ebb218` |
| `stations.json` | written here | - |

Files are copied byte for byte; siblings are never edited here. A test compares the copies with the siblings.

## Rules

- Only public data from `https://www.jakartamrt.co.id` and the public business site `https://bisnis.jakartamrt.co.id`. No internal MRT host or database.
- Every record keeps a source URL or `assumption`. A source that starts with `assumption` is stored as `assumption`, and the text after the dash is kept as a note (not exposed by the API).
- Timetable CSV direction `to_lebak_bulus` maps to the contract direction `lebak_bulus`.
- The Bundaran HI "Tentang Stasiun" description and its Metromini integration are Lebak Bulus content entered by mistake on the source site. They are not used.
