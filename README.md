# Job Polls

Finds software internships the moment they're posted. It checks tens of thousands of company career pages every few minutes, keeps the new US and Canada internships in one list, and texts your phone when one appears. It also hunts for career pages that companies don't link publicly.

## Run it

```bash
uv sync --extra scrapers          # Python 3.11+; for simplify.jobs: playwright install chromium-headless-shell
intern install                    # one time: archive timer, `intern` on PATH, tab completion
```

| Command | What it does |
|---|---|
| `intern start` | start the 6 watchers, discover sweep, health timer and weekly archive timer |
| `intern stop` | stop all of them |
| `intern restart` | restart watchers + sweep (after code or CSV edits) |
| `intern status` | what is running, memory, next timer runs |
| `intern logs [watcher]` | follow logs, e.g. `intern logs canada` |
| `intern probe [company]` | hidden-board probe now, e.g. `intern probe BMO` |
| `intern archive` | Common Crawl scan for old board names now |
| `intern pushes` | preview pending phone pushes without sending |
| `intern boot` / `intern noboot` | start everything at login / undo |

Without systemd, run one watcher by hand: `python scripts/watch_canada.py` (`--once` for a single pass). Others: `watch_fast.py` (3 min), `watch_bigtech.py` (6 min), `watch_big_ats.py` (10 min), `watch_small_ats.py` (30 min, also runs discovery).

View: `python scripts/view_local.py` → http://localhost:8090 (search, US/Canada tabs). Hosted feed: `FEED_TOKEN=... python scripts/serve_feed.py` → `GET /feed.json`.

Tests: `.venv/bin/python -m pytest tests/ -q`

## Hidden boards

Some boards exist but aren't linked from a company's careers site (BMO's `Privileged` Workday board). Discovery looks for them:

- **Avature**: reads each tenant's `robots.txt`, which lists every portal. Re-checked every 7 days.
- **Oracle HCM**: reads the tenant's own site list. Re-checked every 14 days. Staff, backup and mirror sites are skipped.
- **Workday**: has no site list, so it guesses names (`Privileged`, `Campus`, ...), trying names learned from other tenants and from Common Crawl first.
- **Archive**: `intern archive` (weekly via timer) mines Common Crawl for board names seen in the past.

Finds go to `ats-companies/*.csv` and `engineering-ats/discover_log.csv`; intern-looking ones push to your phone. Run it by hand with `scripts/probe_hidden_boards.py --help`.

## Outputs

`engineering-ats/` holds `US_internships.csv`, `canada_internships.csv`, `.internships.sqlite` and `discover_log.csv`. `scripts/health_check.py` runs every 5 min and pushes ntfy alerts when a poller stalls or a new Canadian internship or hidden board appears.

`scripts/watch_outreach.py` + `scripts/build_outreach_tracker.py` build a cold-outreach list of Canadian employers that hire co-ops without a public posting.

Scrapers come from [ats-scrapers](https://github.com/kalil0321/ats-scrapers) (Kalil Bouzigues); this repo adds the intern filter, concurrent watchers, feed, UI and hidden-board discovery. MIT licensed.
