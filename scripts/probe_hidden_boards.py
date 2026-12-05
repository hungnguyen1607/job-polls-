"""Find job boards companies don't link to: hidden Workday boards (BMO's co-ops were only on
/Privileged), Avature portals (Bloomberg's /AIResearchInternship form) and Oracle career sites.

The discover pass already runs a slice of each every 30 minutes; this runs more now, checks one
company, or lists what's been found.

    .venv/bin/python scripts/probe_hidden_boards.py --company Bloomberg          # check one company (dry run)
    .venv/bin/python scripts/probe_hidden_boards.py --company Bloomberg --add    # …and add what it finds
    .venv/bin/python scripts/probe_hidden_boards.py --ats avature,oracle --canada-only --dry-run
    .venv/bin/python scripts/probe_hidden_boards.py --ats oracle --budget 300
    .venv/bin/python scripts/probe_hidden_boards.py --report --since 2026-11-01
    .venv/bin/python scripts/probe_hidden_boards.py --archive --company BMO --dry-run
    .venv/bin/python scripts/probe_hidden_boards.py --archive --canada-only --budget 100
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import sys
from pathlib import Path
from urllib.parse import urlparse

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from scripts import internship_core as core  # noqa: E402

ALL_ATS = ("workday", "avature", "oracle")


def tenants_for_company(query: str) -> dict[str, list[str]]:
    """Tenant ids per ATS for every list row whose name contains `query` (case-insensitive)."""
    q = query.casefold()
    out: dict[str, list[str]] = {a: [] for a in ALL_ATS}
    for ats in ALL_ATS:
        path = core.REPO / core.CONFIGS[ats]["csv"]
        if not path.exists():
            continue
        with path.open(newline="", encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                if q not in (r.get("name") or "").casefold():
                    continue
                url = (r.get("url") or "").strip()
                if ats == "workday":
                    m = core.URL_PATTERN.match(url)
                    tid = m["company"].lower() if m else ""
                elif ats == "avature":
                    tid = (urlparse(url).hostname or "").lower() if url.startswith("http") else (r.get("slug") or "").lower()
                else:
                    tid = (urlparse(url).hostname or "").lower()
                if tid and tid not in out[ats]:
                    out[ats].append(tid)
    return out


def report(args: argparse.Namespace) -> None:
    path = core.DISCOVER_LOG_CSV
    if not path.exists():
        print("no discover log yet")
        return
    with path.open(newline="", encoding="utf-8") as fh:
        rows = [r for r in csv.DictReader(fh)
                if r.get("seen_via") in ("hidden board probe", "workday site probe")]
    if args.since:
        rows = [r for r in rows if (r.get("found_at") or "") >= args.since]
    if args.canada_only:
        rows = [r for r in rows if (r.get("result") or "").endswith("(CA)")]
    for r in sorted(rows, key=lambda r: r.get("found_at") or "", reverse=True):
        print(f"{(r.get('found_at') or '')[:16]}  {r.get('ats', ''):8} {r.get('result', ''):28} "
              f"{r.get('company', '')}\n{'':16}{r.get('slug_or_url', '')}")
    print(f"{len(rows)} rows")


async def run_archive(args: argparse.Namespace) -> None:
    tenants = [t for t in (args.tenants or "").split(",") if t.strip()] or None
    if args.company:
        tenants = tenants_for_company(args.company)["workday"]
        if not tenants:
            sys.exit(f"no Workday row named like {args.company!r}")
    db = core.connect()
    core._discover_tables(db)
    async with httpx.AsyncClient(follow_redirects=True, headers={"User-Agent": "Mozilla/5.0"}) as client:
        queries, names = await core.mine_archive_workday(
            db, client, budget=args.budget, tenants=tenants, dry_run=args.dry_run,
            canada_only=args.canada_only, force=bool(args.company), verbose=True,
            max_seconds=args.max_minutes * 60 if args.max_minutes else None)
        print(f"archive: {queries} snapshot queries, {names} board names we don't poll")
        if names and not args.dry_run:
            archived = core._cc_archived_sites(db)
            sent, added = await core.probe_workday_sites(db, client, budget=5000, tenants=list(archived))
            print(f"workday: {sent} probes, added {added} boards")
    db.close()


async def main(args: argparse.Namespace) -> None:
    if args.report:
        report(args)
        return
    if args.archive:
        await run_archive(args)
        return
    atss = [a.strip() for a in args.ats.split(",") if a.strip()]
    bad = [a for a in atss if a not in ALL_ATS]
    if bad:
        sys.exit(f"unknown --ats {bad}; choose from {ALL_ATS}")
    per_ats: dict[str, list[str] | None] = {a: None for a in atss}
    force = False
    dry_run = args.dry_run
    budget = args.budget
    if args.company:
        found = tenants_for_company(args.company)
        per_ats = {a: found[a] for a in atss if found[a]}
        if not per_ats:
            sys.exit(f"no row named like {args.company!r} in ats-companies/{{{','.join(atss)}}}.csv")
        print("tenants:", {a: t for a, t in per_ats.items()})
        force, dry_run = True, not args.add
        budget = budget or 10_000
    elif args.tenants:
        per_ats = {a: [t for t in args.tenants.split(",") if t.strip()] for a in atss}
    db = core.connect()
    core._discover_tables(db)
    async with httpx.AsyncClient(timeout=core.HB_TIMEOUT, follow_redirects=True,
                                 headers={"User-Agent": "Mozilla/5.0"}) as client:
        for ats, tenants in per_ats.items():
            if ats == "workday":
                sent, found = await core.probe_workday_sites(
                    db, client, budget=budget or 2000, tenants=tenants, dry_run=dry_run,
                    canada_only=args.canada_only, force=force)
            else:
                fn = core.probe_avature_portals if ats == "avature" else core.probe_oracle_sites
                sent, found = await fn(db, client, budget=budget, tenants=tenants, dry_run=dry_run,
                                       canada_only=args.canada_only, force=force,
                                       verbose=bool(args.company) or args.verbose)
            print(f"{ats}: {sent} requests, {'would add/log' if dry_run else 'added/logged'} {found}")
    db.close()


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--ats", default=",".join(ALL_ATS), help="comma list: workday,avature,oracle")
    ap.add_argument("--budget", type=int, default=None,
                    help="workday: probes; avature/oracle: tenants (default: the discover-pass size)")
    ap.add_argument("--tenants", help="comma tenant ids/hosts, e.g. bmo or bloomberg.avature.net")
    ap.add_argument("--company", help="check every tenant whose list name contains this (dry run)")
    ap.add_argument("--add", action="store_true", help="with --company: actually add/log what it finds")
    ap.add_argument("--canada-only", action="store_true")
    ap.add_argument("--dry-run", action="store_true", help="print finds, write nothing")
    ap.add_argument("--verbose", action="store_true", help="print every portal/site checked")
    ap.add_argument("--report", action="store_true", help="list hidden boards/portals found so far")
    ap.add_argument("--since", help="with --report: ISO date, e.g. 2026-11-01")
    ap.add_argument("--archive", action="store_true",
                    help="Workday: look tenants up in Common Crawl for board names we don't poll, then probe them")
    ap.add_argument("--max-minutes", type=int, default=None, help="with --archive: stop after this long")
    asyncio.run(main(ap.parse_args()))
