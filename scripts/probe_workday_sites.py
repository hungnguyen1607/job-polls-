"""Probe every Workday company we poll for hidden boards (Campus, Privileged, early careers…).

The discover pass already does a slice of this every 30 minutes (WD_SITE_PROBES_PER_PASS);
this runs a bigger batch now, or a dry run for a few tenants.

    .venv/bin/python scripts/probe_workday_sites.py --dry-run --tenants bmo,cibc,rbc,sunlife
    .venv/bin/python scripts/probe_workday_sites.py --canada-only --budget 2000
    .venv/bin/python scripts/probe_workday_sites.py --budget 5000
"""
from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent))
import internship_core as core  # noqa: E402


async def main(args: argparse.Namespace) -> None:
    db = core.connect()
    core._discover_tables(db)
    tenants = [t for t in (args.tenants or "").split(",") if t.strip()] or None
    async with httpx.AsyncClient(timeout=core.WD_SITE_TIMEOUT, follow_redirects=True,
                                 headers={"User-Agent": "Mozilla/5.0"}) as client:
        sent, added = await core.probe_workday_sites(
            db, client, budget=args.budget, tenants=tenants,
            dry_run=args.dry_run, canada_only=args.canada_only)
    db.close()
    verb = "would add" if args.dry_run else "added"
    print(f"{sent} probes, {verb} {added} hidden boards")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--budget", type=int, default=2000, help="max probes this run")
    ap.add_argument("--tenants", help="comma-separated tenant ids, e.g. bmo,cibc")
    ap.add_argument("--canada-only", action="store_true", help="only tenants with Canadian postings")
    ap.add_argument("--dry-run", action="store_true", help="print finds, write nothing")
    asyncio.run(main(ap.parse_args()))
