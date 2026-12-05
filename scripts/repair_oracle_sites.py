"""One-time repair for Oracle rows whose URL names a site instead of giving its number.

ats-companies/oracle.csv has rows like …/sites/Ford-Model-e or …/sites/TForceFreight. Oracle's
REST API only takes site numbers (CX_5001); given a name it silently returns the tenant's default
site, so those rows polled the wrong board. The CandidateExperience page itself says the real
number (siteNumber=CX_5001). This rewrites each such URL to …/sites/CX_n and drops a row when that
number is already listed for the same host. Each line keeps its own line ending (the file mixes
CRLF and LF). OracleScraper also resolves names at poll time now; this just saves that request.

    .venv/bin/python scripts/repair_oracle_sites.py            # dry run: print what would change
    .venv/bin/python scripts/repair_oracle_sites.py --write
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import io
import sys
from pathlib import Path

import httpx

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO))
from ats_scrapers.scrapers.oracle import (  # noqa: E402
    _SITE_NUMBER_OK,
    _normalize_oracle_target,
    _site_number_from_page,
)

CSV_PATH = REPO / "ats-companies" / "oracle.csv"


def parse_line(line: bytes) -> list[str]:
    return next(csv.reader(io.StringIO(line.decode("utf-8"))), [])


async def resolve(client: httpx.AsyncClient, sem: asyncio.Semaphore, root: str, site: str) -> str | None:
    async with sem:
        try:
            r = await client.get(f"{root}/hcmUI/CandidateExperience/en/sites/{site}")
        except httpx.HTTPError:
            return None
        finally:
            await asyncio.sleep(0.25)
    return _site_number_from_page(r.text) if r.status_code == 200 else None


async def main(write: bool) -> None:
    lines = CSV_PATH.read_bytes().splitlines(keepends=True)
    header = parse_line(lines[0])
    url_i = header.index("url")
    taken: set[tuple[str, str]] = set()
    named: list[tuple[int, str, str, str]] = []  # (line index, root, site name, url)
    for i, line in enumerate(lines[1:], start=1):
        row = parse_line(line)
        if len(row) <= url_i or not row[url_i].strip().startswith("http"):
            continue
        url = row[url_i].strip()
        root, site = _normalize_oracle_target(url)
        if _SITE_NUMBER_OK.fullmatch(site):
            taken.add((root.lower(), site.lower()))
        else:
            named.append((i, root, site, url))
    print(f"{len(named)} rows name a site instead of giving its number")
    sem = asyncio.Semaphore(4)
    async with httpx.AsyncClient(follow_redirects=True, timeout=30,
                                 headers={"User-Agent": "Mozilla/5.0", "Accept": "text/html"}) as client:
        nums = await asyncio.gather(*(resolve(client, sem, root, site) for _, root, site, _ in named))
    drop: set[int] = set()
    fixed = unresolved = 0
    for (i, root, site, url), num in zip(named, nums):
        name = (parse_line(lines[i]) or ["?"])[0]
        if not num:
            unresolved += 1
            print(f"unresolved  {name}: {url}")
            continue
        key = (root.lower(), num.lower())
        if key in taken:
            drop.add(i)
            print(f"duplicate   {name}: {site} is {num}, already listed -> drop row")
            continue
        taken.add(key)
        new_url = f"{root}/hcmUI/CandidateExperience/en/sites/{num}"
        lines[i] = lines[i].replace(url.encode("utf-8"), new_url.encode("utf-8"))
        fixed += 1
        print(f"fixed       {name}: {site} -> {num}")
    print(f"{fixed} fixed, {len(drop)} duplicates dropped, {unresolved} left as is")
    if write:
        CSV_PATH.write_bytes(b"".join(line for i, line in enumerate(lines) if i not in drop))
        print(f"wrote {CSV_PATH}")
    else:
        print("dry run: rerun with --write to apply")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--write", action="store_true", help="apply the changes (default: dry run)")
    asyncio.run(main(ap.parse_args().write))
