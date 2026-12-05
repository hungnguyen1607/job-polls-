"""Probe every Workday company we poll for hidden boards (Campus, Privileged, early careers…).

The discover pass already does a slice of this every 30 minutes (WD_SITE_PROBES_PER_PASS);
this runs a bigger batch now, or a dry run for a few tenants.

    .venv/bin/python scripts/probe_workday_sites.py --dry-run --tenants bmo,cibc,rbc,sunlife
    .venv/bin/python scripts/probe_workday_sites.py --canada-only --budget 2000
    .venv/bin/python scripts/probe_workday_sites.py --budget 5000

Now a shim for: probe_hidden_boards.py --ats workday (which also covers Avature and Oracle).
"""
from __future__ import annotations

import subprocess
import sys
from pathlib import Path

if __name__ == "__main__":
    script = Path(__file__).resolve().parent / "probe_hidden_boards.py"
    sys.exit(subprocess.call([sys.executable, str(script), "--ats", "workday", *sys.argv[1:]]))
