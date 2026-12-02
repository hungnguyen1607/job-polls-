import csv
import sqlite3
from datetime import UTC, datetime, timedelta

import httpx
import pytest

from scripts import internship_core as core

API = "https://{t}.wd5.myworkdayjobs.com/wday/cxs/{t}/{s}/jobs"


@pytest.fixture
def env(tmp_path, monkeypatch):
    (tmp_path / "ats-companies").mkdir()
    csv_path = tmp_path / "ats-companies" / "workday.csv"
    with csv_path.open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["name", "slug", "url"])
        w.writerow(["Acme", "acme/External", "https://acme.wd5.myworkdayjobs.com/External"])
        w.writerow(["BMO (Privileged)", "bmo/Privileged", "https://bmo.wd5.myworkdayjobs.com/Privileged"])
    monkeypatch.setattr(core, "REPO", tmp_path)
    monkeypatch.setattr(core, "WATCH_LOG", tmp_path / "watch.log")
    monkeypatch.setattr(core, "WD_SITE_GAP", 0)
    monkeypatch.setattr(core, "_log_discovered", lambda row: None)
    monkeypatch.setattr(core, "_is_ca_software_company", lambda name: False)
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE postings (url TEXT, location TEXT, title TEXT)")
    core._discover_tables(db)
    return tmp_path, csv_path, db


def _read_csv_rows(csv_path):
    with csv_path.open(newline="", encoding="utf-8") as fh:
        return list(csv.reader(fh))


async def test_found_and_added(env, httpx_mock):
    _, csv_path, db = env
    httpx_mock.add_response(
        method="POST",
        url=API.format(t="acme", s="Campus"),
        json={"total": 3, "jobPostings": [{"externalPath": "/job/x"}]},
    )
    httpx_mock.add_response(
        method="POST",
        url=API.format(t="acme", s="External"),
        json={"total": 9, "jobPostings": [{"externalPath": "/job/y"}]},
    )
    httpx_mock.add_response(
        method="POST", status_code=404, json={"errorCode": "S21"}, is_reusable=True, is_optional=True
    )

    async with httpx.AsyncClient() as client:
        sent, added = await core.probe_workday_sites(db, client, tenants=["acme"], budget=100)

    assert added == 1
    rows = _read_csv_rows(csv_path)
    assert ["Acme (Campus)", "acme/Campus", "https://acme.wd5.myworkdayjobs.com/Campus"] in rows
    val = db.execute("SELECT v FROM discover_state WHERE k='wdsite:acme/campus'").fetchone()
    assert val is not None and val[0].startswith("found|")


async def test_missing(env, httpx_mock):
    _, csv_path, db = env
    before = _read_csv_rows(csv_path)
    httpx_mock.add_response(
        method="POST", status_code=404, json={"errorCode": "S21"}, is_reusable=True, is_optional=True
    )

    async with httpx.AsyncClient() as client:
        sent, added = await core.probe_workday_sites(db, client, tenants=["acme"], budget=100)

    assert added == 0
    assert _read_csv_rows(csv_path) == before
    val = db.execute("SELECT v FROM discover_state WHERE k='wdsite:acme/campus'").fetchone()
    assert val is not None and val[0].startswith("missing|")


async def test_throttled(env, httpx_mock):
    _, csv_path, db = env
    before = _read_csv_rows(csv_path)
    httpx_mock.add_response(method="POST", url=API.format(t="acme", s="Campus"), status_code=429)
    httpx_mock.add_response(
        method="POST", status_code=404, json={"errorCode": "S21"}, is_reusable=True, is_optional=True
    )

    async with httpx.AsyncClient() as client:
        sent, added = await core.probe_workday_sites(db, client, tenants=["acme"], budget=100)

    assert added == 0
    assert _read_csv_rows(csv_path) == before
    val = db.execute("SELECT v FROM discover_state WHERE k='wdsite:acme/campus'").fetchone()
    assert val is None


async def test_known_skip(env, httpx_mock):
    _, _, db = env
    httpx_mock.add_response(
        method="POST", status_code=404, json={"errorCode": "S21"}, is_reusable=True, is_optional=True
    )

    async with httpx.AsyncClient() as client:
        await core.probe_workday_sites(db, client, tenants=["bmo"], budget=100)

    urls = [str(r.url) for r in httpx_mock.get_requests()]
    assert API.format(t="bmo", s="Privileged") not in urls
    assert all("/bmo/privileged/jobs" not in u.lower() for u in urls)


async def test_recheck_window(env, httpx_mock):
    _, _, db = env
    httpx_mock.add_response(
        method="POST", status_code=404, json={"errorCode": "S21"}, is_reusable=True, is_optional=True
    )

    now_iso = datetime.now(UTC).isoformat(timespec="seconds")
    with db:
        db.execute("INSERT OR REPLACE INTO discover_state VALUES (?, ?)", ("wdsite:acme/campus", f"missing|{now_iso}"))

    async with httpx.AsyncClient() as client:
        await core.probe_workday_sites(db, client, tenants=["acme"], budget=100)

    urls_recent = [str(r.url) for r in httpx_mock.get_requests()]
    assert API.format(t="acme", s="Campus") not in urls_recent

    old_iso = (datetime.now(UTC) - timedelta(days=31)).isoformat(timespec="seconds")
    with db:
        db.execute("DELETE FROM discover_state")
        db.execute("INSERT INTO discover_state VALUES (?, ?)", ("wdsite:acme/campus", f"missing|{old_iso}"))

    async with httpx.AsyncClient() as client:
        await core.probe_workday_sites(db, client, tenants=["acme"], budget=100)

    urls_all = [str(r.url) for r in httpx_mock.get_requests()]
    assert API.format(t="acme", s="Campus") in urls_all


async def test_budget(env, httpx_mock):
    _, _, db = env
    httpx_mock.add_response(
        method="POST", status_code=404, json={"errorCode": "S21"}, is_reusable=True, is_optional=True
    )

    async with httpx.AsyncClient() as client:
        sent, added = await core.probe_workday_sites(db, client, tenants=["acme"], budget=5)

    assert sent == 5
    assert added == 0
    assert len(httpx_mock.get_requests()) == 5


async def test_alias(env, httpx_mock):
    _, csv_path, db = env
    before = _read_csv_rows(csv_path)
    same_payload = {"total": 9, "jobPostings": [{"externalPath": "/job/same"}]}
    httpx_mock.add_response(method="POST", url=API.format(t="acme", s="Campus"), json=same_payload)
    httpx_mock.add_response(method="POST", url=API.format(t="acme", s="External"), json=same_payload)
    httpx_mock.add_response(
        method="POST", status_code=404, json={"errorCode": "S21"}, is_reusable=True, is_optional=True
    )

    async with httpx.AsyncClient() as client:
        sent, added = await core.probe_workday_sites(db, client, tenants=["acme"], budget=100)

    assert added == 0
    assert _read_csv_rows(csv_path) == before
    val = db.execute("SELECT v FROM discover_state WHERE k='wdsite:acme/campus'").fetchone()
    assert val is not None and val[0].startswith("alias|")


def test_deny_list():
    acme_cands = core._wd_candidates("acme", set())
    assert acme_cands
    assert all(not core.WD_SITE_DENY.search(s) for s in acme_cands)
    assert all(not core.WD_SITE_DENY.search(core._wd_site_core("acme", s)) for s in acme_cands)

    internal_cands = core._wd_candidates("internalco", set())
    assert "Campus" in internal_cands
    assert "internalco_campus" in internal_cands
    assert all(not core.WD_SITE_DENY.search(core._wd_site_core("internalco", s)) for s in internal_cands)
    # A site whose core after tenant IS staff-only gets filtered out.
    assert core.WD_SITE_DENY.search(core._wd_site_core("internalco", "internalco_internal"))


def test_labels():
    assert core._wd_site_label("rbc", "rbcearlytalent1") == "Early Careers"
    assert core._wd_site_label("bmo", "Privileged") == "Privileged"
    assert core._wd_site_label("x", "Campus_Careers") == "Campus"
    assert core._wd_site_label("privateco", "privateco_campus") == "Campus"


def test_suffix_regex():
    from scripts import view_local

    assert core.outreach_company_name("CIBC (Early Careers)") == "CIBC"
    assert core.outreach_company_name("Acme (Private)") == "Acme"
    assert core.outreach_company_name("BMO (Privileged)") == "BMO"
    assert view_local._canon_company("CIBC (Early Careers)") == "CIBC"
    assert view_local._canon_company("Acme (Private)") == "Acme"
    assert view_local._canon_company("Acme (Co-op)") == "Acme"


def test_notify_hidden_boards(tmp_path, monkeypatch):
    from scripts import health_check

    log_csv = tmp_path / "discover_log.csv"
    with log_csv.open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["found_at", "company", "linkedin", "seen_via", "result", "ats", "slug_or_url"])
        w.writerow(["2026-12-01T00:00:00+00:00", "BMO (Privileged)", "", "workday site probe",
                    "hidden board added (CA)", "workday", "https://bmo.wd3.myworkdayjobs.com/Privileged"])
    pushed = []
    monkeypatch.setattr(health_check, "DISCOVER_LOG", log_csv)
    monkeypatch.setattr(health_check, "push", lambda title, body, **kw: pushed.append((title, body, kw)))

    state = {}
    assert health_check.notify_hidden_boards(state) == 0
    assert state["hidden_boards_baseline"] is True
    assert pushed == []

    with log_csv.open("a", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["2026-12-01T01:00:00+00:00", "CIBC (Early Careers)", "", "workday site probe",
                    "hidden board added (CA)", "workday", "https://cibc.wd3.myworkdayjobs.com/early_careers"])
        w.writerow(["2026-12-01T01:00:00+00:00", "USCo (Campus)", "", "workday site probe",
                    "hidden board added", "workday", "https://usco.wd5.myworkdayjobs.com/Campus"])
    assert health_check.notify_hidden_boards(state) == 1
    assert len(pushed) == 1
    assert "CIBC (Early Careers)" in pushed[0][0]


async def test_dry_run(env, httpx_mock):
    _, csv_path, db = env
    before = _read_csv_rows(csv_path)
    httpx_mock.add_response(
        method="POST",
        url=API.format(t="acme", s="Campus"),
        json={"total": 3, "jobPostings": [{"externalPath": "/job/x"}]},
    )
    httpx_mock.add_response(
        method="POST",
        url=API.format(t="acme", s="External"),
        json={"total": 9, "jobPostings": [{"externalPath": "/job/y"}]},
    )
    httpx_mock.add_response(
        method="POST", status_code=404, json={"errorCode": "S21"}, is_reusable=True, is_optional=True
    )

    async with httpx.AsyncClient() as client:
        sent, added = await core.probe_workday_sites(
            db, client, tenants=["acme"], budget=100, dry_run=True
        )

    assert added == 1
    assert _read_csv_rows(csv_path) == before
    rows = db.execute("SELECT k FROM discover_state WHERE k LIKE 'wdsite:%'").fetchall()
    assert rows == []
