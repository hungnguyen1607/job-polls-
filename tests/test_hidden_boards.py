import csv
import re
import sqlite3

import httpx
import pytest

from scripts import internship_core as core

AV_HOST = "bloomberg.avature.net"
OR_ROOT = "https://acme.fa.ocs.oraclecloud.com"


@pytest.fixture
def env(tmp_path, monkeypatch):
    (tmp_path / "ats-companies").mkdir()
    av = tmp_path / "ats-companies" / "avature.csv"
    with av.open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["name", "slug", "url"])
        w.writerow(["Bloomberg", "bloomberg", f"https://{AV_HOST}/careers/SearchJobs"])
    orc = tmp_path / "ats-companies" / "oracle.csv"
    with orc.open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["name", "slug", "url"])
        w.writerow(["Allegheny College", "acme", f"{OR_ROOT}/hcmUI/CandidateExperience/en/sites/CX_1"])
    wd = tmp_path / "ats-companies" / "workday.csv"
    with wd.open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["name", "slug", "url"])
        w.writerow(["BMO", "bmo/External", "https://bmo.wd3.myworkdayjobs.com/External"])
        w.writerow(["Acme", "acme/External", "https://acme.wd5.myworkdayjobs.com/External"])
    logged = []
    monkeypatch.setattr(core, "REPO", tmp_path)
    monkeypatch.setattr(core, "WATCH_LOG", tmp_path / "watch.log")
    monkeypatch.setattr(core, "HB_GAP", 0)
    monkeypatch.setattr(core, "WD_SITE_GAP", 0)
    monkeypatch.setattr(core, "CC_GAP", 0)
    monkeypatch.setattr(core, "CC_RETRIES", 0)
    monkeypatch.setattr(core, "_log_discovered", lambda row: logged.append(row))
    monkeypatch.setattr(core, "_is_ca_software_company", lambda name: False)
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE postings (url TEXT, location TEXT, title TEXT)")
    core._discover_tables(db)
    return {"av": av, "or": orc, "wd": wd, "db": db, "logged": logged}


def _rows(path):
    with path.open(newline="", encoding="utf-8") as fh:
        return list(csv.reader(fh))


def _jobs_html(*ids):
    links = "".join(f'<article><a href="/careers/JobDetail/Job-{i}/{i}">Job {i}</a></article>' for i in ids)
    return f"<html><head><title>Search Jobs</title></head><body>{links}</body></html>"


ROBOTS = """User-agent: *
Allow: /$
Allow: /careers
Sitemap: https://bloomberg.avature.net/careers/sitemap_index.xml
Allow: /AIResearchInternship
Allow: /tap
Allow: /docusign
Allow: /hiringmanager
Allow: /portal/15
Sitemap: https://bloomberg.avature.net/campus/sitemap_index.xml
"""

AI_PAGE = ("<html><head><title></title></head><body><h1>Bloomberg AI Research Internship</h1>"
           "<form>Your First Name</form></body></html>")


def avature_router(ai_page=AI_PAGE, campus_ids=("7", "8")):
    def route(request: httpx.Request) -> httpx.Response:
        host, path = request.url.host, request.url.path
        if host == "sso.example.com":
            return httpx.Response(200, text="<title>Log in</title>")
        if path == "/robots.txt":
            return httpx.Response(200, text=ROBOTS)
        if path == "/careers/SearchJobs/":
            return httpx.Response(200, text=_jobs_html("1", "2"))
        if path == "/campus/SearchJobs/":
            return httpx.Response(200, text=_jobs_html(*campus_ids))
        if path == "/AIResearchInternship/SearchJobs/":
            return httpx.Response(301, headers={"Location": f"https://{AV_HOST}/en_US/AIResearchInternship/SearchJobs/"})
        if path == "/AIResearchInternship":
            return httpx.Response(301, headers={"Location": f"https://{AV_HOST}/en_US/AIResearchInternship"})
        if path == "/en_US/AIResearchInternship":
            return httpx.Response(200, text=ai_page)
        if path.startswith("/tap"):
            return httpx.Response(302, headers={"Location": "https://sso.example.com/idp/SSO"})
        return httpx.Response(404, text="not found")
    return route


async def test_avature_finds_board_and_portal(env, httpx_mock):
    httpx_mock.add_callback(avature_router(), is_reusable=True)
    async with httpx.AsyncClient() as client:
        sent, found = await core.probe_avature_portals(env["db"], client, tenants=["bloomberg"])
    assert found == 2
    assert ["Bloomberg (Campus)", f"https://{AV_HOST}/campus", f"https://{AV_HOST}/campus/SearchJobs"] in _rows(env["av"])
    results = {(r[1], r[4], r[6]) for r in env["logged"]}
    assert ("Bloomberg (Internships)", "hidden portal found",
            f"https://{AV_HOST}/en_US/AIResearchInternship") in results
    assert ("Bloomberg (Campus)", "hidden board added", f"https://{AV_HOST}/campus/SearchJobs") in results
    state = dict(env["db"].execute("SELECT k, v FROM discover_state").fetchall())
    assert state[f"avportal:{AV_HOST}/tap"].startswith("login|")
    assert state[f"avportal:{AV_HOST}/airesearchinternship"].startswith("portal|")
    assert f"avrobots:{AV_HOST}" in state
    paths = [r.url.path for r in httpx_mock.get_requests()]
    assert not any("docusign" in p or "hiringmanager" in p or p.startswith("/portal") for p in paths)


async def test_avature_alias_and_recheck(env, httpx_mock):
    httpx_mock.add_callback(avature_router(campus_ids=("1", "2")), is_reusable=True)
    async with httpx.AsyncClient() as client:
        _, found = await core.probe_avature_portals(env["db"], client, tenants=["bloomberg"])
    assert found == 1  # only the AI portal; /campus mirrors /careers
    assert len(_rows(env["av"])) == 2
    state = dict(env["db"].execute("SELECT k, v FROM discover_state").fetchall())
    assert state[f"avportal:{AV_HOST}/campus"].startswith("alias|")
    # Fresh state → a second normal run sends nothing.
    before = len(httpx_mock.get_requests())
    async with httpx.AsyncClient() as client:
        sent, found = await core.probe_avature_portals(env["db"], client, tenants=["bloomberg"])
    assert (sent, found) == (0, 0)
    assert len(httpx_mock.get_requests()) == before


async def test_avature_portal_changed(env, httpx_mock):
    httpx_mock.add_callback(avature_router(), is_reusable=True)
    async with httpx.AsyncClient() as client:
        await core.probe_avature_portals(env["db"], client, tenants=["bloomberg"])
    env["logged"].clear()
    httpx_mock.reset()
    httpx_mock.add_callback(avature_router(ai_page=AI_PAGE.replace("First Name", "Now open for Summer")),
                            is_reusable=True)
    async with httpx.AsyncClient() as client:
        await core.probe_avature_portals(env["db"], client, tenants=["bloomberg"], force=True)
    assert [r[4] for r in env["logged"] if "AIResearch" in r[6]] == ["hidden portal changed"]


async def test_avature_no_robots_falls_back_to_guesses(env, httpx_mock):
    def route(request):
        if request.url.path == "/robots.txt":
            return httpx.Response(200, text="User-agent: *\nDisallow:\n")
        return httpx.Response(404)
    httpx_mock.add_callback(route, is_reusable=True)
    async with httpx.AsyncClient() as client:
        _, found = await core.probe_avature_portals(env["db"], client, tenants=["bloomberg"])
    assert found == 0
    paths = {r.url.path for r in httpx_mock.get_requests()}
    assert "/university/SearchJobs/" in paths
    state = dict(env["db"].execute("SELECT k, v FROM discover_state").fetchall())
    assert state[f"avportal:{AV_HOST}/university"].startswith("missing|")
    assert state[f"avrobots:{AV_HOST}"].startswith("guess|")


async def test_avature_throttled_stores_nothing(env, httpx_mock):
    httpx_mock.add_callback(lambda r: httpx.Response(406), is_reusable=True)
    async with httpx.AsyncClient() as client:
        _, found = await core.probe_avature_portals(env["db"], client, tenants=["bloomberg"])
    assert found == 0
    assert env["db"].execute("SELECT COUNT(*) FROM discover_state").fetchone()[0] == 0


async def test_avature_dry_run_writes_nothing(env, httpx_mock):
    httpx_mock.add_callback(avature_router(), is_reusable=True)
    before = _rows(env["av"])
    async with httpx.AsyncClient() as client:
        _, found = await core.probe_avature_portals(env["db"], client, tenants=["bloomberg"], dry_run=True)
    assert found == 2
    assert _rows(env["av"]) == before
    assert env["logged"] == []
    assert env["db"].execute("SELECT COUNT(*) FROM discover_state").fetchone()[0] == 0


SIGS = {"CX_ZZZ_NOSUCHSITE": (47, "a"), "CX_1": (20, "b"), "CX_2": (27, "c"), "CX_4": (47, "a")}


def oracle_router(sites_status=200, sigs=SIGS):
    def route(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/recruitingCESites"):
            if sites_status != 200:
                return httpx.Response(sites_status)
            return httpx.Response(200, json={"items": [
                {"SiteNumber": "CX_1", "SiteName": "Allegheny College", "SiteCode": "Allegheny_College"},
                {"SiteNumber": "CX_2", "SiteName": "Allegheny College", "SiteCode": "Allegheny_College_Student"},
                {"SiteNumber": "CX_3", "SiteName": "Internal", "SiteCode": "INTERNAL_SITE"},
                {"SiteNumber": "CX_4", "SiteName": "Mirror", "SiteCode": "Mirror"},
            ]})
        if path.endswith("/recruitingCEJobRequisitions"):
            site = re.search(r"siteNumber=([^,]+)", request.url.params["finder"])[1]
            total, first = sigs.get(site, sigs["CX_ZZZ_NOSUCHSITE"])
            return httpx.Response(200, json={"items": [{"TotalJobsCount": total,
                                                        "requisitionList": [{"Id": first}]}]})
        return httpx.Response(404)
    return route


async def test_oracle_adds_listed_site(env, httpx_mock):
    httpx_mock.add_callback(oracle_router(), is_reusable=True)
    async with httpx.AsyncClient() as client:
        _, found = await core.probe_oracle_sites(env["db"], client, tenants=["acme"])
    assert found == 1
    url = f"{OR_ROOT}/hcmUI/CandidateExperience/en/sites/CX_2"
    assert ["Allegheny College (Students)", url, url] in _rows(env["or"])
    state = dict(env["db"].execute("SELECT k, v FROM discover_state").fetchall())
    host = "acme.fa.ocs.oraclecloud.com"
    assert state[f"orsite:{host}/cx_4"].startswith("alias|")
    assert f"orsite:{host}/cx_3" not in state  # denied, never requested
    finders = [r.url.params.get("finder", "") for r in httpx_mock.get_requests()]
    assert not any("siteNumber=CX_3," in f for f in finders)


async def test_oracle_guess_fallback(env, httpx_mock):
    httpx_mock.add_callback(oracle_router(sites_status=404, sigs={"CX_ZZZ_NOSUCHSITE": (47, "a"),
                                                                  "CX_1": (20, "b")}), is_reusable=True)
    async with httpx.AsyncClient() as client:
        _, found = await core.probe_oracle_sites(env["db"], client, tenants=["acme"])
    assert found == 0  # every guess answered with the fallback → alias
    finders = [r.url.params.get("finder", "") for r in httpx_mock.get_requests()]
    assert any("siteNumber=CX_2," in f for f in finders)


def test_learned_workday_names(tmp_path):
    p = tmp_path / "workday.csv"
    with p.open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["name", "slug", "url"])
        for t in ("aaa", "bbb"):
            w.writerow([t, f"{t}/campus", f"https://{t}.wd5.myworkdayjobs.com/campus"])
            w.writerow([t, f"{t}/{t}earlycareers", f"https://{t}.wd5.myworkdayjobs.com/{t}earlycareers"])
            w.writerow([t, f"{t}/{t}international", f"https://{t}.wd5.myworkdayjobs.com/{t}international"])
        w.writerow(["ccc", "ccc/OneOffStudentThing", "https://ccc.wd5.myworkdayjobs.com/OneOffStudentThing"])
    names, tpls = core._wd_learned_names(p)
    assert "campus" in names
    assert "{t}earlycareers" in tpls
    assert not any("international" in t for t in tpls)
    assert "OneOffStudentThing" not in names
    cands = core._wd_candidates("zzz", set(), (names, tpls))
    assert "zzzearlycareers" in cands


def test_labels_strip_back_to_company():
    from scripts import view_local
    for portal in ("AIResearchInternship", "Allegheny_College_Student", "tokyohiring", "campus"):
        name = f"Bloomberg ({core._hb_label(portal)})"
        assert core.outreach_company_name(name) == "Bloomberg"
        assert view_local._canon_company(name) == "Bloomberg"


def test_notify_hidden_portal(tmp_path, monkeypatch):
    from scripts import health_check
    log_csv = tmp_path / "discover_log.csv"
    header = ["found_at", "company", "linkedin", "seen_via", "result", "ats", "slug_or_url"]
    with log_csv.open("w", newline="", encoding="utf-8") as fh:
        csv.writer(fh).writerow(header)
    pushed = []
    monkeypatch.setattr(health_check, "DISCOVER_LOG", log_csv)
    monkeypatch.setattr(health_check, "push", lambda title, body, **kw: pushed.append((title, body)))
    state = {}
    assert health_check.notify_hidden_boards(state) == 0  # baseline
    with log_csv.open("a", newline="", encoding="utf-8") as fh:
        csv.writer(fh).writerow(["2026-12-05T00:00:00+00:00", "Bloomberg (Internships)", "", "hidden board probe",
                                 "hidden portal found (CA)", "avature",
                                 "https://bloomberg.avature.net/en_US/AIResearchInternship"])
    assert health_check.notify_hidden_boards(state) == 1
    assert "Hidden page: Bloomberg (Internships)" in pushed[0][0]
    assert pushed[0][1].startswith("Avature intern/student page")
    assert health_check.notify_hidden_boards(state) == 0  # not pushed twice


CC = "https://index.commoncrawl.org"


def cc_router(fail_second=False):
    def route(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/collinfo.json":
            return httpx.Response(200, json=[{"id": "CC-B", "cdx-api": f"{CC}/CC-B-index"},
                                             {"id": "CC-A", "cdx-api": f"{CC}/CC-A-index"}])
        if request.url.path == "/CC-B-index":
            lines = [
                '{"url": "https://bmo.wd3.myworkdayjobs.com/en-US/Privileged/job/Toronto/SDE-Intern_R1"}',
                '{"url": "https://bmo.wd3.myworkdayjobs.com/External/job/x_R2"}',
                '{"url": "https://bmo.wd3.myworkdayjobs.com/robots.txt"}',
                '{"url": "https://bmo.wd3.myworkdayjobs.com/wday/cxs/bmo/External/jobs"}',
                '{"url": "https://bmo.wd3.myworkdayjobs.com/internal_employees/job/y"}',
            ]
            return httpx.Response(200, text="\n".join(lines))
        if request.url.path == "/CC-A-index":
            return httpx.Response(504) if fail_second else httpx.Response(404, text="No Captures")
        return httpx.Response(404)
    return route


def test_cc_sites_from_urls():
    host = "bmo.wd3.myworkdayjobs.com"
    got = core._cc_sites_from_urls([
        f"https://{host}/en-US/Privileged/job/a", f"https://{host}/fr-CA/Campus",
        f"https://{host}/External/job/b", f"https://{host}/robots.txt",
        f"https://{host}/wday/cxs/bmo/External/jobs", "https://other.wd3.myworkdayjobs.com/Nope",
        f"https://{host}/es/External/job/x", f"https://{host}/job/Toronto/y",
    ], host)
    assert got == {"privileged": "Privileged", "campus": "Campus", "external": "External"}


async def test_archive_stores_new_names(env, httpx_mock):
    httpx_mock.add_callback(cc_router(), is_reusable=True)
    async with httpx.AsyncClient() as client:
        queries, names = await core.mine_archive_workday(env["db"], client, tenants=["bmo"])
    assert (queries, names) == (2, 1)
    state = dict(env["db"].execute("SELECT k, v FROM discover_state").fetchall())
    assert state["ccsite:bmo/privileged"].startswith("Privileged|")
    assert "ccsite:bmo/external" not in state            # already polled
    assert "ccsite:bmo/internal_employees" not in state  # staff-only (WD_SITE_DENY)
    assert state["ccscan:bmo.wd3"].startswith("done|")
    assert core._cc_archived_sites(env["db"]) == {"bmo": ["Privileged"]}


async def test_archive_flaky_snapshot_not_marked_done(env, httpx_mock):
    httpx_mock.add_callback(cc_router(fail_second=True), is_reusable=True)
    async with httpx.AsyncClient() as client:
        _, names = await core.mine_archive_workday(env["db"], client, tenants=["bmo"])
    assert names == 1  # names from the snapshot that answered are kept
    state = dict(env["db"].execute("SELECT k, v FROM discover_state").fetchall())
    assert "ccsite:bmo/privileged" in state
    assert "ccscan:bmo.wd3" not in state  # 1 of 2 answered → redo next run


async def test_archive_dry_run_stores_nothing(env, httpx_mock):
    httpx_mock.add_callback(cc_router(), is_reusable=True)
    async with httpx.AsyncClient() as client:
        _, names = await core.mine_archive_workday(env["db"], client, tenants=["bmo"], dry_run=True)
    assert names == 1
    assert env["db"].execute("SELECT COUNT(*) FROM discover_state").fetchone()[0] == 0


async def test_workday_probe_tries_archived_name_first(env, httpx_mock):
    now = core._hb_now()
    with env["db"]:
        env["db"].execute("INSERT INTO discover_state VALUES (?, ?)",
                          ("ccsite:acme/acme_hidden_2027", f"Acme_Hidden_2027|{now}"))
    api = "https://acme.wd5.myworkdayjobs.com/wday/cxs/acme/{}/jobs"
    httpx_mock.add_response(method="POST", url=api.format("Acme_Hidden_2027"),
                            json={"total": 3, "jobPostings": [{"externalPath": "/job/h"}]})
    httpx_mock.add_response(method="POST", url=api.format("External"),
                            json={"total": 9, "jobPostings": [{"externalPath": "/job/e"}]})
    async with httpx.AsyncClient() as client:
        sent, added = await core.probe_workday_sites(env["db"], client, tenants=["acme"], budget=1)
    assert added == 1
    assert ["Acme (Careers)", "acme/Acme_Hidden_2027",
            "https://acme.wd5.myworkdayjobs.com/Acme_Hidden_2027"] in _rows(env["wd"])


async def test_avature_body_only_intern_words_are_ignored(env, httpx_mock):
    tokyo = ("<html><head><title>Bloomberg L.P.</title></head><body>Explore Career Opportunities at "
             "Bloomberg Tokyo. Eligibility note: open to graduates and students.</body></html>")

    def route(request):
        p = request.url.path
        if p == "/robots.txt":
            return httpx.Response(200, text="User-agent: *\nAllow: /careers\nAllow: /tokyohiring\nAllow: /StudentCareers\n")
        if p == "/tokyohiring":
            return httpx.Response(200, text=tokyo)
        if p == "/StudentCareers":
            return httpx.Response(200, text="<html><head><title>Join us</title></head><body>form</body></html>")
        return httpx.Response(404)
    httpx_mock.add_callback(route, is_reusable=True)
    async with httpx.AsyncClient() as client:
        _, found = await core.probe_avature_portals(env["db"], client, tenants=["bloomberg"])
    state = dict(env["db"].execute("SELECT k, v FROM discover_state").fetchall())
    assert state[f"avportal:{AV_HOST}/tokyohiring"].startswith("other|")
    assert state[f"avportal:{AV_HOST}/studentcareers"].startswith("portal|")  # camel-case name counts
    assert found == 1


def test_oracle_deny_and_names():
    assert core.OR_SITE_DENY.search("DP_We_One_bkp We One bkp")
    assert core.OR_SITE_DENY.search("Contingent Worker Career Site")
    assert not core.OR_SITE_DENY.search("DP World Internship")
    assert not core.OR_SITE_DENY.search("Old Dominion Careers")
    assert core._or_company_name(["Eedu", "WTW External Careers Site"], "eedu.fa.em3.oraclecloud.com") == "WTW"
    assert core._or_company_name(["Ford Global Career Site", "Ford Model-e U.S."], "efds.fa.em5.oraclecloud.com") == "Ford"


async def test_oracle_named_known_site_is_resolved(env, httpx_mock):
    # Our row names the site; the page says it is CX_5001; the listing offers CX_5001 → must NOT be re-added.
    with env["or"].open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["name", "slug", "url"])
        w.writerow(["Ford Global Career Site", "acme", f"{OR_ROOT}/hcmUI/CandidateExperience/en/sites/CX_1"])
        w.writerow(["Ford Model-e U.S.", "acme", f"{OR_ROOT}/hcmUI/CandidateExperience/en/sites/Ford-Model-e"])
    sigs = {"CX_ZZZ_NOSUCHSITE": (870, "a"), "CX_1": (870, "a"), "CX_5001": (613, "m"), "CX_6001": (12, "b"),
            "CX_7001": (613, "m")}

    def route(request):
        p = request.url.path
        if p.endswith("/sites/Ford-Model-e"):
            return httpx.Response(200, text='<link href="/x?siteNumber=CX_5001&size=16x16">')
        if p.endswith("/recruitingCESites"):
            return httpx.Response(200, json={"items": [
                {"SiteNumber": "CX_1", "SiteCode": "FORD_GLOBAL", "SiteName": "Ford Global Career Site"},
                {"SiteNumber": "CX_5001", "SiteCode": "Model-e", "SiteName": "Ford Model-e U.S."},
                {"SiteNumber": "CX_6001", "SiteCode": "Intern", "SiteName": "Ford Intern"},
                {"SiteNumber": "CX_7001", "SiteCode": "Mirror", "SiteName": "Mirror of Model-e"},
            ]})
        if p.endswith("/recruitingCEJobRequisitions"):
            site = re.search(r"siteNumber=([^,]+)", request.url.params["finder"])[1]
            total, first = sigs.get(site, sigs["CX_ZZZ_NOSUCHSITE"])
            return httpx.Response(200, json={"items": [{"TotalJobsCount": total, "requisitionList": [{"Id": first}]}]})
        return httpx.Response(404)
    httpx_mock.add_callback(route, is_reusable=True)
    async with httpx.AsyncClient() as client:
        _, found = await core.probe_oracle_sites(env["db"], client, tenants=["acme"])
    rows = _rows(env["or"])
    urls = [r[2] for r in rows[1:]]
    assert found == 1
    assert f"{OR_ROOT}/hcmUI/CandidateExperience/en/sites/CX_6001" in urls
    assert ["Ford (Internships)", f"{OR_ROOT}/hcmUI/CandidateExperience/en/sites/CX_6001",
            f"{OR_ROOT}/hcmUI/CandidateExperience/en/sites/CX_6001"] in rows
    assert f"{OR_ROOT}/hcmUI/CandidateExperience/en/sites/CX_5001" not in urls  # already polled (by name)
    state = dict(env["db"].execute("SELECT k, v FROM discover_state").fetchall())
    assert state["orsite:acme.fa.ocs.oraclecloud.com/cx_7001"].startswith("alias|")  # mirrors the 2nd known site


def test_site_number_from_page():
    from ats_scrapers.scrapers.oracle import _site_number_from_page
    assert _site_number_from_page('a siteNumber=CX_5001&x siteNumber=CX_5001" siteNumber=CX_1') == "CX_5001"
    assert _site_number_from_page("no number here") is None


async def test_oracle_scraper_resolves_named_site(httpx_mock, monkeypatch):
    from ats_scrapers.scrapers import oracle as oracle_mod
    monkeypatch.setattr(oracle_mod, "_RESOLVED_SITES", {})
    finders = []

    def route(request):
        p = request.url.path
        if p.endswith("/sites/Ford-Model-e"):
            return httpx.Response(200, text='<link href="/x?siteNumber=CX_5001&size=16x16">')
        if p.endswith("/recruitingCEJobRequisitions"):
            finders.append(request.url.params["finder"])
            return httpx.Response(200, json={"items": [{"TotalJobsCount": 1, "requisitionList": [
                {"Id": "9", "Title": "Software Engineering Intern"}]}]})
        return httpx.Response(404)
    httpx_mock.add_callback(route, is_reusable=True)
    scraper = oracle_mod.OracleScraper(f"{OR_ROOT}/hcmUI/CandidateExperience/en/sites/Ford-Model-e",
                                       include_descriptions=False)
    jobs = await scraper.afetch()
    assert len(jobs) == 1
    assert finders and all("siteNumber=CX_5001," in f for f in finders)
