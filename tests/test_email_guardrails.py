from __future__ import annotations

from email.message import EmailMessage

import pytest

from scripts import email_tracker as et


def _msg(sender: str, subject: str, body: str, date: str = "Tue, 01 Dec 2026 12:00:00 +0000") -> EmailMessage:
    m = EmailMessage()
    m["From"] = sender
    m["To"] = "me@example.com"
    m["Subject"] = subject
    m["Date"] = date
    m.set_content(body)
    return m


@pytest.fixture
def db(tmp_path, monkeypatch):
    monkeypatch.setattr(et, "APP_DIR", tmp_path)
    monkeypatch.setattr(et, "DB_PATH", tmp_path / "tracker.sqlite")
    monkeypatch.setattr(et, "_MY_EMAIL", "me@example.com")
    conn = et.connect_db()
    yield conn
    conn.close()


def test_canada_life_rejection_kept(db):
    msg = _msg(
        "People Zone Ma Zone <PeopleZone-DoNotReply-MaZone-NePasRepondre@PeopleZone.CanadaLife.com>",
        "Canada Life - Thank you for your interest",
        "Dear Hung, Thank you for your recent application for Software Developer (Student Position) (7149). "
        "Unfortunately, we will not be proceeding with your application for this role.",
    )
    assert et._ingest_message(db, 3934, msg) is True
    row = db.execute("SELECT company, status FROM emails WHERE uid=3934").fetchone()
    assert row == ("Canada Life", "Rejected")


def test_canada_life_job_alert_dropped_and_not_skipped(db):
    msg = _msg(
        "careers-canada-life@noreply12.jobs2web.com",
        "New jobs posted from jobs.canadalife.com",
        "You are receiving this email because you joined the The Canada Life Assurance Company Talent "
        "Community … Your Job Alert matched the following jobs",
    )
    assert et._ingest_message(db, 100, msg) is False
    assert db.execute("SELECT 1 FROM emails WHERE uid=100").fetchone() is None
    assert db.execute("SELECT 1 FROM skipped WHERE uid=100").fetchone() is None


def test_blocked_domain_logged_to_skipped(db):
    msg = _msg(
        "digest@substack.com",
        "Your application tips",
        "Here are tips for your software engineering internship application.",
    )
    assert et._ingest_message(db, 101, msg) is False
    assert db.execute("SELECT 1 FROM emails WHERE uid=101").fetchone() is None
    row = db.execute("SELECT reason FROM skipped WHERE uid=101").fetchone()
    assert row == ("blocked domain substack.com",)


def test_subdomain_of_blocked_domain_blocked(db):
    msg = _msg(
        "x@mail.medium.com",
        "Your application story",
        "Thank you for applying these engineering lessons.",
    )
    assert et._ingest_message(db, 102, msg) is False
    row = db.execute("SELECT reason FROM skipped WHERE uid=102").fetchone()
    assert row == ("blocked domain medium.com",)


@pytest.mark.parametrize("sender", ["hr@mediumrare.com", "noreply@notmedium.com.example"])
def test_lookalike_domain_not_blocked(db, sender):
    msg = _msg(
        sender,
        "Thank you for applying to Medium Rare",
        "We have received your application for Software Intern at Medium Rare.",
    )
    assert et._ingest_message(db, 103, msg) is True
    row = db.execute("SELECT company, status FROM emails WHERE uid=103").fetchone()
    assert row == ("Medium Rare", "Applied")


def test_alert_wording_beaten_by_real_application(db):
    msg = _msg(
        "careers@acme.com",
        "Job alert: thank you for your application to Acme",
        "We have received your application for Software Intern.",
    )
    assert et._ingest_message(db, 104, msg) is True
    row = db.execute("SELECT company, status FROM emails WHERE uid=104").fetchone()
    assert row == ("Acme", "Applied")


def test_bad_company_logged_to_skipped(db, monkeypatch):
    monkeypatch.setattr(et, "company_of", lambda sender, subject, body="": "Unknown")
    msg = _msg(
        "noreply@someats.com",
        "Thank you for applying!",
        "We have received your application for Software Intern.",
    )
    assert et._ingest_message(db, 105, msg) is False
    row = db.execute("SELECT reason FROM skipped WHERE uid=105").fetchone()
    assert row is not None and row[0].startswith("bad company")


def test_storing_email_clears_skipped_row(db):
    db.execute(
        "INSERT INTO skipped VALUES (?,?,?,?,?)",
        (7, "2026-12-01T00:00:00+00:00", "hr@acme.com", "Old skip", "no status matched"),
    )
    msg = _msg(
        "hr@acme.com",
        "Thank you for applying to Acme!",
        "We have received your application for Software Engineer Intern.",
    )
    assert et._ingest_message(db, 7, msg) is True
    assert db.execute("SELECT 1 FROM skipped WHERE uid=7").fetchone() is None
    assert db.execute("SELECT 1 FROM emails WHERE uid=7").fetchone() is not None


def test_own_email_ignored_and_not_logged(db):
    msg = _msg(
        "Hung <me@example.com>",
        "Thank you for applying to Acme",
        "We have received your application for Software Intern.",
    )
    assert et._ingest_message(db, 106, msg) is False
    assert db.execute("SELECT 1 FROM emails WHERE uid=106").fetchone() is None
    assert db.execute("SELECT 1 FROM skipped WHERE uid=106").fetchone() is None


def test_greenhouse_receipt_preserved(db):
    msg = _msg(
        "Databricks Recruiting <no-reply@us.greenhouse-mail.io>",
        "Thank you for applying to Databricks!",
        "Thank you for applying to Databricks! We have received your application for Software Engineering Intern.",
    )
    assert et._ingest_message(db, 107, msg) is True
    row = db.execute("SELECT company, status FROM emails WHERE uid=107").fetchone()
    assert row == ("Databricks", "Applied")


def test_non_app_subjects_not_overridden_by_my_application(db):
    # Audit findings: hackathon, digest, employer brand survey, and Service Canada eSIN
    # contain "your application" / "application received" in the body/subject, and must still drop.
    cases = [
        (201, "team@somehackathon.org", "Your Hackathon Application", "We received your application for the hackathon."),
        (202, "altera@myworkday.com", "Workday Inbox - Your Daily Digest", "Your application has been received."),
        (203, "no-reply@ashbyhq.com", "We value your insight: TELUS Digital employer brand survey",
         "Thank you for your recent application to TELUS Digital."),
        (204, "NASe-Public.NePasRepondre-eSIN-Public.NoReply@ServiceCanada.gc.ca",
         "Demande reçue - Application received", "Your application has been received."),
    ]
    for uid, sender, subj, body in cases:
        assert et._ingest_message(db, uid, _msg(sender, subj, body)) is False
        assert db.execute("SELECT 1 FROM emails WHERE uid=?", (uid,)).fetchone() is None
