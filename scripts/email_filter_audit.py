#!/usr/bin/env python3
"""Read-only audit comparing old vs new email_tracker filters across all read_uids.

Does not modify applications/tracker.sqlite or any Gmail message flags (uses readonly=True
and BODY.PEEK[]). Prints:
  1. Emails now kept that the old filter dropped.
  2. Emails now dropped that the old filter kept (with reason).
  3. Senders matched by each token in the old IGNORE_FROM regex.
  4. Note on applications/sync_email.py (separate xlsx sync script).
"""
from __future__ import annotations

import email
import imaplib
import re
import sqlite3
import sys
import time
from collections import defaultdict
from email.utils import parseaddr
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from scripts import email_tracker as et  # noqa: E402

OLD_IGNORE_TOKENS = (
    "hackwestern", r"mlh\.io", "devpost", "substack", r"medium\.com", "wellfound", "joinrunway",
    r"jobalerts\.com", "job-alerts", "jobs-listings", "glassdoor", r"indeed\.com", "ziprecruiter",
    "redditmail", "beehiiv", "arjaythedev", "quora", "youtube", "webull", "nepasrepondre", "e-sin",
)
OLD_IGNORE_FROM = re.compile("|".join(OLD_IGNORE_TOKENS), re.I)
OLD_TOKEN_RES = [(tok, re.compile(tok, re.I)) for tok in OLD_IGNORE_TOKENS]
OLD_IGNORE_SUBJECT = re.compile(
    r"hackathon|new jobs:|jobs for you|posted a role|recommended jobs|"
    r"job alert|newsletter|digest|webinar|"
    r"verification code|otp code|one-time code|"
    r"careers account|options trading|demande re[cç]ue|"
    r"employer brand survey|brand survey",
    re.I,
)


def old_keep(msg: email.message.Message) -> bool:
    sender, subject = et._hdr(msg, "From"), et._hdr(msg, "Subject")
    _, from_addr = parseaddr(sender)
    me = et._my_email()
    if (me and from_addr.lower() == me) or OLD_IGNORE_FROM.search(sender) or OLD_IGNORE_SUBJECT.search(subject):
        return False
    body = et._body_text(msg)
    status = et.classify(subject, body)
    if not status:
        return False
    company = et.company_of(sender, subject, body)
    if not company or et.JUNK_COMPANY.search(company):
        return False
    return True


def _make_mem_db() -> sqlite3.Connection:
    mem = sqlite3.connect(":memory:")
    mem.execute("""CREATE TABLE emails (uid INTEGER PRIMARY KEY, date TEXT, sender TEXT,
                   subject TEXT, company TEXT, role TEXT, status TEXT, snippet TEXT)""")
    mem.execute("CREATE TABLE overrides (key TEXT PRIMARY KEY, status TEXT)")
    mem.execute("CREATE TABLE state (k TEXT PRIMARY KEY, v TEXT)")
    mem.execute("CREATE TABLE read_uids (uid INTEGER PRIMARY KEY)")
    mem.execute("""CREATE TABLE skipped (uid INTEGER PRIMARY KEY, date TEXT, sender TEXT,
                   subject TEXT, reason TEXT)""")
    return mem


def main() -> None:
    ro_db = sqlite3.connect(f"file:{et.DB_PATH}?mode=ro", uri=True)
    uids = [u for (u,) in ro_db.execute("SELECT uid FROM read_uids ORDER BY uid")]
    ro_db.close()

    mem = _make_mem_db()
    now_kept_was_dropped: list[tuple[int, str, str, str, str]] = []
    now_dropped_was_kept: list[tuple[int, str, str, str, str, str]] = []
    token_senders: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))

    imap = et._imap()
    imap.select('"[Gmail]/All Mail"', readonly=True)
    fetched_count = 0
    try:
        for i in range(0, len(uids), 40):
            chunk = uids[i:i + 40]
            data = None
            for _attempt in range(3):
                try:
                    typ, data = imap.uid("FETCH", ",".join(map(str, chunk)), "(UID BODY.PEEK[])")
                    if typ == "OK" and data:
                        break
                except (imaplib.IMAP4.error, OSError):
                    pass
                try:
                    imap.logout()
                except (imaplib.IMAP4.error, OSError):
                    pass
                time.sleep(2)
                try:
                    imap = et._imap()
                    imap.select('"[Gmail]/All Mail"', readonly=True)
                except (imaplib.IMAP4.error, OSError):
                    continue
            else:
                continue

            if i and i % 400 == 0:
                try:
                    imap.noop()
                except (imaplib.IMAP4.error, OSError):
                    pass
                print(f"audit progress: {min(i, len(uids))}/{len(uids)} UIDs inspected...", file=sys.stderr, flush=True)

            for item in data:
                if not isinstance(item, tuple) or not item[1]:
                    continue
                m = re.search(rb"UID (\d+)", item[0])
                if not m:
                    continue
                uid = int(m.group(1))
                fetched_count += 1
                msg = email.message_from_bytes(item[1])
                sender, subject = et._hdr(msg, "From"), et._hdr(msg, "Subject")

                for tok, rx in OLD_TOKEN_RES:
                    if rx.search(sender):
                        token_senders[tok][sender[:120]] += 1

                was_kept = old_keep(msg)
                is_kept = et._ingest_message(mem, uid, msg)

                if is_kept and not was_kept:
                    company, status = mem.execute(
                        "SELECT company, status FROM emails WHERE uid=?", (uid,)
                    ).fetchone()
                    now_kept_was_dropped.append((uid, status, company, subject[:100], sender[:100]))
                elif was_kept and not is_kept:
                    body = et._body_text(msg)
                    old_status = et.classify(subject, body) or "?"
                    old_company = et.company_of(sender, subject, body)
                    skip_row = mem.execute("SELECT reason FROM skipped WHERE uid=?", (uid,)).fetchone()
                    reason = skip_row[0] if skip_row else (
                        "job alert / newsletter" if et._is_alert(subject, body) else "other"
                    )
                    now_dropped_was_kept.append((uid, old_status, old_company, reason, subject[:100], sender[:100]))
    finally:
        try:
            imap.logout()
        except (imaplib.IMAP4.error, OSError):
            pass
        mem.close()

    print(f"=== AUDIT SUMMARY ({fetched_count}/{len(uids)} read_uids fetched read-only) ===\n")

    print(f"1. NOW KEPT, WAS DROPPED ({len(now_kept_was_dropped)}):")
    for uid, status, company, subject, sender in now_kept_was_dropped:
        print(f"  UID {uid:<6} [{status:<13}] {company:<24} | {subject}  <{sender}>")

    print(f"\n2. NOW DROPPED, WAS KEPT ({len(now_dropped_was_kept)}):")
    for uid, status, company, reason, subject, sender in now_dropped_was_kept:
        print(f"  UID {uid:<6} [{status:<13}] {company:<24} ({reason}) | {subject}  <{sender}>")

    print("\n3. OLD IGNORE_FROM TOKEN MATCHES BY SENDER:")
    for tok in OLD_IGNORE_TOKENS:
        matches = token_senders.get(tok, {})
        total = sum(matches.values())
        print(f"  [{tok}] ({total} emails across {len(matches)} sender strings)")
        for s, cnt in sorted(matches.items(), key=lambda x: (-x[1], x[0]))[:10]:
            print(f"      {cnt:4d}x  {s}")

    print(
        "\n4. NOTE ON applications/sync_email.py:\n"
        "  Separate older parser run every 30 min via systemd application-email-sync.timer -> applications.xlsx.\n"
        "  Its NOISE_SENDER_RE does not contain 'nepasrepondre' and already special-cases 'indeed apply' via PLATFORM_NAME_RE.\n"
        "  Left untouched per scope."
    )


if __name__ == "__main__":
    main()
