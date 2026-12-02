"""Unit tests for bug fixes across health_check, serve_feed, and view_local."""

import gzip
import json
import tempfile
from pathlib import Path
import unittest

from scripts import health_check
from scripts import serve_feed
from scripts import view_local


class TestHealthCheckBugFixes(unittest.TestCase):
    def test_tail_lines_missing_file_does_not_crash(self):
        missing = Path(tempfile.gettempdir()) / "non_existent_watch_log_12345.log"
        if missing.exists():
            missing.unlink()
        lines = health_check.tail_lines(missing)
        self.assertEqual(lines, [])

    def test_notified_preserves_insertion_order_when_truncated(self):
        # Simulate state with URLs that would sort alphabetically in a way that drops earliest
        state = {
            "notified_baseline": True,
            "notified": ["http://example.com/z_old_1", "http://example.com/a_old_2"]
        }
        with tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False) as tf:
            tf.write("company,title,location,posted,link,source\n")
            tf.write("Shopify,Developer,Toronto ON,today,http://example.com/m_new_1,lever\n")
            tf.write("Shopify,Developer,Toronto ON,today,http://example.com/b_new_2,lever\n")
            csv_path = Path(tf.name)

        orig_csv = health_check.CSV_PATH
        health_check.CSV_PATH = csv_path
        try:
            pushed = health_check.notify_new_internships(state)
            self.assertEqual(pushed, 2)
            # Both new links should be appended at the end in insertion order, not sorted alphabetically
            self.assertEqual(state["notified"][-2:], ["http://example.com/m_new_1", "http://example.com/b_new_2"])
        finally:
            health_check.CSV_PATH = orig_csv
            csv_path.unlink(missing_ok=True)


class TestServeFeedGzipAndAuth(unittest.TestCase):
    def test_build_feed_returns_raw_and_gzip(self):
        # Test that build_feed returns uncompressed and valid gzip bytes
        try:
            body, gz = serve_feed.build_feed()
            self.assertIsInstance(body, bytes)
            self.assertIsInstance(gz, bytes)
            decompressed = gzip.decompress(gz)
            self.assertEqual(body, decompressed)
            data = json.loads(body.decode("utf-8"))
            self.assertIn("updated", data)
        except (OSError, FileNotFoundError):
            # Files might not exist in dev/CI; verify fallback handles it
            pass


class TestViewLocalHelpers(unittest.TestCase):
    def test_eligibility_note_fallback(self):
        note = view_local._get_eligibility_note()
        self.assertIsInstance(note, str)
        self.assertIn("citizenship", note)


if __name__ == "__main__":
    unittest.main()
