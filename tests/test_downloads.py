"""Downloads from a real local server. Mocked responses hid that every single download raised an error."""
import gzip
import http.server
import os
import threading
import time
import unittest
from unittest.mock import patch

import requests

import app
import scrapers

FEED = (
    "<?xml version='1.0' encoding='utf-8'?><rss version='2.0'><channel><title>News</title>"
    "<item><title>Zürich lab ships a chip</title><link>https://example.com/chip</link>"
    "<description>Measured figures</description></item></channel></rss>"
).encode()
PAGE = b"<html><head><meta property='og:description' content='A short description'></head>" + b"x" * 100_000


class _Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        body = {"/feed": gzip.compress(FEED), "/page": PAGE, "/big": b"x" * 6 * 1024 * 1024}.get(self.path)
        try:
            self.send_response(200)
            self.send_header("etag", '"v1"')
            if self.path == "/feed":
                self.send_header("Content-Encoding", "gzip")
            if body is not None:
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            self.end_headers()
            for _ in range(100):  # /drip: one byte at a time, so that no single read runs into its timeout
                self.wfile.write(b"x")
                time.sleep(0.05)
        except OSError:
            pass  # the bot hung up


class TestDownloads(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        cls.server.daemon_threads = True
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()
        cls.base = f"http://127.0.0.1:{cls.server.server_port}"

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def setUp(self):
        no_proxy = patch.dict(os.environ, {"NO_PROXY": "127.0.0.1", "no_proxy": "127.0.0.1"})
        no_proxy.start()
        self.addCleanup(no_proxy.stop)

    def test_both_http_libraries_return_the_feed(self):
        for get in (scrapers.safe_http_get, scrapers.browser_get):
            with self.subTest(get.__name__):
                response = get(f"{self.base}/feed")
                self.assertEqual(response.content, FEED)
                self.assertIn("Zürich", response.text)
                self.assertEqual(response.headers.get("ETag"), '"v1"')

    def test_feed_reader_gets_its_stories(self):
        with patch.object(app, "is_url_known", return_value=False):
            items = app.fetch_standard_rss(f"{self.base}/feed", source_label="News", max_items=5)
        self.assertEqual([item["title"] for item in items], ["Zürich lab ships a chip"])

    def test_oversized_download_is_cut_off(self):
        for get in (scrapers.safe_http_get, scrapers.browser_get):
            with self.subTest(get.__name__):
                self.assertEqual(len(get(f"{self.base}/big").content), scrapers.MAX_HTTP_RESPONSE_BYTES)

    def test_dripping_server_runs_into_the_overall_limit(self):
        started = time.monotonic()
        with self.assertRaises(requests.exceptions.Timeout):
            scrapers.safe_http_get(f"{self.base}/drip", max_seconds=0.3)
        self.assertLess(time.monotonic() - started, 2)

    def test_snippet_comes_from_the_page_head(self):
        snippet = app.fetch_webpage_summary_snippet(requests.Session(), f"{self.base}/page")
        self.assertEqual(snippet, "A short description")


if __name__ == "__main__":
    unittest.main()
